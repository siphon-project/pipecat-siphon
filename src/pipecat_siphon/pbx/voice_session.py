"""A siphon-pbx voice session: the brief a bot fetches before it speaks, and the report it sends.

When a siphon-pbx flow hands a call to a voice bot, it mints a session for that call and has the
engine dial the bot at the bot's address with `?call=<Call-ID>&session=<token>`. The bot then
fetches the session's brief, `GET {pbx}/voice/sessions/{token}`, which says what the bot is for
(the block's instructions), what it may report (the block's options), and how long the flow waits.
When the conversation has a result it reports it, `POST {pbx}/voice/sessions/{token}/report`, so
the flow leaves the block on the report instead of waiting out the deadline.

More routes take the same token. A bot a Prepare bot block told about a call before it was
answered says it is ready, `POST {pbx}/voice/sessions/{token}/ready`, and may ask for the call to
be recorded. A bot on the call may stop its recording,
`POST {pbx}/voice/sessions/{token}/recording/stop`, which is also the one route a token still
takes after its transfer went through. It may have a new call placed,
`POST {pbx}/voice/sessions/{token}/originate`, which it then serves on a session of its own. And
it may read what its destinations are doing, `GET {pbx}/voice/sessions/{token}/destinations`,
before it offers a transfer.

Every route takes the bot's secret as a bearer, refuses anything carrying an `Origin` header (that
is a browser), and answers a token it does not know with the same bare 404. The shapes here are
transcribed from siphon-pbx's own serde derives: `SessionBrief`
(`siphon-pbx-core/src/voice_sessions.rs`), flattened into the route's `ServedBrief`, and the
route's `Report`, `ReadyBody` and `OriginateBody` (`siphon-pbx-api/src/routes/voice.rs`).

The PBX is untrusted input like the media socket: a brief that is not the documented shape reads as
no brief, and nothing here raises on what the PBX sends.
"""

import asyncio
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal
from urllib.parse import quote, urlsplit

import aiohttp
from loguru import logger

QUERY_PARAMETER = "session"
"""The dial-in URL's query parameter carrying the session token."""

MAX_BRIEF_BYTES = 64 * 1024
"""The largest brief read. A real one is instructions and a short menu, a few KB at most."""

MAX_REPORTED_OPTION = 200
"""The PBX cuts a reported option to this many characters (`MAX_REPORTED_OPTION` in the route)."""

MAX_REPORTED_REASON = 400
"""The PBX cuts a failure reason to this many characters (`MAX_REPORTED_REASON` in the route)."""

DEFAULT_TIMEOUT_SECONDS = 2.0
"""How long one request to the PBX may take. The brief is fetched before the bot speaks."""

TRANSFER_TIMEOUT_SECONDS = 220.0
"""How long a transfer request may take. siphon-pbx holds it until the verdict, for at most
`TRANSFER_ANSWER_DEADLINE`: 210 s, for a warm transfer that rings for up to 120 s and consults for
up to 60, plus 30. A client that gave up first would tell the bot a transfer failed that then went
through."""

RECORDING_STOP_TIMEOUT_SECONDS = 20.0
"""How long a request to stop the recording may take. siphon-pbx holds it until the call answers,
for at most `STOP_RECORDING_ANSWER_DEADLINE`, 15 s, plus 5. A client that gave up first would tell
the bot the recording kept running when it may have stopped."""

ORIGINATE_TIMEOUT_SECONDS = 20.0
"""How long a request to place a call may take. siphon-pbx answers once the call is handed to its
originator, before anything rings, and holds the request for at most `ORIGINATE_ANSWER_DEADLINE`,
15 s, plus 5. A client that gave up first would tell the bot no call was placed when one was."""

DESTINATIONS_TIMEOUT_SECONDS = 5.0
"""How long a request to read the destinations may take. siphon-pbx asks the other nodes of its
cluster before it answers, waiting up to 3 s for one that does not answer, so the default request
timeout would give up on a cluster with a slow node."""

MAX_ORIGINATE_INSTRUCTIONS = 4_000
"""The longest instructions a placed call may carry: siphon-pbx's `MAX_VOICE_INSTRUCTIONS`, the most
a block may give. It refuses longer ones (`422 invalid`), so they are cut here instead."""

MAX_TRANSFER_SUMMARY = 1_000
"""The PBX cuts a transfer's summary to this many characters (`MAX_TRANSFER_SUMMARY`)."""

MAX_EXTERNAL_REF = 128
"""The longest label a placed call carries, in characters (siphon-pbx's `MAX_EXTERNAL_REF`)."""

MAX_WEB_CALL_MARKER = 64
"""The longest marker a web call carries, in characters (siphon-pbx's `check_marker`)."""

_WEB_CALL_MARKER = re.compile(rf"[0-9A-Za-z._:-]{{1,{MAX_WEB_CALL_MARKER}}}")
"""A web call's marker, by the rule siphon-pbx checks it by when the token is made."""

_DEADLINE_MAXIMUM = 65535
"""`deadline_secs` is a `u16` on the PBX side."""

_TOKEN = re.compile(r"[0-9A-Za-z_-]{16,256}(?:\.[0-9A-Za-z][0-9A-Za-z._-]{0,62})?")
"""A token as the PBX mints one (`random_hex`), with room to spare but nothing that walks a path.

A clustered siphon-pbx appends `.` and the id of the node holding the session, and routes on it, so
the suffix is kept: ASCII letters, digits, `.`, `_` and `-`, starting with a letter or digit, at
most 63 characters (`NodeId`, `NODE_ID_MAX`). Matched as a suffix rather than by adding `.` to the
whole class, so the token can never be a `.` or `..` path segment. A single node appends nothing."""


@dataclass(frozen=True)
class BriefOption:
    """One outcome a bot may report: the word to send, and what it covers (empty where obvious).

    Parameters:
        option: Option to report to the PBX.
        means: What the option covers, empty where obvious.

    """

    option: str
    means: str = ""


CONTEXT_VERSION = 1
"""The `context` version this reads. Any other counts as no context at all, as siphon-pbx asks."""


@dataclass(frozen=True)
class ContextOrganisation:
    """The organisation whose call it is. `external_ref` is the operator's own key for it.

    Parameters:
        id: Identifier assigned by the PBX.
        name: Organisation name.
        time_zone: The organisation's time zone.
        external_ref: The operator's own key for the organisation.
        locale: The organisation's locale, if supplied.

    """

    id: str
    name: str
    time_zone: str
    external_ref: str | None = None
    locale: str | None = None


@dataclass(frozen=True)
class ContextCalled:
    """The number dialled: the request URI as received, and E.164 where the PBX could make it.

    `national` is that number as it is dialled in the organisation's own country (trunk prefix and
    national number), sent only when it is in that country. Absent from a PBX that predates it.

    `routed` is the organisation's number the PBX routed the call by, in E.164 (siphon-pbx #576). It
    differs from `number` when a carrier puts something else in the request URI, such as a
    registering trunk's username. Absent when the lookup matched no number (a call that reached
    the catch-all by its trunk alone, a call this PBX placed), and from a PBX that predates it.

    Parameters:
        uri: Request URI as received.
        number: Dialled number in E.164 format, where the PBX could make it.
        national: Number in national format in the organisation's own country, if supplied.
        routed: Number the PBX routed the call by, in E.164, if it matched one.

    """

    uri: str
    number: str | None = None
    national: str | None = None
    routed: str | None = None


@dataclass(frozen=True)
class ContextCaller:
    """Who is calling. A withheld caller (`privacy` "id") carries neither number nor name.

    `national` is the number as a caller in the organisation's own country knows it, when they are.

    `asserted` is the number the network vouches for, where it does: siphon-pbx sends it only on a
    call an S-CSCF handed over on ISC (the first `P-Asserted-Identity` entry), and never for a
    withheld caller. `number` is the From, which the caller writes, so a bot that admits callers by
    identity goes by `asserted` and not by `number`. A withheld caller carries no `asserted` here
    either, even from a PBX that sent one.

    Parameters:
        privacy: Whether the caller identity is withheld.
        number: Phone number, if supplied.
        national: Number in national format in the organisation's own country, if supplied.
        display_name: Caller display name, if supplied.
        asserted: Number the network asserted for the caller, if it did.

    """

    privacy: Literal["none", "id"]
    number: str | None = None
    national: str | None = None
    display_name: str | None = None
    asserted: str | None = None


@dataclass(frozen=True)
class ContextTrunk:
    """The organisation's own trunk the call came over, when exactly one matched its source.

    Parameters:
        id: Identifier assigned by the PBX.
        name: Trunk name.

    """

    id: str
    name: str


TransferMode = Literal["cold", "warm", "refer"]
"""How a bot may hand a caller to a destination (siphon-pbx's `TransferMode`, `snake_case`)."""

_TRANSFER_MODES: tuple[TransferMode, ...] = ("cold", "warm", "refer")

_DESTINATION_NAME = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
"""A destination name as siphon-pbx accepts one (`check_name`, `MAX_NAME_CHARS`). Checked here as
well, since a name ends up in the model's tool definition."""

MAX_DESTINATION_DESCRIPTION = 500
"""The longest description siphon-pbx accepts (`MAX_DESCRIPTION_CHARS`)."""


@dataclass(frozen=True)
class TransferDestination:
    """Where a bot may hand the caller on: a name to choose, what it is for, and how.

    Never where it leads; the PBX keeps that.

    Parameters:
        name: Destination name the bot may choose.
        description: What the transfer destination is for.
        modes: Allowed transfer modes.

    """

    name: str
    description: str
    modes: tuple[TransferMode, ...]


TransferOutcome = Literal[
    "completed",
    "queued",
    "declined",
    "no_answer",
    "busy",
    "refused",
    "failed",
    "not_allowed",
    "connect_refused",
]
"""How a transfer request ended. The first seven are siphon-pbx's verdicts (`TransferVerdict`); the
caller is with the destination only after `completed`, and still with the bot after the rest, but
for `queued`. That one (siphon-pbx 1.0.19) says the caller now waits in the queue they were
transferred to: the PBX has closed the bot's socket, and dials the bot again on the same session if
the caller leaves the line for it.
`not_allowed` is a `403`: the PBX placed nothing, and its message says why. `connect_refused` is a
`422` (siphon-pbx 1.0.10): the named instance was not one the PBX would place the consult on, or
`connect` came with a mode other than `warm`; nothing was placed, and `reason` says why."""

_TRANSFER_VERDICTS: tuple[TransferOutcome, ...] = (
    "completed",
    "queued",
    "declined",
    "no_answer",
    "busy",
    "refused",
    "failed",
)


@dataclass(frozen=True)
class TransferResult:
    """What came of a transfer request: the outcome, the PBX's reason, and its message on a refusal.

    `reason` is a verdict's own explanation, or a refusal's code (`warm_not_yet_supported`).

    Parameters:
        outcome: Outcome of the transfer request.
        reason: A verdict's own explanation, or a refusal's code.
        message: The PBX's message on a refusal.

    """

    outcome: TransferOutcome
    reason: str | None = None
    message: str | None = None

    @property
    def completed(self) -> bool:
        """Whether the caller has been put through, and is no longer with the bot.

        False for `queued`: the caller has left the bot's socket, but may still come back to it.

        Returns:
            Whether the caller has been put through, and is no longer with the bot.

        """
        return self.outcome == "completed"


def _transfer_failed(reason: str) -> TransferResult:
    return TransferResult(outcome="failed", reason=reason)


def _transfer_result_from(status: int, body: bytes) -> TransferResult:
    """Read the transfer route's answer: a verdict, a refusal, or else a failed transfer."""
    try:
        document = json.loads(body) if body else None
    except (ValueError, UnicodeDecodeError):
        document = None
    if not isinstance(document, dict):
        document = {}
    reason = document.get("reason")
    reason = reason if isinstance(reason, str) else None
    if status == 200:
        outcome = document.get("outcome")
        for verdict in _TRANSFER_VERDICTS:
            if outcome == verdict:
                return TransferResult(outcome=verdict, reason=reason)
        return _transfer_failed("the PBX answered with no verdict this bot knows")
    message = document.get("message")
    if status == 422 and reason is not None:
        return TransferResult(outcome="connect_refused", reason=reason)
    if status == 403 and reason is not None:
        return TransferResult(
            outcome="not_allowed",
            reason=reason,
            message=message if isinstance(message, str) else None,
        )
    if status == 400:
        # Ours to fix, not the caller's: the request was built here.
        logger.error(f"the PBX could not read the transfer request: {reason} ({message})")
        return _transfer_failed("the PBX could not read the request")
    return _transfer_failed(f"the PBX answered HTTP {status}")


OriginateOutcome = Literal["placed", "refused", "failed"]
"""How a request to place a call ended: handed over to be placed (not yet answered), refused by
siphon-pbx with its code, or not made at all."""


@dataclass(frozen=True)
class OriginateResult:
    """What came of asking siphon-pbx to place a call.

    `placed` names the new call: it rings and is answered later, on a session of its own. A refusal
    carries siphon-pbx's code (`unknown_destination`, `rate_limited`, `call_moved_on`, ...), its
    message, and on a limit how long to wait. `failed` is everything else, with a reason in
    `message`. Whichever it is, the call it was asked from carries on as it was.

    Parameters:
        outcome: Outcome of the request.
        call_id: The new call's id, when it was placed.
        refused: siphon-pbx's code, when it refused.
        message: siphon-pbx's message on a refusal, or what went wrong on a `failed` outcome.
        retry_after_secs: How long to wait before asking again, on a refusal for a limit.

    """

    outcome: OriginateOutcome
    call_id: str | None = None
    refused: str | None = None
    message: str | None = None
    retry_after_secs: int | None = None

    @property
    def placed(self) -> bool:
        """Whether the call was handed over to be placed.

        Returns:
            Whether the call was handed over to be placed.

        """
        return self.outcome == "placed"


def _originate_failed(reason: str) -> OriginateResult:
    return OriginateResult(outcome="failed", message=reason)


def _seconds(value: Any) -> int | None:
    """A count of seconds as a JSON body gives it, or None if it is not one."""
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return None


def _header_seconds(value: str | None) -> int | None:
    """A `Retry-After` header's count of seconds, or None for a date or anything else."""
    if value is None or not value.isascii() or not value.isdecimal():
        return None
    return int(value)


_ORIGINATE_REFUSALS = (403, 422, 429, 503)
"""The statuses siphon-pbx refuses an originate with, each carrying a `refused` code: not allowed,
a request it could not take, a limit (with `Retry-After`), and unavailable just now."""


def _originate_result_from(
    status: int, body: bytes, retry_after: str | None = None
) -> OriginateResult:
    """Read the originate route's answer: placed, refused, or else a failed request."""
    try:
        document = json.loads(body) if body else None
    except (ValueError, UnicodeDecodeError):
        document = None
    if not isinstance(document, dict):
        return _originate_failed(f"the PBX answered HTTP {status}")
    if status == 202:
        placed = document.get("placed")
        if isinstance(placed, str) and placed:
            return OriginateResult(outcome="placed", call_id=placed)
        return _originate_failed("the PBX answered with no call")
    refused = document.get("refused")
    if status in _ORIGINATE_REFUSALS and isinstance(refused, str) and refused:
        message = document.get("message")
        wait = _seconds(document.get("retry_after_secs"))
        if wait is None:
            wait = _header_seconds(retry_after)
        return OriginateResult(
            outcome="refused",
            refused=refused,
            message=message if isinstance(message, str) else None,
            retry_after_secs=wait,
        )
    return _originate_failed(f"the PBX answered HTTP {status}")


def encode_originate(*, destination: str | None, number: str | None, instructions: str) -> bytes:
    """Encode a request to place a call as the route's `OriginateBody` reads it.

    One of destination and number, and the instructions, cut where siphon-pbx would refuse them
    rather than have the call refused.

    Args:
        destination: Destination name listed in the brief, or None when naming a number.
        number: Number to call, only when the brief allows it; otherwise None.
        instructions: What the new call is for, as its brief will say.

    Returns:
        The request encoded as UTF-8 JSON bytes.

    """
    document: dict[str, str] = (
        {"destination": destination} if destination is not None else {"number": number or ""}
    )
    document["instructions"] = instructions[:MAX_ORIGINATE_INSTRUCTIONS]
    return json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode()


def encode_transfer(
    *,
    destination: str | None,
    number: str | None,
    mode: TransferMode,
    summary: str,
    connect: str | None = None,
) -> bytes:
    """Encode a transfer request as the route's `TransferBody` (`deny_unknown_fields`) reads it.

    One of destination and number, the mode, and the summary cut where the PBX would cut it.
    `connect` only when given: a PBX before 1.0.10 refuses the field, so a bot that names no
    instance still works against it.

    Args:
        destination: Destination name listed in the brief, or None when naming a number.
        number: Number to transfer to, only when the brief allows it; otherwise None.
        mode: Transfer mode to request.
        summary: Summary of the call for the transfer destination.
        connect: The `ws://` or `wss://` address of the instance holding the caller, if any.

    Returns:
        The transfer request encoded as UTF-8 JSON bytes.

    """
    document: dict[str, str] = (
        {"destination": destination} if destination is not None else {"number": number or ""}
    )
    document["mode"] = mode
    document["summary"] = summary[:MAX_TRANSFER_SUMMARY]
    if connect is not None:
        document["connect"] = connect
    return json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode()


def encode_ready(*, record: bool, connect: str | None = None) -> bytes:
    """Encode a ready as the route's `ReadyBody` (`deny_unknown_fields`) reads it.

    Each field is sent only when it says something: an absent `record` reads as `false` on the
    PBX and an absent `connect` as none, as they do on a release from before either existed.

    Args:
        record: Whether the bot asks for the call to be recorded.
        connect: The `ws://` or `wss://` address of the instance that is to take the call, if any.

    Returns:
        The ready body encoded as UTF-8 JSON bytes.

    """
    document: dict[str, str | bool] = {}
    if connect is not None:
        document["connect"] = connect
    if record:
        document["record"] = True
    return json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode()


def _connect_problem(connect: str) -> str | None:
    """Why `connect` is not a websocket address siphon-pbx could take, or None if it is one.

    Only the shape: a `ws://` or `wss://` scheme and a host, as the PBX's `Endpoint::parse` reads
    them. Whether `ws://` is allowed to that host, and whether the host is under the bot's
    instance domain, is the PBX's to say; it answers a `422` with its reason.
    """
    scheme, separator, rest = connect.strip().partition("://")
    if not separator or scheme not in ("ws", "wss"):
        return "connect must begin ws:// or wss://"
    if not rest.split("/", 1)[0]:
        return "connect must name a host after ws:// or wss://"
    return None


ReadyOutcome = Literal["ready", "connect_refused", "not_taken", "failed"]
"""How a ready ended. `ready`: the PBX took it (a `204`). `connect_refused`: the PBX would not
send the call to the named instance (a `422`, with its reason), or the address was not one and
nothing was sent; the bot may say ready again within the wait. `not_taken`: the bare `404` for a
session that is not being prepared, or not this bot's. `failed`: anything else."""


@dataclass(frozen=True)
class ReadyResult:
    """What came of a ready: the outcome, and on a refused `connect` the reason.

    True in a boolean context only when the PBX took it, as the `bool` `ready` returned in 0.7.3.

    Parameters:
        outcome: Outcome of the ready.
        reason: Why a `connect` was refused, or what went wrong on a `failed` outcome.

    """

    outcome: ReadyOutcome
    reason: str | None = None

    @property
    def taken(self) -> bool:
        """Whether the PBX took the ready, so the call goes on.

        Returns:
            Whether the PBX took the ready, so the call goes on.

        """
        return self.outcome == "ready"

    def __bool__(self) -> bool:
        """Whether the PBX took the ready, as 0.7.3's `bool` said.

        Returns:
            Whether the PBX took the ready.

        """
        return self.taken


def _ready_result_from(status: int, body: bytes) -> ReadyResult:
    """Read the ready route's answer, or else a failed ready."""
    if status == 204:
        return ReadyResult(outcome="ready")
    if status == 404:
        return ReadyResult(outcome="not_taken")
    if status == 422:
        try:
            document = json.loads(body) if body else None
        except (ValueError, UnicodeDecodeError):
            document = None
        reason = document.get("reason") if isinstance(document, dict) else None
        if isinstance(reason, str):
            return ReadyResult(outcome="connect_refused", reason=reason)
    return ReadyResult(outcome="failed", reason=f"the PBX answered HTTP {status}")


RecordingStopOutcome = Literal[
    "stopped",
    "already_stopped",
    "no_recording",
    "engine_refused",
    "not_answered",
    "call_moved_on",
    "not_on_a_consult",
    "failed",
]
"""How a request to stop the recording ended. All but `failed` are siphon-pbx's own answers:

`stopped` (it was running and has stopped; what it recorded is kept), `already_stopped`,
`no_recording` (the call is not being recorded), `engine_refused` (the media engine would not stop
it, so it may still be running; ask again), `not_answered` and `call_moved_on` (the call did not
answer in time, or ended first, its recording with it), and `not_on_a_consult` (a `403`: a consult
has no recording). `failed` is anything else: the PBX could not be reached or said something this
does not read."""

_RECORDING_STOP_ANSWERS: dict[int, tuple[RecordingStopOutcome, ...]] = {
    200: ("already_stopped", "no_recording"),
    403: ("not_on_a_consult",),
    503: ("engine_refused", "not_answered", "call_moved_on"),
}


@dataclass(frozen=True)
class RecordingStopResult:
    """What came of a request to stop the call's recording: the outcome, and the PBX's message.

    Parameters:
        outcome: Outcome of the request.
        message: The PBX's message, where it sent one, or what went wrong on a `failed` outcome.

    """

    outcome: RecordingStopOutcome
    message: str | None = None

    @property
    def stopped(self) -> bool:
        """Whether this request stopped a recording that was running.

        Returns:
            Whether this request stopped a recording that was running.

        """
        return self.outcome == "stopped"


def _recording_stop_result_from(status: int, body: bytes) -> RecordingStopResult:
    """Read the recording stop route's answer, or else a failed request."""
    try:
        document = json.loads(body) if body else None
    except (ValueError, UnicodeDecodeError):
        document = None
    if not isinstance(document, dict):
        return RecordingStopResult(outcome="failed", message=f"the PBX answered HTTP {status}")
    if status == 200 and document.get("stopped") is True:
        return RecordingStopResult(outcome="stopped")
    message = document.get("message")
    message = message if isinstance(message, str) else None
    reason = document.get("reason")
    for outcome in _RECORDING_STOP_ANSWERS.get(status, ()):
        if reason == outcome:
            return RecordingStopResult(outcome=outcome, message=message)
    return RecordingStopResult(
        outcome="failed", message=f"the PBX answered HTTP {status} with no outcome this bot knows"
    )


DestinationsOutcome = Literal["read", "not_found", "not_available", "not_on_a_consult", "failed"]
"""How a request to read the destinations ended. `read` carries them. `not_found` is the PBX's bare
`404`: a session that has no destinations to read (a consult, one still being prepared, one narrowed
to stopping its recording, one whose transfer went through), an unknown token, or a PBX before
1.0.14. `not_available` is the PBX's `503`: it could not read a state just now, and `message` says
which. `not_on_a_consult` is refused here, without asking. `failed` is every other way it went
wrong."""

ExtensionState = Literal["available", "busy", "unavailable", "unknown"]
"""An extension's state: siphon-pbx's three, and `unknown` for a word a newer PBX may send."""

_EXTENSION_STATES: tuple[ExtensionState, ...] = ("available", "busy", "unavailable")


@dataclass(frozen=True)
class DestinationState:
    """What one destination the bot may transfer to is doing right now.

    Only the fields of its `kind` are set. An `extension` has `state`. A `ring_group` has how many
    members are `available` of its `size`. A `number` has `state` `unknown`, as the PBX cannot know
    whether someone outside can take a call. A `queue` has `waiting`, `agents_available`,
    `longest_wait_secs` and `expected_wait_secs`, which siphon-pbx sends as null until its queue can
    estimate a wait. A kind this does not know is kept with its name and kind only, so a newer PBX
    does not take the others away.

    Parameters:
        name: Destination name, as the brief lists it.
        kind: `extension`, `ring_group`, `number`, `queue`, or a kind this does not know.
        state: An extension's or a number's state.
        available: A ring group's members available now.
        size: A ring group's members.
        waiting: A queue's callers in line.
        agents_available: A queue's members free to take a call now.
        longest_wait_secs: How long a queue's longest-waiting caller has waited, in seconds.
        expected_wait_secs: How long a caller joining the queue now would wait, if estimated.

    """

    name: str
    kind: str
    state: ExtensionState | None = None
    available: int | None = None
    size: int | None = None
    waiting: int | None = None
    agents_available: int | None = None
    longest_wait_secs: int | None = None
    expected_wait_secs: int | None = None


@dataclass(frozen=True)
class DestinationsResult:
    """What came of a request to read the destinations' states.

    `partial` is true when a node of the PBX's cluster did not answer, so a call it carries or a
    caller waiting on it is not counted: the states are what is known, and a count may be short.

    Parameters:
        outcome: Outcome of the request.
        destinations: The destinations the bot's block allows, in the organisation's order.
        partial: Whether a node of the cluster could not be asked.
        message: The PBX's message, where it sent one, or what went wrong on a `failed` outcome.

    """

    outcome: DestinationsOutcome
    destinations: tuple[DestinationState, ...] = ()
    partial: bool = False
    message: str | None = None

    @property
    def read(self) -> bool:
        """Whether the states were read.

        Returns:
            Whether the states were read.

        """
        return self.outcome == "read"


def _count(value: Any) -> int | None:
    """A whole number of zero or more, else None."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _destination_state_from(value: Any) -> DestinationState | None:
    """One entry of the answer, or None when it has no name or kind to keep it by."""
    if not isinstance(value, Mapping):
        return None
    name = value.get("name")
    kind = value.get("kind")
    if not isinstance(name, str) or not isinstance(kind, str):
        return None
    if kind == "extension":
        state = value.get("state")
        return DestinationState(
            name=name, kind=kind, state=state if state in _EXTENSION_STATES else "unknown"
        )
    if kind == "number":
        return DestinationState(name=name, kind=kind, state="unknown")
    if kind == "ring_group":
        return DestinationState(
            name=name,
            kind=kind,
            available=_count(value.get("available")),
            size=_count(value.get("size")),
        )
    if kind == "queue":
        return DestinationState(
            name=name,
            kind=kind,
            waiting=_count(value.get("waiting")),
            agents_available=_count(value.get("agents_available")),
            longest_wait_secs=_count(value.get("longest_wait_secs")),
            expected_wait_secs=_count(value.get("expected_wait_secs")),
        )
    return DestinationState(name=name, kind=kind)


def _destinations_result_from(status: int, body: bytes) -> DestinationsResult:
    """Read the destinations route's answer, or else a failed request."""
    if status == 404:
        return DestinationsResult(outcome="not_found")
    try:
        document = json.loads(body) if body else None
    except (ValueError, UnicodeDecodeError):
        document = None
    if not isinstance(document, dict):
        return DestinationsResult(outcome="failed", message=f"the PBX answered HTTP {status}")
    if status == 503 and document.get("reason") == "not_available":
        message = document.get("message")
        return DestinationsResult(
            outcome="not_available", message=message if isinstance(message, str) else None
        )
    entries = document.get("destinations")
    if status != 200 or not isinstance(entries, list):
        return DestinationsResult(
            outcome="failed", message=f"the PBX answered HTTP {status} with no destinations"
        )
    destinations = tuple(
        state for state in map(_destination_state_from, entries) if state is not None
    )
    if len(destinations) < len(entries):
        logger.warning(
            f"{len(entries) - len(destinations)} of the destinations had no name or kind; left out"
        )
    # Anything but an explicit false says less is known, which is the safe way to read it.
    partial = document.get("partial") is not False
    return DestinationsResult(outcome="read", destinations=destinations, partial=partial)


@dataclass(frozen=True)
class CallContext:
    """Whose call it is, as much as the bot's `context` setting in siphon-pbx lets it be told.

    `organisation` alone for a bot set to `organisation`; the rest too, where known, for `full`.

    Parameters:
        organisation: Organisation whose call it is.
        called: Number dialled, where known.
        caller: Caller identity, where known.
        direction: Whether the call is inbound or outbound, where known.
        trunk: Trunk matching the call source, where known.
        destinations: The organisation's transfer destinations, narrowed to the voice block's.
        any_number: Whether any number may be named as a transfer destination.

    """

    organisation: ContextOrganisation
    called: ContextCalled | None = None
    caller: ContextCaller | None = None
    direction: Literal["inbound", "outbound"] | None = None
    trunk: ContextTrunk | None = None
    # The organisation's transfer destinations, narrowed to the voice block's, and whether any
    # number may be named instead. Empty and False from a PBX that predates them.
    destinations: tuple[TransferDestination, ...] = ()
    any_number: bool = False


SessionKind = Literal["call", "consult"]
"""What a voice session is for (siphon-pbx's `SessionKind`, `snake_case`)."""

_SESSION_KINDS: tuple[SessionKind, ...] = ("call", "consult")


@dataclass(frozen=True)
class WebCall:
    """The web-call token a call came in on.

    Parameters:
        id: The token's id, which siphon-pbx's read-back route is asked with.
        marker: The backend's own label for the call, or None when it gave none.

    """

    id: str
    marker: str | None = None


@dataclass(frozen=True)
class SessionBrief:
    """What a bot is told about the call it has been handed.

    `options` is advisory: the PBX checks a report against the block's own list and routes anything
    else out of the block's no-match port. Empty for an open conversation.

    Parameters:
        call_id: SIP/leg correlation id.
        instructions: The voice block's instructions for the bot.
        options: Advisory outcomes the bot may report; empty for an open conversation.
        deadline_secs: How long the flow waits for a report, in seconds.
        context: Call context, or None when absent, disabled, or unreadable.
        kind: Whether the session serves a caller or consults a transfer destination.
        summary: On a consult, what the caller's bot said the call is about.
        external_ref: On a call placed through the API, the label its caller gave it.
        web_call: On a call from a browser on a web-call token, which token and its marker.

    """

    call_id: str
    instructions: str
    options: tuple[BriefOption, ...]
    deadline_secs: int
    # None for a PBX that sends none, a bot set to `none`, or a context this cannot read.
    context: CallContext | None = None
    # What the session is for: serving a caller, or, for a consult, asking a destination whether it
    # takes the caller a warm transfer is for. `call` from a PBX that predates consults.
    kind: SessionKind = "call"
    # On a consult, what the caller's bot said the call is about, to tell the destination.
    summary: str | None = None
    # On a call placed through the API (siphon-pbx 1.0.10), the label its caller gave it, so the bot
    # finds what was set up for the call before it was placed. Not the organisation's own
    # `external_ref` in `context`, which is a different value. None for every other call.
    external_ref: str | None = None
    # On a web call, the token it came in on. Such a call dials no number, so the backend's marker
    # is what tells the bot which call it is answering. None for every other call.
    web_call: WebCall | None = None


@dataclass(frozen=True)
class Chose:
    """The caller asked for this option.

    Parameters:
        option: Option to report to the PBX.

    """

    option: str


@dataclass(frozen=True)
class Finished:
    """The conversation is over and there is nothing to choose."""


@dataclass(frozen=True)
class Failed:
    """The bot cannot serve this call.

    Parameters:
        reason: Why the bot cannot serve the call.

    """

    reason: str = ""


@dataclass(frozen=True)
class Accept:
    """On a consult: the destination takes the call, so the caller is connected to it."""


@dataclass(frozen=True)
class Decline:
    """On a consult: the destination will not take the call. The caller's bot is told `reason`.

    Parameters:
        reason: Why the destination will not take the call, told to the caller's bot.

    """

    reason: str = ""


Report = Chose | Finished | Failed | Accept | Decline


def _option_from(value: Any) -> BriefOption | None:
    if not isinstance(value, Mapping):
        return None
    option = value.get("option")
    means = value.get("means", "")
    if not isinstance(option, str) or not option or not isinstance(means, str):
        return None
    return BriefOption(option=option, means=means)


class _Malformed(Exception):
    """A `context` field of the wrong shape: the context is dropped, the brief is kept."""


def _text(document: Mapping[str, Any], key: str) -> str:
    value = document.get(key)
    if not isinstance(value, str):
        raise _Malformed(key)
    return value


def _optional_text(document: Mapping[str, Any], key: str) -> str | None:
    value = document.get(key)
    if value is not None and not isinstance(value, str):
        raise _Malformed(key)
    return value


def _part(document: Mapping[str, Any], key: str) -> Mapping[str, Any] | None:
    value = document.get(key)
    if value is not None and not isinstance(value, Mapping):
        raise _Malformed(key)
    return value


def _caller_from(document: Mapping[str, Any]) -> ContextCaller:
    number = _optional_text(document, "number")
    national = _optional_text(document, "national")
    display_name = _optional_text(document, "display_name")
    asserted = _optional_text(document, "asserted")
    if document.get("privacy") != "none":
        # Withheld, or a privacy this does not know: read as withheld either way, and whatever came
        # with it is not kept. The PBX never undoes a caller's withholding, and neither does this.
        return ContextCaller(privacy="id")
    return ContextCaller(
        privacy="none",
        number=number,
        national=national,
        display_name=display_name,
        asserted=asserted,
    )


def _destination_from(value: Any) -> TransferDestination | None:
    """Read one destination, or None, logged, for one siphon-pbx would never have sent.

    A mode this does not know is passed over, so a newer PBX's destinations keep the modes this one
    can use; a destination left with none is dropped.
    """
    if not isinstance(value, Mapping):
        logger.warning("ignoring a transfer destination that is not an object")
        return None
    name = value.get("name")
    description = value.get("description")
    modes = value.get("modes")
    if not isinstance(name, str) or _DESTINATION_NAME.fullmatch(name) is None:
        logger.warning("ignoring a transfer destination whose name siphon-pbx would refuse")
        return None
    if (
        not isinstance(description, str)
        or not description.strip()
        or len(description) > MAX_DESTINATION_DESCRIPTION
    ):
        logger.warning(f"ignoring transfer destination {name!r}: its description is not one")
        return None
    if not isinstance(modes, list):
        logger.warning(f"ignoring transfer destination {name!r}: its modes are not a list")
        return None
    known = tuple(mode for mode in _TRANSFER_MODES if mode in modes)
    if not known:
        logger.warning(f"ignoring transfer destination {name!r}: no mode this bot knows")
        return None
    return TransferDestination(name=name, description=description, modes=known)


def _destinations_from(document: Mapping[str, Any]) -> tuple[TransferDestination, ...]:
    value = document.get("destinations")
    if value is None:
        return ()
    if not isinstance(value, list):
        raise _Malformed("destinations")
    return tuple(
        destination
        for destination in (_destination_from(entry) for entry in value)
        if destination is not None
    )


def parse_context(value: Any) -> CallContext | None:
    """Read a brief's `context`: None if there is none, of another version, or it is malformed.

    Never raises. A malformed context drops the context and nothing else: the call is still served,
    with the bot's own configuration.

    Args:
        value: The brief's context value to parse.

    Returns:
        The context, or None if absent, malformed, or of another version.

    """
    if value is None:
        return None
    if not isinstance(value, Mapping):
        logger.warning("the brief's context is not an object; serving without it")
        return None
    version = value.get("version")
    if not isinstance(version, int) or isinstance(version, bool) or version != CONTEXT_VERSION:
        logger.info(
            f"the brief's context is version {version!r}, not {CONTEXT_VERSION}; ignoring it"
        )
        return None
    try:
        organisation = _part(value, "organisation")
        if organisation is None:
            raise _Malformed("organisation")
        called = _part(value, "called")
        caller = _part(value, "caller")
        trunk = _part(value, "trunk")
        direction = value.get("direction")
        any_number = value.get("any_number", False)
        if not isinstance(any_number, bool):
            raise _Malformed("any_number")
        return CallContext(
            organisation=ContextOrganisation(
                id=_text(organisation, "id"),
                name=_text(organisation, "name"),
                time_zone=_text(organisation, "time_zone"),
                external_ref=_optional_text(organisation, "external_ref"),
                locale=_optional_text(organisation, "locale"),
            ),
            called=(
                ContextCalled(
                    uri=_text(called, "uri"),
                    number=_optional_text(called, "number"),
                    national=_optional_text(called, "national"),
                    routed=_optional_text(called, "routed"),
                )
                if called is not None
                else None
            ),
            caller=_caller_from(caller) if caller is not None else None,
            direction=direction if direction in ("inbound", "outbound") else None,
            trunk=(
                ContextTrunk(id=_text(trunk, "id"), name=_text(trunk, "name"))
                if trunk is not None
                else None
            ),
            destinations=_destinations_from(value),
            any_number=any_number,
        )
    except _Malformed as malformed:
        logger.warning(f"the brief's context has a malformed {malformed}; serving without it")
        return None


def _external_ref_from(value: Any) -> str | None:
    """A placed call's label, held to the rule siphon-pbx checks it by (`check_external_ref`).

    A label the PBX would have refused reads as None rather than failing the brief: without the
    brief the placed call would have no bot at all, and a bot without its label can still say so.
    """
    if value is None:
        return None
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= MAX_EXTERNAL_REF
        or not all(" " <= character <= "~" for character in value)
        or value != value.strip(" ")
    ):
        logger.warning("the brief's external_ref is not one siphon-pbx sends; serving without it")
        return None
    return value


def _web_call_from(value: Any) -> WebCall | None:
    """The web-call token a call came in on, its marker held to siphon-pbx's rule (`check_marker`).

    As with `_external_ref_from`, a part the PBX would not send reads as None rather than failing
    the brief: a bad marker loses the marker, and a `web_call` without an id is no web call.
    """
    if value is None:
        return None
    token_id = value.get("id") if isinstance(value, dict) else None
    if not isinstance(token_id, str) or not token_id:
        logger.warning("the brief's web_call is not one siphon-pbx sends; serving without it")
        return None
    marker = value.get("marker")
    if marker is not None and (
        not isinstance(marker, str) or _WEB_CALL_MARKER.fullmatch(marker) is None
    ):
        logger.warning(
            "the brief's web_call.marker is not one siphon-pbx sends; serving without it"
        )
        marker = None
    return WebCall(id=token_id, marker=marker)


def parse_brief(raw: bytes | str) -> SessionBrief | None:
    """Read a brief as the PBX serves it, or None if it is not one. Never raises.

    Fields this does not know (a PBX-hosted bot's `runtime`, anything added later) are ignored;
    a known field of the wrong shape makes the whole brief unreadable rather than half-read.

    Args:
        raw: Brief body received from the PBX.

    Returns:
        The brief, or None if the body is not a readable brief.

    """
    if len(raw) > MAX_BRIEF_BYTES:
        return None
    try:
        document = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(document, dict):
        return None
    call_id = document.get("call_id")
    instructions = document.get("instructions")
    raw_options = document.get("options")
    deadline = document.get("deadline_secs")
    if not isinstance(call_id, str) or not isinstance(instructions, str):
        return None
    if not isinstance(raw_options, list):
        return None
    if (
        not isinstance(deadline, int)
        or isinstance(deadline, bool)
        or not 0 <= deadline <= _DEADLINE_MAXIMUM
    ):
        return None
    options: list[BriefOption] = []
    for raw_option in raw_options:
        option = _option_from(raw_option)
        if option is None:
            return None
        options.append(option)
    # A kind this bot does not know is a session it cannot serve: it would answer with the wrong
    # reports and leave the call waiting out its deadline.
    kind = next((each for each in _SESSION_KINDS if each == document.get("kind", "call")), None)
    summary = document.get("summary")
    if kind is None or (summary is not None and not isinstance(summary, str)):
        return None
    return SessionBrief(
        call_id=call_id,
        instructions=instructions,
        options=tuple(options),
        deadline_secs=deadline,
        context=parse_context(document.get("context")),
        kind=kind,
        summary=summary,
        external_ref=_external_ref_from(document.get("external_ref")),
        web_call=_web_call_from(document.get("web_call")),
    )


def encode_report(report: Report) -> bytes:
    """Encode `report` as the route's `#[serde(tag = "outcome")]` `Report` reads it.

    The option and reason are cut where the PBX would cut them, so what is logged here is what the
    PBX acts on.

    Args:
        report: Report to send to the PBX.

    Returns:
        The report encoded as UTF-8 JSON bytes.

    """
    document: dict[str, str]
    match report:
        case Chose(option=option):
            document = {"outcome": "chose", "option": option[:MAX_REPORTED_OPTION]}
        case Finished():
            document = {"outcome": "finished"}
        case Failed(reason=reason):
            document = {"outcome": "failed", "reason": reason[:MAX_REPORTED_REASON]}
        case Accept():
            document = {"outcome": "accept"}
        case Decline(reason=reason):
            document = {"outcome": "decline", "reason": reason[:MAX_REPORTED_REASON]}
    return json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode()


def session_token_from(query: Mapping[str, str]) -> str | None:
    """Return the dial-in query's session token, or None if there is none or it is not plain.

    Args:
        query: Dial-in query parameters.

    Returns:
        The session token, or None if absent or not plain.

    """
    token = query.get(QUERY_PARAMETER)
    if token is None or _TOKEN.fullmatch(token) is None:
        return None
    return token


def _describe(report: Report) -> str:
    match report:
        case Chose(option=option):
            return f"chose {option[:MAX_REPORTED_OPTION]!r}"
        case Finished():
            return "finished"
        case Failed(reason=reason):
            return f"failed ({reason[:MAX_REPORTED_REASON]})"
        case Accept():
            return "accept"
        case Decline(reason=reason):
            return f"decline ({reason[:MAX_REPORTED_REASON]})"


async def _read_at_most(reply: aiohttp.ClientResponse, limit: int) -> bytes:
    """Read the body, stopping one chunk past `limit`, which `parse_brief` then refuses."""
    body = bytearray()
    async for chunk in reply.content.iter_chunked(64 * 1024):
        body += chunk
        if len(body) > limit:
            break
    return bytes(body)


class VoiceSessionClient:
    """Fetches briefs from, and reports to, one siphon-pbx as one voice bot.

    Neither the secret nor a token is ever logged: the token alone opens the call's brief to
    whoever holds the secret, and logs travel further than either should.
    """

    def __init__(
        self,
        base_url: str,
        secret: str,
        *,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        transfer_timeout_seconds: float = TRANSFER_TIMEOUT_SECONDS,
        recording_stop_timeout_seconds: float = RECORDING_STOP_TIMEOUT_SECONDS,
        originate_timeout_seconds: float = ORIGINATE_TIMEOUT_SECONDS,
        destinations_timeout_seconds: float = DESTINATIONS_TIMEOUT_SECONDS,
    ) -> None:
        """Talk to the PBX at `base_url` (scheme and host, and a path prefix if it has one).

        `timeout_seconds` bounds a brief, a report and a ready; a transfer, which the PBX holds
        until its verdict, has `transfer_timeout_seconds`, and a recording stop, which it holds
        until the call answers, `recording_stop_timeout_seconds`; a request to place a call,
        `originate_timeout_seconds`; a read of the destinations, which waits on the cluster,
        `destinations_timeout_seconds`.

        Args:
            base_url: PBX URL: scheme and host, and a path prefix if it has one.
            secret: The bot's bearer secret.
            timeout_seconds: Timeout for fetching a brief and sending a report, in seconds.
            transfer_timeout_seconds: Timeout for waiting for a transfer verdict, in seconds.
            recording_stop_timeout_seconds: Timeout for a request to stop the recording, in seconds.
            originate_timeout_seconds: Timeout for a request to place a call, in seconds.
            destinations_timeout_seconds: Timeout for a read of the destinations, in seconds.

        Raises:
            ValueError: If `base_url` is not http(s) with a host, or `secret` is empty.

        """
        parts = urlsplit(base_url)
        if parts.scheme not in ("http", "https") or not parts.netloc:
            raise ValueError("the PBX URL must be http:// or https:// with a host")
        if not secret:
            raise ValueError("the bot's secret is empty")
        self._base_url = base_url.rstrip("/")
        self._headers = {"Authorization": f"Bearer {secret}"}
        self._timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        self._transfer_timeout = aiohttp.ClientTimeout(
            total=transfer_timeout_seconds, connect=timeout_seconds
        )
        self._recording_stop_timeout = aiohttp.ClientTimeout(
            total=recording_stop_timeout_seconds, connect=timeout_seconds
        )
        self._originate_timeout = aiohttp.ClientTimeout(
            total=originate_timeout_seconds, connect=timeout_seconds
        )
        self._destinations_timeout = aiohttp.ClientTimeout(
            total=destinations_timeout_seconds, connect=timeout_seconds
        )

    def _session_url(self, token: str) -> str:
        return f"{self._base_url}/voice/sessions/{quote(token, safe='')}"

    async def fetch_brief(self, token: str) -> SessionBrief | None:
        """Fetch the session's brief: None if the PBX refused, timed out, or sent something else.

        Args:
            token: Session token supplied by the dial-in.

        Returns:
            The brief, or None if the PBX refused, timed out, or sent something else.

        """
        try:
            async with (
                aiohttp.ClientSession(timeout=self._timeout) as session,
                session.get(
                    self._session_url(token), headers=self._headers, allow_redirects=False
                ) as reply,
            ):
                if reply.status != 200:
                    # The PBX says nothing more than 404 for any failure, on purpose.
                    logger.warning(f"the PBX refused the session's brief: HTTP {reply.status}")
                    return None
                body = await _read_at_most(reply, MAX_BRIEF_BYTES)
        except TimeoutError:
            logger.warning("the PBX did not answer for the session's brief in time")
            return None
        except aiohttp.ClientError as error:
            # Only the type: aiohttp's messages carry the URL, and the URL carries the token.
            logger.warning(
                f"the PBX could not be reached for the session's brief: {type(error).__name__}"
            )
            return None
        brief = parse_brief(body)
        if brief is None:
            logger.warning("the PBX answered the session's brief with something that is not one")
        return brief

    async def report(self, token: str, report: Report) -> bool:
        """Send `report`. True only when the PBX took it for a call that was waiting for one.

        Args:
            token: Session token supplied by the dial-in.
            report: Report to send to the PBX.

        Returns:
            True only when the PBX took the report.

        """
        try:
            async with (
                aiohttp.ClientSession(timeout=self._timeout) as session,
                session.post(
                    f"{self._session_url(token)}/report",
                    data=encode_report(report),
                    headers={**self._headers, "Content-Type": "application/json"},
                    allow_redirects=False,
                ) as reply,
            ):
                status = reply.status
        except TimeoutError:
            logger.warning(f"the PBX did not answer the report ({_describe(report)}) in time")
            return False
        except aiohttp.ClientError as error:
            logger.warning(
                f"the PBX could not be reached to report ({_describe(report)}): "
                f"{type(error).__name__}"
            )
            return False
        if status != 204:
            # A call that already left the block, or ended, has nobody waiting for a report.
            logger.info(f"the PBX did not take the report ({_describe(report)}): HTTP {status}")
            return False
        logger.info(f"reported to the PBX: {_describe(report)}")
        return True

    async def transfer(
        self,
        token: str,
        *,
        destination: str | None = None,
        number: str | None = None,
        mode: TransferMode,
        summary: str = "",
        connect: str | None = None,
    ) -> TransferResult:
        """Ask the PBX to transfer the caller, and wait for the verdict. Never raises.

        Exactly one of `destination` (a name the brief listed) and `number` (only when the brief
        says any number may be named). Every way this can go wrong reads as a `failed` result,
        so the bot always has something to tell the caller, who is still with it.

        `connect`, on a `warm` transfer only, names the instance of this bot that holds the
        caller (siphon-pbx 1.0.10). The PBX places the consult there, and gives the caller back to
        it after a decline or no answer, so a bot behind a load balancer keeps the whole call in
        one process. Left out, the consult goes to the instance a Prepare bot's ready named, or
        else the bot's configured address. Given with another mode, or not a `ws://` or `wss://`
        address with a host, it is refused here as `connect_refused` and nothing is sent; an
        address the PBX will not take is a `connect_refused` with the PBX's reason.

        Args:
            token: Session token supplied by the dial-in.
            destination: Destination name listed in the brief, or None when naming a number.
            number: Number to transfer to, only when the brief allows it; otherwise None.
            mode: Transfer mode to request.
            summary: Summary of the call for the transfer destination.
            connect: The `ws://` or `wss://` address of the instance holding the caller, if any.

        Returns:
            The transfer verdict, including a failed result when the request cannot succeed.

        """
        if (destination is None) == (number is None):
            logger.error("a transfer names exactly one of a destination and a number")
            return _transfer_failed("the request named neither or both of destination and number")
        if connect is not None:
            problem = (
                "connect is only for a warm transfer"
                if mode != "warm"
                else _connect_problem(connect)
            )
            if problem is not None:
                logger.error(f"not asking for the {mode} transfer: {problem}")
                return TransferResult(outcome="connect_refused", reason=problem)
        body = encode_transfer(
            destination=destination, number=number, mode=mode, summary=summary, connect=connect
        )
        target = f"destination {destination!r}" if destination is not None else "a number"
        try:
            async with (
                aiohttp.ClientSession(timeout=self._transfer_timeout) as session,
                session.post(
                    f"{self._session_url(token)}/transfer",
                    data=body,
                    headers={**self._headers, "Content-Type": "application/json"},
                    allow_redirects=False,
                ) as reply,
            ):
                status = reply.status
                answer = await _read_at_most(reply, MAX_BRIEF_BYTES)
        except TimeoutError:
            logger.warning(f"the PBX gave no verdict on the {mode} transfer to {target} in time")
            return _transfer_failed("no verdict came back in time")
        except aiohttp.ClientError as error:
            logger.warning(
                f"the PBX could not be reached to transfer to {target}: {type(error).__name__}"
            )
            return _transfer_failed("the PBX could not be reached")
        result = _transfer_result_from(status, answer)
        logger.info(
            f"{mode} transfer to {target}: {result.outcome}"
            + (f" ({result.reason})" if result.reason else "")
        )
        return result

    async def ready(
        self, token: str, *, record: bool = False, connect: str | None = None
    ) -> ReadyResult:
        """Say the bot is ready for the call a Prepare bot block told it about. Never raises.

        With `record` the bot asks for the call to be recorded: the block leaves by `ready_record`
        when the flow connected that port, and by `ready` otherwise, so a taken ready says the call
        goes on, not that it is recorded.

        With `connect` the bot names the instance that is to take the call's media socket, for a
        bot behind a load balancer that keeps a call's conversation in the process it prepared.
        siphon-pbx dials that address for the call, and again for it when a warm transfer is not
        accepted. It takes only an address under the bot's instance domain; anything else is
        `connect_refused` with its reason. An address that is not `ws://` or `wss://` with a host
        is refused here, and nothing is sent.

        Args:
            token: Session token the prepare request named.
            record: Whether the bot asks for the call to be recorded.
            connect: The `ws://` or `wss://` address of the instance that is to take the call.

        Returns:
            What came of the ready; true in a boolean context only when the PBX took it.

        """
        if connect is not None:
            problem = _connect_problem(connect)
            if problem is not None:
                logger.error(f"not saying ready: {problem}")
                return ReadyResult(outcome="connect_refused", reason=problem)
            connect = connect.strip()
        what = "ready" + (", asking to record" if record else "")
        what += ", naming an instance" if connect is not None else ""
        try:
            async with (
                aiohttp.ClientSession(timeout=self._timeout) as session,
                session.post(
                    f"{self._session_url(token)}/ready",
                    data=encode_ready(record=record, connect=connect),
                    headers={**self._headers, "Content-Type": "application/json"},
                    allow_redirects=False,
                ) as reply,
            ):
                status = reply.status
                answer = await _read_at_most(reply, MAX_BRIEF_BYTES)
        except TimeoutError:
            logger.warning(f"the PBX did not answer {what} in time")
            return ReadyResult(outcome="failed", reason="no answer came back in time")
        except aiohttp.ClientError as error:
            logger.warning(f"the PBX could not be reached to say {what}: {type(error).__name__}")
            return ReadyResult(outcome="failed", reason="the PBX could not be reached")
        result = _ready_result_from(status, answer)
        match result.outcome:
            case "ready":
                logger.info(f"told the PBX: {what}")
            case "connect_refused":
                logger.warning(f"the PBX refused the instance named in {what}: {result.reason}")
            case "not_taken":
                # A call already handed on, or released, is no longer being prepared.
                logger.info(f"the PBX did not take {what}: HTTP {status}")
            case "failed":
                logger.warning(f"the PBX did not take {what}: HTTP {status}")
        return result

    async def stop_recording(self, token: str) -> RecordingStopResult:
        """Ask the PBX to stop the call's recording, and wait for the answer. Never raises.

        Still taken after a transfer that completed, until the call hangs up: the stop reaches the
        bridged call that now carries the recording. Every way this can go wrong reads as a
        `failed` result.

        Args:
            token: Session token supplied by the dial-in.

        Returns:
            What came of the request.

        """
        try:
            async with (
                aiohttp.ClientSession(timeout=self._recording_stop_timeout) as session,
                session.post(
                    f"{self._session_url(token)}/recording/stop",
                    headers=self._headers,
                    allow_redirects=False,
                ) as reply,
            ):
                status = reply.status
                answer = await _read_at_most(reply, MAX_BRIEF_BYTES)
        except TimeoutError:
            logger.warning("the PBX did not answer the request to stop the recording in time")
            return RecordingStopResult(outcome="failed", message="no answer came back in time")
        except aiohttp.ClientError as error:
            logger.warning(
                f"the PBX could not be reached to stop the recording: {type(error).__name__}"
            )
            return RecordingStopResult(outcome="failed", message="the PBX could not be reached")
        result = _recording_stop_result_from(status, answer)
        logger.info(
            f"recording stop: {result.outcome}" + (f" ({result.message})" if result.message else "")
        )
        return result

    async def destinations(self, token: str) -> DestinationsResult:
        """Read what each destination the bot may transfer to is doing right now. Never raises.

        siphon-pbx 1.0.14's `GET /voice/sessions/{token}/destinations`: the destinations the bot's
        block allows, in the organisation's order, with no phone, address or caller in them. Asking
        moves the call nowhere. Every way this can go wrong reads as a result, not an exception, so
        a bot that cannot read them can still transfer without.

        Args:
            token: Session token supplied by the dial-in.

        Returns:
            What came of the request.

        """
        try:
            async with (
                aiohttp.ClientSession(timeout=self._destinations_timeout) as session,
                session.get(
                    f"{self._session_url(token)}/destinations",
                    headers=self._headers,
                    allow_redirects=False,
                ) as reply,
            ):
                status = reply.status
                answer = await _read_at_most(reply, MAX_BRIEF_BYTES)
        except TimeoutError:
            logger.warning("the PBX did not answer for the destinations in time")
            return DestinationsResult(outcome="failed", message="no answer came back in time")
        except aiohttp.ClientError as error:
            logger.warning(
                f"the PBX could not be reached for the destinations: {type(error).__name__}"
            )
            return DestinationsResult(outcome="failed", message="the PBX could not be reached")
        result = _destinations_result_from(status, answer)
        logger.info(
            f"destinations: {result.outcome}"
            + (f", {len(result.destinations)} read" if result.read else "")
            + (" (partial)" if result.partial else "")
            + (f" ({result.message})" if result.message else "")
        )
        return result

    async def originate(
        self,
        token: str,
        *,
        destination: str | None = None,
        number: str | None = None,
        instructions: str,
    ) -> OriginateResult:
        """Ask the PBX to place a new call, served by this bot on its own session. Never raises.

        Exactly one of `destination` (a name the brief listed, which siphon-pbx checks as it would
        a `cold` transfer) and `number` (only when the brief allows any), and non-blank
        `instructions`: what the new call is for, which its brief will say. The answer comes once
        the call is handed over, before anything rings; the call this was asked from is untouched.

        Args:
            token: Session token supplied by the dial-in.
            destination: Destination name listed in the brief, or None when naming a number.
            number: Number to call, only when the brief allows it; otherwise None.
            instructions: What the new call is for.

        Returns:
            What came of the request.

        """
        if (destination is None) == (number is None):
            logger.error("a call to place names exactly one of a destination and a number")
            return _originate_failed("the request named neither or both of destination and number")
        if not instructions.strip():
            # siphon-pbx would place it, and the bot on the new call would not know why it called.
            logger.error("a call to place needs instructions")
            return _originate_failed("the request had no instructions for the new call")
        body = encode_originate(destination=destination, number=number, instructions=instructions)
        target = f"destination {destination!r}" if destination is not None else "a number"
        try:
            async with (
                aiohttp.ClientSession(timeout=self._originate_timeout) as session,
                session.post(
                    f"{self._session_url(token)}/originate",
                    data=body,
                    headers={**self._headers, "Content-Type": "application/json"},
                    allow_redirects=False,
                ) as reply,
            ):
                status = reply.status
                retry_after = reply.headers.get("Retry-After")
                answer = await _read_at_most(reply, MAX_BRIEF_BYTES)
        except TimeoutError:
            logger.warning(f"the PBX did not answer the call to {target} in time")
            return _originate_failed("the PBX did not answer in time")
        except aiohttp.ClientError as error:
            logger.warning(f"the PBX could not be reached to call {target}: {type(error).__name__}")
            return _originate_failed("the PBX could not be reached")
        result = _originate_result_from(status, answer, retry_after)
        logger.info(
            f"call to {target}: {result.outcome}"
            + (f" ({result.refused})" if result.refused else "")
        )
        return result


class VoiceSession:
    """One call's session: its brief, and the one report the PBX will act on.

    The PBX's block waits for a single report and then leaves, so the first report sent is the one
    that counts; any later one is logged and dropped rather than sent, including after a first that
    the PBX did not take, since a second could not make the first land.
    """

    def __init__(self, client: VoiceSessionClient, token: str, brief: SessionBrief) -> None:
        """Hold the session `token` names, already briefed with `brief`.

        Args:
            client: Client used to fetch briefs and report to the PBX.
            token: Session token supplied by the dial-in.
            brief: The session's already fetched brief.

        """
        self.brief = brief
        self._client = client
        self._token = token
        self._reported: Report | None = None
        self._transferred = False
        self._lock = asyncio.Lock()

    @property
    def reported(self) -> Report | None:
        """The report sent for this call, if one has been.

        Returns:
            The report sent for this call, if one has been.

        """
        return self._reported

    @property
    def token(self) -> str:
        """The session's token: what a dial-in names it by. Never logged.

        Returns:
            The session's token: what a dial-in names it by. Never logged.

        """
        return self._token

    @property
    def transferred(self) -> bool:
        """Whether the caller was transferred, which ends the session: nothing is reported after.

        Returns:
            Whether the caller was transferred, which ends the session: nothing is reported after.

        """
        return self._transferred

    async def report(self, report: Report) -> bool:
        """Send `report` if nothing has been reported yet. True only when the PBX took it.

        Args:
            report: Report to send to the PBX.

        Returns:
            True only when the PBX took the report.

        """
        async with self._lock:
            if self._transferred:
                logger.info(f"the caller was transferred; dropping {_describe(report)}")
                return False
            if self._reported is not None:
                logger.info(
                    f"already reported {_describe(self._reported)}; dropping {_describe(report)}"
                )
                return False
            self._reported = report
        return await self._client.report(self._token, report)

    async def transfer(
        self,
        *,
        destination: str | None = None,
        number: str | None = None,
        mode: TransferMode,
        summary: str = "",
        connect: str | None = None,
    ) -> TransferResult:
        """Ask for the caller to be transferred, unless the session has already ended.

        Held under the same lock as a report, so a report and a transfer never race: one sent while
        the other waits for its answer would act on a call the first may already have moved on.
        A completed transfer ends the session on siphon-pbx's `transferred` port. A `queued` one
        does not: a caller who comes back from the queue can be transferred again.

        Args:
            destination: Destination name listed in the brief, or None when naming a number.
            number: Number to transfer to, only when the brief allows it; otherwise None.
            mode: Transfer mode to request.
            summary: Summary of the call for the transfer destination.
            connect: On a `warm` transfer, the address of the instance holding the caller; see
                `VoiceSessionClient.transfer`.

        Returns:
            The transfer verdict, including a failed result when the request cannot succeed.

        """
        async with self._lock:
            if self.brief.kind != "call":
                logger.error("a consult session cannot transfer; not asking for one")
                return _transfer_failed("a consult cannot transfer anyone")
            if self._transferred or self._reported is not None:
                logger.info("this call's session has already ended; not asking for a transfer")
                return _transfer_failed("this call has already been passed on")
            result = await self._client.transfer(
                self._token,
                destination=destination,
                number=number,
                mode=mode,
                summary=summary,
                connect=connect,
            )
            if result.completed:
                self._transferred = True
            return result

    async def originate(
        self, *, destination: str | None = None, number: str | None = None, instructions: str
    ) -> OriginateResult:
        """Ask for a new call to be placed, unless this session is a consult or has ended.

        This call is left as it was: placing another reports nothing on it. Not held under the
        report lock, since it moves this call nowhere.

        Args:
            destination: Destination name listed in the brief, or None when naming a number.
            number: Number to call, only when the brief allows it; otherwise None.
            instructions: What the new call is for.

        Returns:
            What came of the request.

        """
        if self.brief.kind != "call":
            logger.error("a consult session cannot place calls; not asking for one")
            return OriginateResult(
                outcome="refused",
                refused="not_on_a_consult",
                message="a consult cannot place calls",
            )
        if self._transferred or self._reported is not None:
            logger.info("this call's session has already ended; not placing a call from it")
            return _originate_failed("this call has already been passed on")
        return await self._client.originate(
            self._token, destination=destination, number=number, instructions=instructions
        )

    async def destinations(self) -> DestinationsResult:
        """Read what each destination the bot may transfer to is doing right now.

        Not on a consult, which has no destinations. Not held under the report lock: it moves no
        call on. After a transfer went through the PBX no longer takes the token for it, which
        reads as `not_found`.

        Returns:
            What came of the request.

        """
        if self.brief.kind != "call":
            logger.error("a consult session has no destinations to read; not asking")
            return DestinationsResult(
                outcome="not_on_a_consult", message="a consult has no destinations"
            )
        return await self._client.destinations(self._token)

    async def stop_recording(self) -> RecordingStopResult:
        """Ask for the call's recording to be stopped, also after the caller was transferred.

        Not held under the report lock: it moves no call on, so it neither waits for a transfer's
        verdict nor stops once the session has ended here. Whether the token still takes it is the
        PBX's to say: after a completed transfer it does, until the call hangs up.

        Returns:
            What came of the request.

        """
        if self.brief.kind != "call":
            logger.error("a consult session has no recording to stop; not asking")
            return RecordingStopResult(
                outcome="not_on_a_consult", message="a consult has no recording to stop"
            )
        return await self._client.stop_recording(self._token)
