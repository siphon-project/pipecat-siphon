# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[semantic versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.7.9] - 2026-12-30

### Added

- **A transfer to a queue is read as `queued`.** siphon-pbx 1.0.19 answers a `cold` transfer to a
  queue with `{"outcome":"queued"}` as soon as the caller is waiting in it, which read as `failed`:
  a bot could tell its model that a transfer failed that had gone through. `TransferOutcome` has the
  new value. `TransferResult.completed` and `VoiceSession.transferred` stay False for it, since the
  session goes on: the PBX dials the bot again on the same token when the caller leaves the line for
  it, and the bot may transfer them again. Code that treats every outcome but `completed` as a
  failure should handle it. The example bot says nothing while they wait, and carries on the
  conversation if they come back.
- **A web call's id and marker in the brief.** `SessionBrief.web_call` reads the top-level `web_call`
  siphon-pbx puts in the brief of a call that came in on a web-call token: a `WebCall` with the
  token's `id` and the `marker` the backend asked for it with. A web call dials no number, so the
  marker is what tells the bot which call it is answering. None for every other call. A marker
  siphon-pbx would have refused (not 1 to 64 letters, digits and `. _ : -`) reads as None with a
  warning, as does a `web_call` without an id, and the brief is still served.

## [0.7.8] - 2026-12-18

### Changed

- **pipecat 1.19 is the floor; the serializer returns lists.** `deserialize()` returns every frame
  a message means, in order, and `serialize()` a list of messages, as pipecat 1.19 asks; the
  single-frame shape it deprecated logged a warning on every message and goes away in 2.0. A
  speech start with `auto_interrupt` now hands the pipeline its `UserStartedSpeakingFrame` and
  `InterruptionWorkerFrame` together, where the interruption used to wait in a queue for the next
  message, up to one ptime later. Code that calls `deserialize()` or `serialize()` directly gets a
  list, empty when there is nothing.

## [0.7.7] - 2026-12-16

### Added

- **The number a call was routed by.** `ContextCalled.routed` reads `context.called.routed`, the
  organisation's number siphon-pbx's inbound lookup matched, in E.164 (siphon-pbx 1.0.16). It differs
  from `number` when a carrier puts something else in the Request-URI, such as a registering
  trunk's username. None when the lookup matched no number, and from a PBX before it. Like
  `number` and `national`, a value that is not text drops the context.
- **A bot can read what its destinations are doing.** `VoiceSession.destinations` and
  `VoiceSessionClient.destinations` in `pipecat_siphon.pbx` read siphon-pbx 1.0.14's
  `GET /voice/sessions/{token}/destinations`: per destination the bot's block allows, an
  extension's `state`, a ring group's `available` of `size`, a number's `unknown`, a queue's
  `waiting`, `agents_available`, `longest_wait_secs` and `expected_wait_secs`, with `partial` when
  a node of the cluster did not answer. They never raise: a `DestinationsResult` is `read`,
  `not_found` (the PBX's bare `404`, also from a PBX before 1.0.14), `not_available` (its `503`),
  `not_on_a_consult` (not asked) or `failed`. A state or kind this does not know is kept as
  `unknown` or with its name and kind only, and an entry with neither name nor kind is left out
  with a warning. The client waits `destinations_timeout_seconds`, 5 s by default, longer than the
  3 s siphon-pbx waits for a node of its cluster.

## [0.7.6] - 2026-12-10

### Added

- **A warm transfer can name the instance that holds the caller.** `transfer(..., connect=...)` on
  `VoiceSession` and `VoiceSessionClient` in `pipecat_siphon.pbx` sends siphon-pbx 1.0.10's
  `connect`: the consult is placed on that instance and the caller comes back to it after a decline
  or no answer, so a bot behind a load balancer keeps the whole call in one process. `warm` only;
  with another mode, or an address that is not `ws://` or `wss://` with a host, nothing is sent and
  the result is the new `TransferOutcome` `connect_refused`, as is the PBX's `422` with its reason.
  Sent only when given, since a PBX before 1.0.10 refuses the field.

- **A placed call's label in the brief.** `SessionBrief.external_ref` reads the top-level
  `external_ref` siphon-pbx 1.0.10 puts in the brief of a call placed through its call API
  (`destination.external_ref`), so the bot finds what was set up for the call before it was placed.
  None for every other call. A label siphon-pbx would have refused (not 1 to 128 printable ASCII
  characters, or a space at either end) reads as None with a warning, and the brief is still served.

## [0.7.5] - 2026-12-08

### Added

- **A bot can have siphon-pbx place a call.** `VoiceSession.originate` and
  `VoiceSessionClient.originate` in `pipecat_siphon.pbx` post a destination from the brief, or a
  number when the brief allows any, with the instructions the new call is for (siphon-pbx 1.0.9's
  `/originate`). They never raise: an `OriginateResult` is `placed` with the new call's id,
  `refused` with siphon-pbx's code and message (and `retry_after_secs` on `at_capacity` or
  `rate_limited`), or `failed`. Placed means handed over, before anything rings, and the call it
  was asked from carries on. A consult places no calls. The client waits 20 s, longer than the
  15 s siphon-pbx holds the request, and cuts instructions at its 4,000-character limit.
- **`call_someone` in the agent example.** A briefed call whose brief lists a destination reachable
  `cold`, or allows any number, gets a `call_someone` tool, checked against the brief before
  anything is sent; siphon-pbx authorises it as a `cold` transfer, so only those destinations are
  offered. Its refusals reach the model as words it can say, and the new call arrives as an
  ordinary briefed call.

## [0.7.4] - 2026-12-08

### Added

- **Naming the instance that takes the call.** `VoiceSessionClient.ready` takes `connect`, the
  `ws://` or `wss://` address of the bot instance that is to take the call's media socket, for a
  bot behind a load balancer. siphon-pbx 1.0.9 dials it for the call, and again after a warm
  transfer that was not accepted, when it is under the bot's instance domain. An address that is not
  `ws://` or `wss://` with a host is refused before anything is sent.

### Changed

- **`ready` returns a `ReadyResult`** rather than a `bool`, so a `connect` the PBX refused (`422`)
  reads as `connect_refused` with its reason, apart from a session that is not being prepared
  (`not_taken`) and a PBX that could not be reached (`failed`). It is true in a boolean context
  only when the PBX took the ready, so `if await client.ready(...)` reads as it did in 0.7.3.

## [0.7.3] - 2026-12-08

### Added

- **Stopping the call's recording.** `VoiceSessionClient.stop_recording` and
  `VoiceSession.stop_recording` in `pipecat_siphon.pbx` ask siphon-pbx (1.0.9 and later) to stop
  the call's recording, and return a `RecordingStopResult` with each of its answers, or `failed`.
  The session's stop keeps working after a completed transfer, because
  siphon-pbx keeps the token alive for this one route until hangup, and it does not wait behind a
  transfer still in flight. The client waits 20 s,
  longer than the 15 s siphon-pbx holds the request.
- **Ready, with or without recording.** `VoiceSessionClient.ready(token, record=False)` tells
  siphon-pbx that a bot a Prepare bot block told about a call is ready. `record=True` sends
  `{"record":true}`, and the block leaves by `ready_record` when the flow connected that port, by
  `ready` otherwise.

### Changed

- **The siphon-pbx voice session client is in `pipecat_siphon.pbx`.** The brief, report and
  transfer names (`VoiceSessionClient`, `VoiceSession`, `SessionBrief`, `parse_brief`, ...) live in
  `pipecat_siphon.pbx`, and the module is `pipecat_siphon.pbx.voice_session`. It still needs nothing
  beyond aiohttp, so there is no extra to install.

### Deprecated

- **The old places of the voice session names.** `from pipecat_siphon import VoiceSessionClient`
  and `pipecat_siphon.voice_session` still work, with a `DeprecationWarning` naming the new place.
  They are removed at 0.8 or 1.0.

## [0.7.2] - 2026-11-30

### Added

- **The caller the network asserted.** `ContextCaller.asserted` reads `context.caller.asserted`
  from the brief: the number the network vouches for on a call handed over by an S-CSCF, beside
  `number`, which is the From the caller writes. Absent reads as `None`, a non-text value drops
  the context like any other malformed field, and a withheld caller carries none.

## [0.7.1] - 2026-11-30

### Added

- **A foundational example on local models.** `examples/voice_bot.py` is one file and a whole phone
  bot: Whisper hears the caller, an Ollama model answers and Kokoro speaks, with the engine's VAD
  taking turns. Its `end_call` tool hangs up through the call's signalling: the pipeline ends, the
  serializer sends `stop`, and the routing script answers the engine's `server_stopped` with a BYE.
  The model is told it cannot say goodbye itself, because a 7B model told only to call the tool
  answered goodbye in text and never called it.
- **A demo call in compose.** `integration/demo/` runs SIPp and a scripted caller through both
  SIPhon engines into the example on a GPU, and writes the call to a WAV with the caller and the bot
  on separate channels.
- **A session service of your own, documented and shown.** The README's brief section now
  describes the brief and report routes as a contract anything beside siphon-sip can serve, not
  only siphon-pbx, with the fields that are required and the ones that are optional, and covers
  siphon-pbx's transfers and consults. `examples/session_service.py` is a complete one in a single
  file, briefing the bot per call with what a stand-in account lookup knows about the caller, and
  its test runs it against this package's client and the agent bot's prompt.

### Changed

- **Docstrings follow pipecat's Google style.** Args, Returns and Raises on the public API, and
  `Parameters:` for enum members and dataclass fields, with ruff's pydocstyle set to the google
  convention so it stays that way.

## [0.7.0] - 2026-11-29

### Added

- **A brief's context carries the organisation's transfer destinations.** `CallContext` gains
  `destinations`, each a `TransferDestination` with the name the bot chooses, a description and the
  modes it may be reached in (`cold`, `warm`, `refer`), and `any_number`, whether the bot may name
  a number instead (siphon-pbx #277). Never where a destination leads. A PBX that predates them
  reads as none and false. A destination siphon-pbx would not send (a name outside its rules, an
  empty or over-long description, no mode this release knows) is dropped alone, with a warning,
  and a mode from a newer PBX is passed over.
- **A bot can ask siphon-pbx to transfer the caller.** `VoiceSession.transfer` (and
  `VoiceSessionClient.transfer`) posts to the session's transfer route (siphon-pbx #279): a
  destination the brief listed or a number, the mode, and a summary cut at 1000 characters. It waits
  for the verdict, which siphon-pbx holds for up to 150 s (`TRANSFER_TIMEOUT_SECONDS` is 160), and
  never raises: the answer is a `TransferResult` with `completed`, `declined`, `no_answer`, `busy`,
  `refused` or `failed`, or `not_allowed` with the PBX's reason and message for a `403`. Anything
  else reads as `failed`. A completed transfer ends the session, so nothing is reported after it,
  and a transfer is never asked for once the call was reported on.
- **The agent example transfers a briefed caller through siphon-pbx.** When the brief lists
  destinations, or allows any number, `transfer_call` takes a destination from the brief's list (or
  a number), a mode that destination offers and a summary, in place of the control plane's single
  target. The request is checked against the brief before anything is sent. The caller's words are
  held from the model while the PBX decides. A completed transfer lets the PBX close the stream, and
  any other outcome is put to the model with the reason, so it tells the caller and carries on. A
  number may go by any mode.
- **Warm transfers and consults** (siphon-pbx #285). A brief carries `kind` (`call`, or `consult` for
  a session asking a destination whether it takes a caller on hold) and, on a consult, `summary`;
  a brief with a kind this release does not know is unreadable rather than served wrongly. A
  consult reports `Accept` or `Decline(reason)`, and never transfers. The transfer timeout is 220 s,
  over the 210 s siphon-pbx holds a warm transfer for.
- **The agent example keeps a briefed caller across sockets.** siphon-pbx closes the caller's socket
  for a warm transfer while the request is still open and, unless the transfer completes, dials the
  bot again on the same token. The request now runs outside the pipeline, the session and its
  conversation are held by token (`CallerSessions`), and a caller who comes back is carried on with
  rather than greeted, the reason the transfer failed put to the model. A caller who never comes
  back is let go after 5 minutes. A consult is served with its own instructions, the waiting caller's
  number and the summary, and only `accept_transfer` and `decline_transfer`.

### Changed

- **pipecat 1.16 is the floor; tested with 1.17.0.** The serializer encodes G.711 through
  `pipecat.audio.g711` and no longer passes the deprecated `clear_after_secs` to its resamplers, so
  a pipeline on 1.16 or newer logs no deprecation warnings from it. The agent example moves to the
  `pipecat.adapters.llm` schema paths and `report_user_turn_stopped`.
- **An interruption resets the downlink resampler.** The tail of the speech being cut off no longer
  leaks into the first frame of the next reply. This replaces `resampler_clear_after_secs`, which
  pipecat 1.16 deprecated and no longer honours.

### Fixed

- **A renegotiation that moves the wire rate no longer breaks audio on pipecat 1.16 or newer.**
  Since 1.16 a stream resampler refuses a second pair of rates, so every frame after a `start` or
  `media_renegotiate` at a new rate raised. The serializer now gives the new rate fresh resamplers.
- **The serializer imports on Python 3.13.** It used `audioop` to fold, split, duplicate and
  byte-swap channels, and 3.13 removed the module. Those four operations now run on the standard
  library's `array` (`pipecat_siphon._pcm`); G.711 and resampling were already pipecat's. Output
  is byte-identical, pinned by G.711 reference vectors and `audioop`-derived channel vectors.

## [0.6.0] - 2026-10-27

### Added

- **`ContextCalled` and `ContextCaller` read `national`**, the number as it is dialled in the
  organisation's own country, which siphon-pbx sends beside `number` from #270. Absent from an older
  PBX, and never kept for a withheld caller.
- **The agent bot can tell the caller their number and the number they dialled.** From a siphon-pbx
  brief whose context is `full`, the system prompt now says who is calling from which number and
  which of the organisation's numbers they dialled (or, outbound, that the bot placed the call and
  to which number), and that the bot may share them when asked. The caller's number goes in only
  once it reads as a number (`+` and 6 to 15 digits); otherwise it is said to be withheld or not
  known, and a display name never goes in. With context `organisation` or no brief nothing changes.
  Where siphon-pbx sends a number's `national` form (a number in the organisation's own country,
  siphon-pbx #270), that is what is said, `06...` rather than `+316...`; it is checked as digits
  alone, and one that fails falls back to E.164.
- **The agent example hears and speaks with Azure.** `BOT_STT_PROVIDER=azure` and
  `BOT_TTS_PROVIDER=azure` share one Speech resource (`AZURE_SPEECH_API_KEY`, `AZURE_SPEECH_REGION`,
  named at startup when missing), both at 16 kHz. The recognizer listens in `BOT_STT_LANGUAGE`
  (`en-US` by default); the voice is `en-US-AvaMultilingualNeural` unless `BOT_TTS_VOICE` says
  otherwise, and a configured language is held with `<lang xml:lang>` so it is spoken natively.
  pipecat 1.12's Azure voice never converts a language to Azure's locale (its base class shadows the
  conversion), so the example sends the locale itself. Installed with the `azure` extra, which adds
  `azure-cognitiveservices-speech` and `azure-core`.

## [0.5.0] - 2026-10-24

The package's one change is the clustered siphon-pbx session token below; the rest is the agent
example's.

### Added

- **The agent example runs on OpenAI's Realtime model.** `BOT_BACKEND=openai-realtime` is the
  second speech-to-speech backend beside `gemini-live`: one model hears, answers and speaks, on
  `gpt-realtime-2.1` with the voice `marin` unless `BOT_LLM_MODEL` / `BOT_TTS_VOICE` say otherwise,
  under `OPENAI_API_KEY` alone. The Realtime API takes 24 kHz PCM only and pipecat passes the
  caller's audio through unconverted, so on this backend the pipeline's input runs at 24 kHz and
  the serializer converts from the wire; at 16 kHz the model would hear the caller half again as
  fast. Its own speech detection ends the caller's turn and interrupts the bot through the
  strategies the service recommends, which the Gemini strategies would have overridden. The
  caller's side is transcribed (`gpt-4o-mini-transcribe`, `BOT_STT_MODEL`), in the configured
  language when one is set. A pinned temperature or seed is withheld, since the session has
  neither.
- **The agent example runs on Gemini's native audio.** `BOT_BACKEND=gemini-live` replaces the
  recognizer, model and voice with one Gemini Live model that hears the caller and speaks, and
  decides the caller's turns and interruptions itself, so the serializer passes on none of the
  engine's speech edges. Tools, the brief, transfers and the greeting work as on the other
  backends; a transfer hold also holds the caller's audio, since that is what the model hears. It
  speaks one language per call (`BOT_TTS_LANGUAGE`, sent as the locale Gemini expects) in one of
  its own voices (`BOT_TTS_VOICE`, `Charon` by default), on `models/gemini-3.8-live` unless
  `BOT_LLM_MODEL` says otherwise. A selection that splits it across roles is refused at startup.
  While the bot speaks, plus `BOT_ECHO_GUARD_TAIL`, the model hears silence instead of the line, so
  an echo the engine could not cancel does not cut it off (0 takes the gate out), and its start of
  speech is detected at low sensitivity.
- **The agent example speaks with ElevenLabs.** `BOT_TTS_PROVIDER=elevenlabs` streams over
  ElevenLabs' WebSocket API as raw PCM at the pipeline's 16 kHz, so nothing resamples it, beside any
  recognizer and model. It needs `ELEVENLABS_API_KEY` and an account voice id in `BOT_TTS_VOICE`,
  both named at startup when missing, and runs `eleven_flash_v2_5` unless `BOT_TTS_MODEL` says
  otherwise, a low-latency model that takes the language code, so `BOT_TTS_LANGUAGE` and
  `BOT_TTS_VOICES` reach it. The quickstart image installs it with the `elevenlabs` extra.
- **The agent example hears with ElevenLabs.** `BOT_STT_PROVIDER=elevenlabs` streams the caller to
  ElevenLabs' realtime recognizer (`scribe_v2_realtime`) at 16 kHz, committing each segment on the
  engine's speech edge, under the same `ELEVENLABS_API_KEY` as the voice. On `multi`, its default,
  it detects the language per transcript, so `BOT_TTS_FOLLOW_CALLER` and the hold for an unfinished
  English sentence work as on Deepgram; the ISO 639-3 codes it reports (`nld`) are translated to
  the configured ones (`nl`) before anything reads them.
- **The agent example hears with Soniox.** `BOT_STT_PROVIDER=soniox` streams the caller to Soniox
  (`stt-rt-v5`) at 16 kHz under `SONIOX_API_KEY`, finalized on the engine's speech edge. It hears
  every language at once and reports each transcript's, so `BOT_TTS_FOLLOW_CALLER` works on it as
  on Deepgram's `multi`; a `BOT_STT_LANGUAGE` is sent as a hint, and a language switch leaves it
  alone, since Soniox reads hints and not pipecat's `language`.

### Fixed

- **A session token from a clustered siphon-pbx is accepted.** A clustered node mints
  `<token>.<node id>` and routes the brief and the report on the node, but `session_token_from`
  accepted only the plain token, so the bot answered without its brief and nothing could be
  reported. The node suffix is now accepted as siphon-pbx's `NodeId` allows it (letters, digits,
  `.`, `_`, `-`, starting with a letter or digit, at most 63) and passed on unchanged; a plain token
  and a dial-in without a session behave as before.

## [0.4.1] - 2026-10-23

Nothing in the package itself changed beyond its version: the fix is the quickstart's image.

### Fixed

- **The quickstart image builds again.** `siphon-control` 0.9.0 needs Rust 1.89, newer than Debian's
  own rustc, so the stage that compiles it from its sdist failed. It now installs a pinned toolchain
  through a pinned rustup-init, checked against its published SHA-256; only that build stage carries
  it.

## [0.4.0] - 2026-10-20

The package reads siphon-pbx's versioned call context in a voice session's brief
(`SessionBrief.context`, `CallContext`, `parse_context`). The agent example serves each call with
the configuration whoever handed it over names.

### Added

- **One agent can serve many configurations, chosen by whoever handed the call over.**
  `BOT_CONFIGURATIONS_DIR` holds `<key>.yaml` files that set the system prompt (or a prompt file
  beside them), transfer target and caller lookup. siphon-pbx names the key with the brief's
  `context.organisation.external_ref`. siphon-sip names it with a `bot_configuration` handover
  var, waited for up to 3 s since the stream is dialled first. The caller lookup takes its number
  from the same source instead of the URL, and a known organisation's name and local time reach
  the prompt. A missing or wrong file falls back to the bot's own settings, and startup refuses
  a wrong one.
- **`SessionBrief.context`** reads siphon-pbx's versioned call context (`CallContext`, with
  `parse_context`): an unknown version or a malformed context counts as none, and a withheld or
  unrecognised privacy drops the caller's number and name.

## [0.3.0] - 2026-10-19

The package gains two pieces beside the serializer: `PlacedCalls`, which places a call through
siphon-sip's control plane and follows it to an outcome, and `VoiceSessionClient` /
`VoiceSession`, which fetch a siphon-pbx voice session's brief and send its report. It now names
`aiohttp`, which pipecat already required at the same range. `__version__` reads 0.3.0; it had
been left at 0.1.0 since the first release.

### Added

- **The agent example can call the caller back.** With `BOT_CALL_BACK_URI` set (a SIP URI with
  `{number}`) and a control plane, the model gets a `call_back(minutes, reason)` tool. It rings
  the number asserted in the handed-over INVITE's P-Asserted-Identity once the call is over,
  `minutes` later (at most `BOT_CALL_BACK_MAX_DELAY`, 60), and opens that call about `reason`.
  A withheld or missing identity means no callback, and the model never names the number. There
  is one callback per number, held in-process: each one lost when the bot stops is logged.
  `PlacedCalls.place` takes a `destination_label` for logs that must not show the destination.
- **A bot behind siphon-pbx is briefed before it speaks and reports how the call went.**
  `pipecat_siphon.VoiceSessionClient` fetches a voice session's brief
  (`GET /voice/sessions/{token}`, the bot's secret as a bearer) and sends its one report
  (`chose` / `finished` / `failed`). `VoiceSession` keeps that to one report per call. Briefs
  read as the PBX's own serializer emits them, and anything else reads as no brief and never
  raises. In the agent example, `BOT_PBX_URL` and `SIPHON_PBX_BOT_SECRET` turn it on. The block's
  instructions join the system prompt and its options become a `choose_option` tool. `end_call`
  reports `finished` rather than hanging up, a pipeline error reports `failed`, and a missing
  brief falls back to the bot's own configuration.
- **The agent example can look up the caller's account details, and the weather.** With
  `BOT_CALLER_LOOKUP_URL` set, a URL with `{caller}` in it, the model gets a `caller_lookup` tool
  that fetches it for the number in the media socket's `caller` query parameter and passes the JSON
  object back, scalars and one level of lists and objects, at most 2 KB. The number is checked to
  be 6 to 15 digits and the tool takes no arguments, so the model cannot be talked into looking up
  somebody else. `BOT_CALLER_LOOKUP_DESCRIPTION` says what the lookup is for. A missing number, a
  failure status, an unreadable or oversized answer, or no answer within 1.5 s reach the model as
  "not available", and the number is only ever logged masked. `BOT_WEATHER=on` adds a `weather`
  tool on open-meteo, which needs no key. Both are off unless configured, and the prompt mentions
  only what is on.
- **The agent example can transfer a caller without asking the caller's phone.**
  `BOT_TRANSFER_MODE=bridge` (the default stays `refer`) has `transfer_call` ring the destination
  through the control plane's `dial` with `on_answer: "bridge"` instead of REFERing the caller,
  for phones that accept a REFER with a `202` and then never place the call. The caller stays with
  the bot while the destination rings, `BOT_TRANSFER_RING_TIMEOUT` (30 s) long, and is joined to it
  when it answers. `ChannelBridged` is the completed verdict and `DialFailed` the failed one, so a
  busy or unanswered destination keeps the caller and is put to the model exactly like a refused
  REFER. The next hop and the identity the leg presents come from the call's handover vars. After
  the bridge the bot leaves its media stream for SIPhon to close, ending its pipeline itself only
  if the stream is still open 10 s later.
- **A bot can place a call.** `pipecat_siphon.PlacedCalls` places one through siphon-sip's control
  plane (`originate` with `media=True`), so the engine dials the bot when the callee answers, and
  adds `placed=<channel>` to the `ws_uri` so that dial-in names its call before `start` arrives: a
  bot that speaks first has to know whom it rang. The call's control events resolve to a
  `CallOutcome` (answered, rejected with its SIP status, timed out, failed, ended), and every path
  resolves: a call siphon never reports on is hung up after its ring timeout, and one answered
  without the engine reaching the bot is hung up rather than left silent. The agent example's
  `--call <sip-uri>` uses it to ring one number, greet as the caller (`--call-context` says what
  about), and exit 0 or 1 by how the call went; `end_call` and `transfer_call` work on it as on a
  call coming in. Needs `siphon-control` 0.9.0 or newer, the first whose `originate` returns the
  placed `Call`; the quickstart pins 0.9.0.

- **The agent example speaks a configured language, and switches when the caller asks.** Its voice
  was built with no language, so Cartesia spoke English and read a Dutch reply in an English
  accent. `BOT_TTS_LANGUAGE` now reaches every synthesizer that takes one, `BOT_TTS_VOICES` gives
  each language its own voice (the language alone does not remove an accent; a native or
  multilingual voice does), and `BOT_TTS_LANGUAGES` with more than one entry gives the model a
  `set_speaking_language` tool that changes the voice through pipecat's `TTSUpdateSettingsFrame`
  for the rest of the call, a pinned recognizer included. `BOT_TTS_FOLLOW_CALLER=true` follows the
  language the recognizer hears, after two stretches of speech in a row, so one misheard word does
  not flip it. Kokoro has no Dutch, so a language the local voice cannot speak natively stops the
  bot at startup. With none of these set, every service is built exactly as before.

### Changed

- **The quickstart and the integration harness run siphon-rtp 0.15.2 and siphon-sip 1.15.0**
  (were 0.9.0 and 1.9.1). The bridge protocol is unchanged across those releases; all three
  harness scenarios pass against them.

### Fixed

- **The agent example takes Google's application default credentials for speech.** With
  `stt` or `tts` set to `google` it demanded `GOOGLE_APPLICATION_CREDENTIALS`, which forced a
  service-account key file onto a Google Cloud VM that already has an identity from the metadata
  server. Startup now asks `google.auth.default()` instead, and with no credentials at all still
  stops, naming both the variable and the metadata server. The recognizer also needs a project, so
  credentials that name none stop it too, pointing at `GOOGLE_CLOUD_PROJECT`.
- **A transfer the caller's phone refused left the caller on a silent line.** `transfer_call` ended
  the bot as soon as the REFER was sent, and many phones refuse a REFER from the network (`405`,
  `403`), so the caller sat in silence until the node hung up. The bot now keeps the call until the
  verdict: a completed transfer, or the call ending (`call_ended`, which a phone that BYEs its old
  leg right after dialling the destination also produces), ends it as before; a failed one, or no
  verdict within `BOT_TRANSFER_VERDICT_TIMEOUT` (60 s), is put to the model, which tells the caller
  and carries on. The caller's words are held from the model while the transfer is decided, and a
  second transfer asked for in that time is refused.

## [0.2.2] - 2026-09-28

Nothing in the package itself changed: `src/pipecat_siphon` is byte-identical to 0.2.1. What is new
is the examples, CI, and the README that PyPI shows.

### Added

- **The agent example reads its persona from a file, `BOT_SYSTEM_PROMPT_FILE`, and ships one.** A
  persona worth writing runs to paragraphs, which one `.env` line carries badly. The file is read on
  every call, and the quickstart mounts `examples/prompts/` over the image's copy, so a persona can
  be tuned between calls without a restart. Setting both it and `BOT_SYSTEM_PROMPT` stops the bot at
  startup rather than letting one silently win, as does a path that cannot be read. The shipped
  `escalation_demo.txt` is a shop's customer line that offers a fix once and then transfers a caller
  who insists on the manager, which exercises barge-in and `transfer_call` in one call.

### Changed

- **The agent example moves to pipecat 1.12 and answers a turn it could not make out.** Before 1.12
  a caller turn that ended with nothing recognised in it simply did not run the model, so the bot
  said nothing — and silence after somebody speaks reads as a dropped call rather than as a missed
  word. 1.12 runs the model on one of those, and the example keeps that on and replaces the prompt:
  what ships is three sentences written for a chat window that ask the model to re-ask its own
  question, and this is a voice route, so it is one spoken sentence instead. A caller who simply
  goes quiet is still left alone, for the same reason `idle_timeout_secs` is unset — a pause is
  someone thinking. Recovery is capped at one in a row, which is the guard that matters on a leg
  whose echo the engine cannot cancel: the bot's own voice can open a turn whose transcript the echo
  guard then drops, and that is indistinguishable from a caller who was not heard.
- **The example asks for pipecat 1.12; the package still installs against 1.8.** The serializer does
  not use anything newer, so the wheel's own requirement is unchanged and its tests now run against
  that floor in their own CI job rather than the claim going unexercised. `[dev]` asks for 1.12
  because it is the example's tests that need it.

### Added

- **A provider per role in the agent example, instead of one backend for all three.** The bot does
  three jobs, and `BOT_LLM_PROVIDER`, `BOT_STT_PROVIDER` and `BOT_TTS_PROVIDER` each choose who does
  one of them: `anthropic`, `google` or `openai`, or `local` for a model on the host. `BOT_BACKEND`
  stays as a preset that sets all three (`cloud` is Claude, Deepgram and Cartesia; `local` keeps
  everything on the host), so an existing deployment is unaffected. One string for all three roles
  would have needed a name per combination, and the useful ones are mixed: a hosted model with a
  local recognizer, or a local model with a hosted voice. Which credentials are required follows
  from the selection, and the bot still names what is missing at startup rather than at the first
  call. Note that Gemini and Google's speech APIs are different products with different credentials
  — `GOOGLE_API_KEY` against `GOOGLE_APPLICATION_CREDENTIALS` — and that an image carries only the
  libraries it was built with, so a mix outside the two presets needs `BOT_EXTRAS` at build time.
- **A local backend for the agent example.** `BOT_BACKEND=local` runs the three models on the host
  instead of the vendors: an OpenAI-compatible LLM server (llama.cpp's `llama-server`, a new `llm`
  service under the quickstart's `local` compose profile), faster-whisper and Kokoro. The turn
  strategies, the echo guard and the tools are the same objects on both paths. Whisper and Kokoro
  each load their model in their constructor and the example builds its services per call, so as
  shipped every call would pay a model load before the greeting; the local path shares one loaded
  model per process and loads it at startup instead. The vendor keys are no longer required by
  compose: the bot checks what its selected backend needs when it starts and names what is missing.
- **Pinned sampling for the agent example.** `BOT_LLM_TEMPERATURE` sets the model's temperature on
  both backends and `BOT_LLM_SEED` its seed on the local one; the cloud model takes no seed. Both
  are unset by default, which leaves each model server's own defaults. Pin them when calls are
  compared with each other: a scenario repeated a hundred times measures the agent only if the
  model samples the same way every time.
- **An observer hook in the agent example.** `run(arguments, observer_factory=...)` builds an
  observer for each call from that call's serializer, which is what learns the SIP Call-ID, and
  attaches it to the call's pipeline. The example's own entrypoint passes none.

### Fixed

- **OpenAI's voice would have played a third slow and a fifth flat.** Its speech endpoint emits PCM
  at one rate and takes no rate parameter, so asking it for the pipeline's 16 kHz does not change
  the bytes — it only labels 24 kHz audio as 16 kHz, and pipecat warns and carries on. The service
  is now built at the rate it actually emits and the output transport resamples on the way to the
  wire, which is the one place in the process that converts.
- **A probe against a cold bot reported no audio on a working bot.** The window was three seconds
  and the first greeting of a process takes longer than that: the recognizer and synthesizer are
  still opening their sockets and the model has nothing cached. Measured at 3.2 s on the default
  providers, against a 3.0 s window. The default is eight seconds now. A false negative in the tool
  whose whole job is telling a broken model apart from a broken media path is worse than a slow
  check, because it sends you to the wrong half.
- **A pinned seed reached a model whose API has none.** It was gated on the backend being the local
  one, which was true while only that path spoke the OpenAI API. It is now a property of the
  provider, so Gemini and OpenAI get the seed and Anthropic, which has no such parameter, does not.
- **The model could wait five seconds after the caller had finished speaking.** Two processors
  decided the caller's turn from the same frames: a turn processor, and behind it the aggregator
  that releases the context to the model. When the recognizer announces a transcription latency
  (pipecat assumes one second for a service that sets none) and the word count opens the turn on
  the transcript, the processor cancels its pending end-of-turn timer before it announces the
  start, and that cancellation yields. The aggregator handles the transcript in the gap, ahead of
  the turn it belongs to, and then cannot end that turn: it waited out pipecat's five-second
  fallback. Measured on a call, the processor ended the turn 200 ms after the caller said goodbye
  and the model was asked 5.0 s after that. Having the aggregator follow the processor's
  decisions instead of repeating them stalls the same way. The turn processor is gone, and the
  aggregator runs the strategies itself.
- **The echo guard dropped the second half of a sentence.** A caller who said "my name is", paused,
  and said the name lost the name. Every caller turn interrupts, the interruption sends the engine
  a `clear`, and the engine acknowledges each one with a mark whether or not anything was playing.
  The serializer reports that mark as the bot stopping, so the example's speech monitor restarted
  its echo tail while the bot had been silent for seconds, and the guard discarded whatever the
  caller said in the next 0.8 s. The monitor now takes a stop as an edge only after the bot has
  actually spoken.
- **The bot said it was hanging up or transferring, and then did not.** The prompt and the tool
  descriptions asked for the words first and the tool after them. Models served locally took that
  as two turns: they spoke the line and stopped. Replayed from a call, a 4B and a 30B model both
  made 0 of 5 hangups and 0 of 5 transfers. The prompt now asks for the tool first and the words
  after it returns, which pipecat already supports by running the model again on the tool's
  result; the same replay made 10 of 10 of each, with the goodbye and the handover line spoken by
  that second reply. The farewell wait gives that reply longer to start, because it now includes
  a second pass through the model.
- **A transfer that completed was logged as failed.** The verdict was read from the status code
  alone, and a completed transfer can arrive with reason OK and no code. The verdict's kind now
  decides, and the code is reported alongside it when there is one.
- **The bot could hang up just before its goodbye played.** The farewell wait counted any speech
  earlier in the call as the farewell having started, so with the tool called before the goodbye
  it took the silence in between for the end of it. Measured on a call: the line went 40 ms before
  the goodbye would have played. Only speech that starts after the tool fires counts now.

### Changed

- **The agent example waits for the rest of a sentence the caller stopped in the middle of, on
  both backends.** A caller who said "my name is", paused and then said the name was answered
  after the first half: the turn ended on a fixed 0.2 s of silence, and the name arrived while the
  bot was talking, where the echo guard dropped it. A turn that would end on an English transcript
  stopping on a word a sentence cannot end on ("is", "the", "to", "and", "my" and a few more) is
  now held open for up to 1.5 s, and speech resuming in that time joins the same turn; anything
  else ends exactly as before. The end of the turn is still decided by pipecat's speech-timeout
  strategy, which the hold wraps rather than replaces, so a transcript the recognizer is still
  delivering is still waited for. Whether the word list applies is decided per transcript: by the
  language the recognizer reports for it, or by the configured language when it reports none, so a
  recognizer set to `multi` that reports nothing is never held. pipecat's bundled smart-turn model
  was tried first and misjudged phone-band speech both ways: "my name is" passed through an 8 kHz
  channel read as finished, and a recorded "goodbye" as unfinished.

## [0.2.1] - 2026-09-05

Nothing in the package itself changed: `src/pipecat_siphon` is byte-identical. Everything below is
the examples, which is where the defects were — four of them silent, each one presenting as a bot
that connects, reports healthy and never speaks.

### Fixed

- **The greeting ran against an empty context**, so every call opened with an HTTP 400
  (`messages: at least one message is required`) and the bot stayed mute until the caller said
  something. It reads as a dead line, which sends people to the media path. The context is now
  seeded with a bracketed stage direction. Seeding also *clears* the previous call's transcript,
  which matters now that the server outlives a call.
- **`fallbacks` and `betas` were passed through the Anthropic service's `extra`** and could never
  work. Pipecat does call the beta endpoint, but overwrites `betas` with its own interleaved
  thinking flag *after* merging `extra`, so `fallbacks` arrived without the beta that would make
  it legal and every turn 400'd, greeting included. Both keys are dropped, with the constraint
  named in a comment; fixing it properly means merging `betas` upstream in pipecat.
- **`--fast` could not have worked** for the same reason — fast mode needs its beta flag on the
  request, and that flag was being overwritten — so the option is gone rather than left in
  `--help` promising something it never delivered.
- **Output frames ignored the negotiated ptime.** Pipecat's transport defaults to four 10 ms
  chunks, so both examples sent 40 ms per frame against a 20 ms wire. An engine that stamps each
  received frame as one ptime then advances the RTP timestamp at half the rate of the audio and
  every packet overlaps its predecessor: impeccable packet by packet, silent on the handset.
  Recent engine builds drain by samples and rescue it, but one frame per ptime is what the
  protocol asks for and it is the lower-latency shape.
- **The pipeline worker cancelled itself after five idle minutes**, taking the runner and the
  listening socket with it, so every call after the first five-minute gap was refused at the TCP
  connect. These are servers the engine dials into; idling between calls is the normal state.
  `idle_timeout_secs=None` in both examples.
- **`output_config.effort` was a free-standing constant beside `MODEL`.** It is valid on the
  pinned model and rejected outright by others, so switching models for latency produced a 400 on
  every turn. Effort is now bound to the model, and an unlisted model sends none.
- The serializer's wire rate is stated up front rather than left to be discovered from `start`,
  so no resampler is built for the handful of frames before it arrives and then discarded.

### Added

- **`examples/quickstart/`** — the whole path end to end: siphon-sip registers to a SIP provider,
  inbound calls on that registration are handed to the bot, and the bot can hang up. Config,
  routing script and a README of what goes wrong. Provider-neutral; credentials come from the
  environment.
- **A control plane in `examples/agent_bot.py`**, given `--control-url`: the model gets an
  `end_call` tool that says goodbye, waits for the words to actually finish playing, and then
  drops the line. The tool takes no arguments on purpose — it acts on the call the bot is already
  on, and an argument would be a model-chosen string reaching a verb that can hang up a stranger.
  The control connection retries with backoff, so starting the bot before the engine is a routine
  race rather than an exit.
- **`examples/probe.py`** — opens the media WebSocket, sends `start`, streams silence and reports
  how much audio comes back and how soon. No phone, no SIP stack, no engine; it separates "the AI
  is broken" from "the media path is broken" in seconds.
- **The platform side is documented**, in the example's docstring and the quickstart config. The
  engine's built-in `voice_ai` profile sets neither `received_from` (without which a NATed caller
  is gated out entirely, on a call whose signalling is clean throughout) nor `ws_vad_engine` /
  `ws_vad_min_speech_ms` (without which barge-in fires on a cough or on one burst of the bot's own
  echo).
- Tests for the example's own logic — the farewell wait and the media/control correlation — with
  the control call faked, so no Rust toolchain enters the CI path.

## [0.2.0] - 2026-09-04

The first release published to PyPI. `0.1.0` was the initial code drop and never left the
repository, so `pip install pipecat-siphon` starts here.

### Changed

- Moved to `pipecat-ai` 1.8, and the floor with it (`>=1.8.0,<2`). 1.8.0 moved the pipeline's
  sample rates out of `StartFrame` and into the `FrameProcessorSetup` a transport hands every
  processor, deprecating the old reads; `SiphonFrameSerializer.setup()` now takes that object,
  which is what the transport was already passing. The non-fatal `error` mapping also stops
  passing `ErrorFrame(fatal=False)`, another 1.8 deprecation and the default anyway -- a fatal
  engine error still becomes a `CancelWorkerFrame`, which is what pipecat now recommends instead
  of a fatal frame. The wire, the frame mapping and every parameter are unchanged.

- Documentation aligned to the siphon-rtp 0.3.x/0.4.x line. The bridge control envelope is
  untouched across all of it -- `crates/siphon-rtp-media/src/bridge/protocol.rs` has not changed
  since before 0.2.0 -- so the serializer, the protocol module and the engine-emitted wire fixtures
  are unaffected and there is no code change here. What did change is the surface a *controller*
  drives, and the README now says so: the selectable wire rate (`ws_sample_rate` /
  `ws_tee_sample_rate`) is released rather than unreleased, with the advice to set it to the
  pipeline's own rate so the one conversion in the path is the engine's; the turn-taking flags gain
  `ws_vad_engine` (`energy` / `neural`) and `ws_vad_min_speech_ms`; a new section covers which
  callers a takeover can terminate now that `answer_local` handles SDES-SRTP, DTLS-SRTP and full
  ICE, with the stable refusal tokens for the shapes it cannot; and another covers the 0.4.0
  takeover-bridge lifecycle, where `attach_ws_bridge` / `detach_ws_bridge` can put a bot on a call
  that is already up, move it to a different bot, or hand the two parties back to each other, and
  `ws_bridge_ended` finally tells a controller when the bot's socket died.

### Added

- `examples/agent_bot.py`, a conversational demo bot: the caller's speech goes to a streaming
  recognizer, the transcript to Claude, and the reply to a streaming voice, with the turn taking
  left to the engine (`ws_vad` / `ws_barge_in`) rather than to a VAD analyzer in the pipeline. It
  runs the pipeline at the negotiated wire rate, so neither side of the socket resamples.

- The harness runs on a fresh clone. siphon-sip and siphon-rtp default to their published
  release images rather than to builds of checkouts beside this repository, so `./run.sh` needs
  Docker and nothing else; only the bot and the UAC are built, from this repository. Naming a
  checkout (`SIPHON_RTP_PATH` / `SIPHON_SIP_PATH`) still builds that component from source, which
  is what you want when the engine change is yours, and `SIPHON_RTP_IMAGE` / `SIPHON_SIP_IMAGE`
  pin a different release without one.

- A four-way integration harness under `integration/`: SIPp to siphon-sip to siphon-rtp to a
  pipecat bot using this serializer, in compose, with no mocks in the path. Three scenarios, all
  asserting on audio rather than on connectivity -- a Goertzel check on the RTP that returns to
  the caller for the round trip, VAD edge timing plus barge-in flush latency for turn taking, and
  a wideband run that negotiates a 16 kHz wire over an 8 kHz G.711 leg with `ws_sample_rate` and
  checks the audio comes back at the pitch it went out at, which is the case this serializer's
  rate reconciliation exists for. Not wired into CI; see `integration/README.md` for why.

## [0.1.0] - 2026-08-20

First release.

### Added

- `SiphonFrameSerializer`, a `pipecat.serializers.base_serializer.FrameSerializer` for the
  siphon-rtp media WebSocket protocol: binary L16/PCMU/PCMA audio frames plus the
  `{"type", "data"}` JSON control envelope, in both directions.
- `pipecat_siphon.protocol`, a dependency-free transcription of the engine-side message
  definitions, byte-exact against the engine's own `serde` output (field order, camelCase keys,
  omit-when-absent optionals).
- Negotiated-wire-rate handling: the `start` envelope's `sampleRate` is authoritative and is
  reconciled against the pipeline's rates with pipecat's own streaming resampler, in both
  directions, including a `media_renegotiate` mid-stream.
- Stereo tee support: channel 0 caller, channel 1 callee, selectable per `stereo_input`
  (`caller`, `callee`, `mix`, `interleaved`).
- Engine-side VAD turn boundaries (`speech_started` / `speech_stopped`) mapped to either the VAD
  frames pipecat's default turn-start strategy consumes or explicit user-turn frames, plus an
  optional interruption.
- DTMF, playout marks, graceful `stop`, and fatal/non-fatal `error` handling.
- A runnable parrot-bot example under `examples/`.

### Notes

- Verified against `pipecat-ai` 1.7.0 on Python 3.11 and 3.13.
- `FrameSerializer` in pipecat 1.7 has no `type` property and no `FrameSerializerType`; the
  transport decides binary versus text from the return type of `serialize`.
