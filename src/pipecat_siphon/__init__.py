"""Pipecat frame serializer for the siphon-rtp media WebSocket protocol.

siphon-rtp keeps its own native wire: binary L16 audio frames alongside a small
``{"type", "data"}`` JSON control envelope. This package is the adapter that lets a pipecat
pipeline speak it, in the same shape as the serializers pipecat ships in tree.

The engine dials out as the WebSocket client, so a bot built on this is a WebSocket *server*.

What a bot says to siphon-pbx about its call (the brief, a report, a transfer) is in
`pipecat_siphon.pbx`.
"""

import warnings
from typing import Any

from pipecat_siphon.outbound import (
    CallOutcome,
    ControlCall,
    PlacedCall,
    PlacedCalls,
    PlacingClient,
    outcome_from_event,
)
from pipecat_siphon.protocol import (
    ClearData,
    ControlMessage,
    Direction,
    DtmfData,
    Encoding,
    Endianness,
    ErrorData,
    EventData,
    MarkData,
    MediaFormat,
    PlaySource,
    PlayStartData,
    PlayStopData,
    RenegotiateData,
    SiphonProtocolError,
    SpeechData,
    SpeechStartedData,
    SpeechStoppedData,
    StartData,
    StopData,
    encode_control,
    parse_control,
)
from pipecat_siphon.serializer import (
    SiphonFrameSerializer,
    SpeechFrameMode,
    StereoInputMode,
)

__version__ = "0.7.4"

__all__ = [
    "CallOutcome",
    "ClearData",
    "ControlCall",
    "ControlMessage",
    "Direction",
    "DtmfData",
    "Encoding",
    "Endianness",
    "ErrorData",
    "EventData",
    "MarkData",
    "MediaFormat",
    "PlacedCall",
    "PlacedCalls",
    "PlacingClient",
    "PlaySource",
    "PlayStartData",
    "PlayStopData",
    "RenegotiateData",
    "SiphonFrameSerializer",
    "SiphonProtocolError",
    "SpeechData",
    "SpeechFrameMode",
    "SpeechStartedData",
    "SpeechStoppedData",
    "StartData",
    "StereoInputMode",
    "StopData",
    "__version__",
    "encode_control",
    "outcome_from_event",
    "parse_control",
]


_MOVED_TO_PBX = frozenset(
    {
        "Accept",
        "BriefOption",
        "CallContext",
        "Chose",
        "ContextCalled",
        "ContextCaller",
        "ContextOrganisation",
        "ContextTrunk",
        "Decline",
        "Failed",
        "Finished",
        "Report",
        "SessionBrief",
        "SessionKind",
        "TransferDestination",
        "TransferMode",
        "TransferOutcome",
        "TransferResult",
        "VoiceSession",
        "VoiceSessionClient",
        "encode_report",
        "encode_transfer",
        "parse_brief",
        "parse_context",
        "session_token_from",
    }
)
"""The voice session names that lived here until `pipecat_siphon.pbx`. Removed at 0.8 or 1.0."""


def __getattr__(name: str) -> Any:
    """Serve a voice session name from its old place, with a `DeprecationWarning`."""
    if name not in _MOVED_TO_PBX:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    warnings.warn(
        f"pipecat_siphon.{name} moved to pipecat_siphon.pbx.{name}; "
        "the old name goes at 0.8 or 1.0",
        DeprecationWarning,
        stacklevel=2,
    )
    from pipecat_siphon import pbx

    return getattr(pbx, name)
