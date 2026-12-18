"""The foundational example: its hang-up tool, what the model is offered, and its wiring.

The speech services are never built here: Whisper loads its model and Kokoro downloads its files
in their constructors, and a test suite has no business on the network. Everything around them is.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from pipecat.adapters.llm.services.open_ai_adapter import OpenAILLMAdapter
from pipecat.frames.frames import (
    EndWorkerFrame,
    Frame,
    FunctionCallResultProperties,
    TTSSpeakFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from starlette.routing import WebSocketRoute

import voice_bot
import wire_fixtures as wire


@dataclass
class RecordingLLM:
    """Stands in for the LLM service: records what the tool pushes, in order."""

    pushed: list[tuple[Frame, FrameDirection]] = field(default_factory=list)

    async def push_frame(
        self, frame: Frame, direction: FrameDirection = FrameDirection.DOWNSTREAM
    ) -> None:
        self.pushed.append((frame, direction))


@dataclass
class RecordingParams:
    """The parts of ``FunctionCallParams`` that ``end_call`` touches."""

    llm: RecordingLLM = field(default_factory=RecordingLLM)
    results: list[tuple[Any, FunctionCallResultProperties | None]] = field(default_factory=list)

    async def result_callback(
        self, result: Any, *, properties: FunctionCallResultProperties | None = None
    ) -> None:
        self.results.append((result, properties))


async def test_end_call_says_goodbye_and_then_ends_the_pipeline() -> None:
    params = RecordingParams()

    await voice_bot.end_call(params)  # type: ignore[arg-type]

    assert len(params.results) == 1
    _, properties = params.results[0]
    # The model is not asked again: the goodbye below is the last thing said.
    assert properties is not None and properties.run_llm is False

    frames = [frame for frame, _ in params.llm.pushed]
    assert len(frames) == 2
    assert isinstance(frames[0], TTSSpeakFrame) and frames[0].text == voice_bot.GOODBYE
    assert isinstance(frames[1], EndWorkerFrame)
    # Both downstream, the end behind the goodbye, so the goodbye is played before the end:
    # the serializer then sends `stop`, and the SIP side hangs up on `server_stopped`.
    assert all(direction is FrameDirection.DOWNSTREAM for _, direction in params.llm.pushed)


def test_the_model_is_offered_end_call_with_its_docstring() -> None:
    context = voice_bot.build_context()

    tools = OpenAILLMAdapter().to_provider_tools_format(context.tools)  # type: ignore[no-untyped-call, arg-type]

    assert [tool["function"]["name"] for tool in tools] == ["end_call"]
    description = tools[0]["function"].get("description", "")
    assert "hang up" in description
    assert tools[0]["function"]["parameters"]["properties"] == {}


def test_the_prompt_leaves_the_goodbye_to_the_tool() -> None:
    # A 7B model told only "call end_call when the caller says goodbye" answered goodbye in text
    # and never called it. Telling it that it cannot say goodbye itself is what made it call.
    assert "end_call" in voice_bot.SYSTEM_PROMPT
    assert "cannot say goodbye" in voice_bot.SYSTEM_PROMPT


async def test_turns_come_from_the_engine_vad() -> None:
    serializer = voice_bot.build_serializer()
    assert serializer.wire_sample_rate == voice_bot.SAMPLE_RATE

    await serializer.deserialize(wire.START_16K)
    started = await serializer.deserialize(wire.SPEECH_STARTED)
    stopped = await serializer.deserialize(wire.SPEECH_STOPPED)

    assert [type(frame) for frame in started] == [VADUserStartedSpeakingFrame]
    assert [type(frame) for frame in stopped] == [VADUserStoppedSpeakingFrame]


def test_the_transport_writes_one_frame_per_ptime_at_the_wire_rate() -> None:
    params = voice_bot.build_transport_params(voice_bot.build_serializer())

    assert params.audio_in_sample_rate == voice_bot.SAMPLE_RATE
    assert params.audio_out_sample_rate == voice_bot.SAMPLE_RATE
    assert params.audio_out_10ms_chunks * 10 == voice_bot.PTIME_MS
    assert isinstance(params.serializer, type(voice_bot.build_serializer()))


def test_every_path_is_a_call() -> None:
    routes = [route for route in voice_bot.build_app().routes if isinstance(route, WebSocketRoute)]

    assert [route.path for route in routes] == ["/{path:path}"]
