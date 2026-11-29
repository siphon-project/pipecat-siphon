"""Foundational voice bot: a phone call into a local speech-to-text, LLM and text-to-speech chain.

The SIPhon RTP engine (siphon-rtp) anchors the call's RTP and dials this server's WebSocket once
per call, so the bot is a *server* and each accepted socket is one call. Everything runs locally:

- Whisper (faster-whisper) hears the caller,
- an Ollama model writes the reply,
- Kokoro speaks it.

Turn taking is the engine's: its voice activity detector sends ``speech_started`` and
``speech_stopped``, which the serializer turns into the VAD frames pipecat's turn strategies
consume. There is no VAD analyzer in this pipeline. When the caller talks over the bot, the
interruption becomes a ``clear`` on the wire and the engine drops the speech it had queued.

The model can hang up: its ``end_call`` tool says goodbye and ends the pipeline, the serializer
sends ``stop``, the engine reports the bridge ended with ``server_stopped``, and the SIP side's
routing script answers that with a BYE (``b2bua.terminate``). A caller who hangs up first ends the
pipeline the other way round, through the ``stop`` the engine sends.

Run it::

    uv add "pipecat-siphon" "pipecat-ai[kokoro,ollama,whisper,websocket]" uvicorn
    ollama pull qwen2.5:7b
    python examples/voice_bot.py --host 127.0.0.1 --port 9001

and point the engine at it in the offer profile::

    {"ws_uri": "ws://127.0.0.1:9001/stream", "ws_sample_rate": 16000, "ws_vad": true,
     "ws_barge_in": true}

Kokoro runs on the CPU build of onnxruntime that pipecat's ``kokoro`` extra installs. To run it on
an NVIDIA GPU, replace that build (both install the same module, so remove the CPU one first)::

    uv pip uninstall onnxruntime
    uv pip install "onnxruntime-gpu[cuda]==1.26.0"
    export ONNX_PROVIDER=CUDAExecutionProvider

1.26.0 is the last build on CUDA 12, the CUDA major Whisper's engine (ctranslate2) needs, so the
two share one cuBLAS and cuDNN. ``integration/demo/bot/Dockerfile`` does exactly this.

Environment:

- ``OLLAMA_BASE_URL``: the Ollama OpenAI-compatible endpoint (``http://localhost:11434/v1``).
- ``OLLAMA_MODEL``: the model to answer with (``qwen2.5:7b``).
- ``WHISPER_MODEL``: the faster-whisper model (``distil-medium.en``).
- ``WHISPER_DEVICE``: ``cuda``, ``cpu`` or ``auto`` (``auto``).
- ``KOKORO_VOICE``: the Kokoro voice (``af_heart``).
"""

from __future__ import annotations

import argparse
import os

import uvicorn
from fastapi import FastAPI, WebSocket
from loguru import logger
from pipecat.frames.frames import (
    EndWorkerFrame,
    FunctionCallResultProperties,
    LLMRunFrame,
    TTSSpeakFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
    LLMUserAggregatorParams,
)
from pipecat.services.kokoro.tts import KokoroTTSService
from pipecat.services.llm_service import FunctionCallParams
from pipecat.services.ollama.llm import OLLamaLLMService
from pipecat.services.whisper.stt import WhisperSTTService
from pipecat.transports.websocket.fastapi import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)
from pipecat.turns.user_start import VADUserTurnStartStrategy
from pipecat.turns.user_stop import SpeechTimeoutUserTurnStopStrategy
from pipecat.turns.user_turn_strategies import UserTurnStrategies
from pipecat.workers.runner import WorkerRunner

from pipecat_siphon import SiphonFrameSerializer

SAMPLE_RATE = 16000
"""The wire rate the offer profile asks for, and the rate the whole pipeline runs at."""

PTIME_MS = 20
"""The engine's packetization time: one WebSocket frame per RTP packet."""

SYSTEM_PROMPT = (
    "You are a friendly assistant on a phone call. Your replies are spoken aloud, so answer in "
    "one or two short sentences of plain speech: no lists, no markdown, no emoji. You cannot say "
    "goodbye yourself: when the caller wants to end the call, call the end_call tool, which says "
    "goodbye for you and hangs up."
)

GOODBYE = "Thanks for calling. Goodbye!"
"""Spoken by ``end_call`` itself, so the call never ends on whatever the model chose to say."""


async def end_call(params: FunctionCallParams) -> None:
    """Say goodbye to the caller and hang up.

    Call this whenever the caller says bye, thanks that is all, or otherwise wants to end the call.

    Args:
        params: The function call's parameters, which carry the LLM service to push frames from.

    """
    await params.result_callback(
        {"ended": True}, properties=FunctionCallResultProperties(run_llm=False)
    )
    await params.llm.push_frame(TTSSpeakFrame(GOODBYE))
    # Downstream, behind the goodbye, so its audio is played out before the pipeline ends.
    await params.llm.push_frame(EndWorkerFrame(reason="the bot ended the call"))


def build_serializer() -> SiphonFrameSerializer:
    """Build the serializer for one call.

    Returns:
        A serializer whose engine VAD edges become ``VADUserStarted/StoppedSpeakingFrame``.

    """
    return SiphonFrameSerializer(
        params=SiphonFrameSerializer.InputParams(speech_frames="vad", wire_sample_rate=SAMPLE_RATE),
    )


def build_transport_params(serializer: SiphonFrameSerializer) -> FastAPIWebsocketParams:
    """Build the transport parameters for one call.

    Args:
        serializer: The call's serializer.

    Returns:
        Parameters for a transport at the wire rate, writing one WebSocket frame per ptime.

    """
    return FastAPIWebsocketParams(
        audio_in_enabled=True,
        audio_out_enabled=True,
        audio_in_sample_rate=SAMPLE_RATE,
        audio_out_sample_rate=SAMPLE_RATE,
        audio_out_10ms_chunks=PTIME_MS // 10,
        serializer=serializer,
    )


def build_context() -> LLMContext:
    """Build the conversation context.

    Returns:
        A context that offers the model ``end_call``. A direct function: its docstring is the
        tool's description, and listing it here registers it.

    """
    return LLMContext(tools=[end_call])


async def run_call(websocket: WebSocket) -> None:
    """Serve one call: build a pipeline bound to this socket and run it until the call ends.

    Args:
        websocket: The accepted WebSocket the engine dialled for this call.

    """
    transport = FastAPIWebsocketTransport(
        websocket=websocket, params=build_transport_params(build_serializer())
    )

    stt = WhisperSTTService(
        device=os.getenv("WHISPER_DEVICE", "auto"),
        settings=WhisperSTTService.Settings(model=os.getenv("WHISPER_MODEL", "distil-medium.en")),
    )
    llm = OLLamaLLMService(
        base_url=os.getenv("OLLAMA_BASE_URL", "http://localhost:11434/v1"),
        settings=OLLamaLLMService.Settings(
            model=os.getenv("OLLAMA_MODEL", "qwen2.5:7b"), system_instruction=SYSTEM_PROMPT
        ),
    )
    tts = KokoroTTSService(
        settings=KokoroTTSService.Settings(voice=os.getenv("KOKORO_VOICE", "af_heart")),
    )

    context = build_context()
    aggregators = LLMContextAggregatorPair(
        context,
        # Named rather than left to pipecat's defaults, whose stop strategy loads a turn model.
        user_params=LLMUserAggregatorParams(
            user_turn_strategies=UserTurnStrategies(
                start=[VADUserTurnStartStrategy()],
                stop=[SpeechTimeoutUserTurnStopStrategy()],
            ),
        ),
    )

    worker = PipelineWorker(
        Pipeline(
            [
                transport.input(),
                stt,
                aggregators.user(),
                llm,
                tts,
                transport.output(),
                aggregators.assistant(),
            ]
        ),
        params=PipelineParams(audio_in_sample_rate=SAMPLE_RATE, audio_out_sample_rate=SAMPLE_RATE),
    )

    @transport.event_handler("on_client_connected")
    async def on_client_connected(_transport: object, _client: object) -> None:
        # The bot speaks first, as a person answering the phone would.
        context.add_message({"role": "user", "content": "Greet the caller in one sentence."})
        await worker.queue_frames([LLMRunFrame()])

    @transport.event_handler("on_client_disconnected")
    async def on_client_disconnected(_transport: object, _client: object) -> None:
        await worker.cancel()

    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)
    await runner.run()


def build_app() -> FastAPI:
    """Build the HTTP surface: one WebSocket route the engine dials, once per call.

    Returns:
        The FastAPI application.

    """
    app = FastAPI()

    @app.websocket("/{path:path}")
    async def media(websocket: WebSocket) -> None:
        await websocket.accept()
        logger.info("call connected")
        await run_call(websocket)
        logger.info("call ended")

    return app


def main() -> None:
    """Parse the listen address and serve until interrupted."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9001)
    arguments = parser.parse_args()
    uvicorn.run(build_app(), host=arguments.host, port=arguments.port)


if __name__ == "__main__":
    main()
