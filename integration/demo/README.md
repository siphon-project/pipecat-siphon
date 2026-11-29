# Demo call

One real SIP call into [`examples/voice_bot.py`](../../examples/voice_bot.py), everything local:

```
SIPp + caller.py  ->  SIPhon SIP engine  ->  SIPhon RTP engine  ->  voice_bot.py  ->  Ollama
   (the caller)        (siphon-sip)           (siphon-rtp)          Whisper, Kokoro
```

The caller says three scripted lines, talks over the bot once, and says goodbye. The bot answers,
stops when it is interrupted, and hangs up: its `end_call` tool ends the pipeline, and
`proxy/route.py` turns the engine's `server_stopped` into a BYE. The caller's lines were rendered
with Kokoro (voice `am_michael`); the bot speaks with `af_heart`.

## Run it

Needs Docker with the NVIDIA Container Toolkit and a GPU with about 8 GB free (Ollama's
`qwen2.5:7b` takes about 5 GB, Whisper `distil-medium.en` the rest).

```bash
cd integration/demo
docker compose up -d --build
docker compose exec ollama ollama pull qwen2.5:7b
docker compose run --rm caller
```

The first call is slow: Whisper and Kokoro download their models then. After that a call takes
about 40 seconds and leaves in `out/`:

- `call.wav`: the call as the caller heard it, caller on the left channel and the bot on the right.
- `call.json`: when each line started and when the bot spoke, from the caller's side.
- `sipp-messages.log`: the SIP dialog, including the BYE the bot's hang-up produced.

`docker compose down` stops everything; the `models` and `ollama` volumes keep the downloads.

Kokoro runs on the CPU here. On a box with only a few cores, a long first sentence can take more
than pipecat's 3 s `stop_frame_timeout_s` to produce audio, and the bot then logs `TTS context ...
completed with no audio` and recreates the context when the audio arrives. Nothing is lost; the
caller hears the whole reply.

## Without the Container Toolkit

Replace the `deploy` reservation on `ollama` and `bot` with the host's driver libraries and device
nodes: mount `libcuda.so.1`, `libnvidia-ml.so.1`, `libnvidia-ptxjitcompiler.so.1` (and the
versioned files they point to) read-only from `/usr/lib/x86_64-linux-gnu`, and pass `/dev/nvidia0`,
`/dev/nvidiactl`, `/dev/nvidia-uvm` and `/dev/nvidia-uvm-tools` as `devices`. The images bring their
own CUDA user-space libraries.

## Files

| | |
|---|---|
| `docker-compose.yaml` | The stack. Engine and proxy are the published release images. |
| `proxy/` | siphon-sip config and the routing script: answer into the bot, BYE on `server_stopped`. |
| `bot/Dockerfile` | The example with Whisper on CUDA and Kokoro. |
| `caller/` | SIPp scenario and `caller.py`, which speaks a line once the bot has gone quiet (or 1.6 s into a reply, to interrupt it) and records both directions. |
| `caller/lines/` | The caller's lines and `script.json`, which says when each is spoken. |
