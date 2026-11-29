# The foundational example with local speech: Whisper on the GPU, Kokoro on the CPU.
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv
# cuBLAS 12 and cuDNN 9 are what ctranslate2 4.x (faster-whisper's engine) is built against.
RUN uv pip install --system --no-cache "pipecat-ai[kokoro,ollama,whisper,websocket]==1.17.0" \
        "uvicorn>=0.32,<1" "nvidia-cublas-cu12==12.4.5.8" "nvidia-cudnn-cu12==9.1.0.70"
ENV LD_LIBRARY_PATH=/usr/local/lib/python3.12/site-packages/nvidia/cublas/lib:/usr/local/lib/python3.12/site-packages/nvidia/cudnn/lib
WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN uv pip install --system --no-cache --no-deps .
COPY examples/voice_bot.py ./voice_bot.py
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "voice_bot.py", "--host", "0.0.0.0", "--port", "9001"]
