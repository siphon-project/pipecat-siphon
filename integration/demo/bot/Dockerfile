# The foundational example with local speech: Whisper and Kokoro both on the GPU.
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv
# cuBLAS 12 and cuDNN 9 are what ctranslate2 4.x (faster-whisper's engine) is built against.
RUN uv pip install --system --no-cache "pipecat-ai[kokoro,ollama,whisper,websocket]==1.17.0" \
        "uvicorn>=0.32,<1" "nvidia-cublas-cu12==12.4.5.8" "nvidia-cudnn-cu12==9.1.0.70"
# Kokoro runs on onnxruntime, which pipecat's extra installs as the CPU build. Both builds install
# the same module, so the CPU one goes first. 1.26.0 is the last GPU build on CUDA 12, the CUDA
# major ctranslate2 needs, so both share one cuBLAS and one cuDNN.
RUN uv pip uninstall --system onnxruntime \
    && uv pip install --system --no-cache "onnxruntime-gpu[cuda]==1.26.0" \
        "nvidia-cublas-cu12==12.4.5.8" "nvidia-cudnn-cu12==9.1.0.70"
ENV LD_LIBRARY_PATH=/usr/local/lib/python3.12/site-packages/nvidia/cublas/lib:/usr/local/lib/python3.12/site-packages/nvidia/cudnn/lib:/usr/local/lib/python3.12/site-packages/nvidia/cuda_runtime/lib:/usr/local/lib/python3.12/site-packages/nvidia/cuda_nvrtc/lib:/usr/local/lib/python3.12/site-packages/nvidia/cufft/lib:/usr/local/lib/python3.12/site-packages/nvidia/curand/lib:/usr/local/lib/python3.12/site-packages/nvidia/nvjitlink/lib
# kokoro-onnx otherwise asks for every provider the build has, TensorRT first, which is not installed.
ENV ONNX_PROVIDER=CUDAExecutionProvider
WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN uv pip install --system --no-cache --no-deps .
COPY examples/voice_bot.py ./voice_bot.py
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "voice_bot.py", "--host", "0.0.0.0", "--port", "9001"]
