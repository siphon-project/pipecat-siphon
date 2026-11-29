# The demo caller: SIPp places the call, caller.py speaks the scripted lines and records both sides.
FROM python:3.13-slim
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv
RUN DEBIAN_FRONTEND=noninteractive apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends sip-tester \
    && rm -rf /var/lib/apt/lists/*
# G.711 and resampling come from audioop, which left the standard library in 3.13.
RUN uv pip install --system --no-cache "audioop-lts~=0.2.1"
WORKDIR /demo
COPY caller.py demo_uac.xml run.sh ./
RUN chmod +x run.sh
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["/demo/run.sh"]
