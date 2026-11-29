"""Demo caller: an RTP endpoint that speaks scripted lines in reaction to the bot, and records both.

SIPp places the call; this process owns the media. It sends PCMA every 20 ms (silence between its
lines, because the engine only ends a caller turn while RTP keeps arriving) and decides when to
speak from what it hears:

- ``after_quiet``: once the bot has answered and then been quiet for ``QUIET_SECONDS``.
- ``barge_in``: ``BARGE_AFTER_SECONDS`` into the bot's reply, talking over it.

It writes a stereo WAV (caller left, bot right) and a JSON event log for the captions.
"""

from __future__ import annotations

import argparse
import audioop
import json
import signal
import socket
import struct
import time
import wave
from dataclasses import dataclass
from pathlib import Path

RATE = 8000
FRAME_SAMPLES = 160
FRAME_BYTES = FRAME_SAMPLES * 2
PTIME = 0.020
PCMA = 8
LOUD_RMS = 400
QUIET_SECONDS = 0.8
BARGE_AFTER_SECONDS = 1.6
SEGMENT_GAP_SECONDS = 0.35


@dataclass
class Line:
    """One scripted caller line: when to say it, its text, and its 20 ms PCM frames at 8 kHz."""

    mode: str
    text: str
    frames: list[bytes]


def load_lines(script_path: Path) -> list[Line]:
    """Read the script and its WAVs, resampled to 8 kHz and cut into whole 20 ms frames."""
    lines = []
    for entry in json.loads(script_path.read_text()):
        with wave.open(str(script_path.parent / entry["wav"]), "rb") as handle:
            pcm = handle.readframes(handle.getnframes())
            pcm, _ = audioop.ratecv(pcm, 2, 1, handle.getframerate(), RATE, None)
        pcm += bytes(-len(pcm) % FRAME_BYTES)
        frames = [pcm[index : index + FRAME_BYTES] for index in range(0, len(pcm), FRAME_BYTES)]
        lines.append(Line(entry["mode"], entry["text"], frames))
    return lines


def main() -> int:
    """Run one call's media until the bot has hung up or gone quiet after the last line."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=6000)
    parser.add_argument("--script", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--max-seconds", type=float, default=150.0)
    arguments = parser.parse_args()

    lines = load_lines(arguments.script)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("0.0.0.0", arguments.port))
    sock.setblocking(False)

    peer: tuple[str, int] | None = None
    sequence, timestamp, ssrc = 1, 0, 0x5EED0001
    sent = bytearray()
    received = bytearray()
    events: list[dict[str, object]] = []
    start = time.monotonic()
    tick = 0

    line_index = 0
    playing: list[bytes] = []
    line_active = False
    heard_reply = False  # the bot has spoken since the caller's last line ended
    last_loud = -1.0
    segment_start = -1.0
    segment_open = False
    done_at: float | None = None

    def now() -> float:
        return time.monotonic() - start

    def event(name: str, **fields: object) -> None:
        events.append({"t": round(now(), 3), "event": name, **fields})
        print(json.dumps(events[-1]), flush=True)

    stopping = []
    signal.signal(signal.SIGINT, lambda *_: stopping.append(True))
    signal.signal(signal.SIGTERM, lambda *_: stopping.append(True))
    while not stopping and now() < arguments.max_seconds:
        # Inbound: everything that arrived since the last tick.
        while True:
            try:
                data, address = sock.recvfrom(2048)
            except BlockingIOError:
                break
            if len(data) <= 12 or data[1] & 0x7F != PCMA:
                continue
            if peer is None:
                peer = address
                event("media_up")
            payload_offset = 12 + 4 * (data[0] & 0x0F)  # fixed header plus CSRC list
            pcm = audioop.alaw2lin(data[payload_offset:], 2)
            position = max(len(received), tick * FRAME_BYTES)
            received.extend(bytes(position - len(received)))
            received.extend(pcm)
            if audioop.rms(pcm, 2) > LOUD_RMS:
                if not segment_open:
                    segment_open, segment_start = True, now()
                    event("bot_speech_start")
                last_loud = now()
                heard_reply = True
        if segment_open and now() - last_loud > SEGMENT_GAP_SECONDS:
            segment_open = False
            event("bot_speech_end")

        # Decide whether the next line starts now.
        if not playing and line_index < len(lines):
            line = lines[line_index]
            ready = False
            if line.mode == "after_quiet":
                ready = heard_reply and now() - last_loud >= QUIET_SECONDS
            elif line.mode == "barge_in":
                ready = segment_open and now() - segment_start >= BARGE_AFTER_SECONDS
            if ready:
                playing = list(line.frames)
                line_active = True
                event("caller_line_start", index=line_index, text=line.text, mode=line.mode)
        if not line_active and line_index >= len(lines) and done_at is None:
            done_at = now()

        # Outbound: one frame per tick, the line or silence.
        frame = playing.pop(0) if playing else bytes(FRAME_BYTES)
        if line_active and not playing:
            line_active = False
            event("caller_line_end", index=line_index)
            line_index += 1
            heard_reply = False
        if peer is not None:
            rtp_header = struct.pack("!BBHII", 0x80, PCMA, sequence & 0xFFFF, timestamp, ssrc)
            sock.sendto(rtp_header + audioop.lin2alaw(frame, 2), peer)
            sequence += 1
            timestamp += FRAME_SAMPLES
        sent.extend(frame)

        # The call is over once the bot has been silent a while after the last line, or hung up.
        if done_at is not None and now() - max(last_loud, done_at) > 6.0:
            event("finished")
            break

        tick += 1
        time.sleep(max(0.0, start + tick * PTIME - time.monotonic()))

    length = max(len(sent), len(received))
    sent.extend(bytes(length - len(sent)))
    received.extend(bytes(length - len(received)))
    arguments.out.parent.mkdir(parents=True, exist_ok=True)
    with wave.open(str(arguments.out), "wb") as handle:
        handle.setnchannels(2)
        handle.setsampwidth(2)
        handle.setframerate(RATE)
        left = audioop.tostereo(bytes(sent), 2, 1, 0)
        right = audioop.tostereo(bytes(received), 2, 0, 1)
        handle.writeframes(audioop.add(left, right, 2))
    arguments.out.with_suffix(".json").write_text(json.dumps(events, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
