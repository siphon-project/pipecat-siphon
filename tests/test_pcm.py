"""Known-answer tests for the 16-bit PCM channel helpers.

The expected bytes were produced by CPython's own ``audioop`` (the implementation these helpers
replace, since 3.13 removed it) and are written out here as literals, so nothing below runs the
code under test to decide what the answer is.
"""

from __future__ import annotations

import struct

import pytest

from pipecat_siphon import _pcm

# Interleaved L R pairs: (100, -100), (32767, -32768), (3, 4), (-3, -4).
STEREO = struct.pack("<8h", 100, -100, 32767, -32768, 3, 4, -3, -4)


def samples(pcm: bytes) -> tuple[int, ...]:
    return struct.unpack(f"<{len(pcm) // 2}h", pcm)


def test_mixing_to_mono_averages_the_channels_and_floors_the_half() -> None:
    # (32767 + -32768) / 2 = -0.5 -> -1 and (-3 + -4) / 2 = -3.5 -> -4: floor, not truncation.
    assert samples(_pcm.mix_to_mono(STEREO)) == (0, -1, 3, -4)


def test_the_left_channel_is_taken_unchanged() -> None:
    assert samples(_pcm.left_channel(STEREO)) == (100, 32767, 3, -3)


def test_the_right_channel_is_taken_unchanged() -> None:
    assert samples(_pcm.right_channel(STEREO)) == (-100, -32768, 4, -4)


def test_mono_is_duplicated_onto_both_channels() -> None:
    mono = struct.pack("<2h", 1, -2)
    assert _pcm.duplicate_to_stereo(mono) == bytes.fromhex("01000100fefffeff")


def test_samples_are_byte_swapped_in_both_directions() -> None:
    little = struct.pack("<2h", 1, -2)
    assert _pcm.swap_byte_order(little) == bytes.fromhex("0001fffe")
    assert _pcm.swap_byte_order(bytes.fromhex("0001fffe")) == little


@pytest.mark.parametrize(
    "helper",
    [_pcm.mix_to_mono, _pcm.left_channel, _pcm.right_channel],
)
def test_empty_input_gives_empty_output(helper: object) -> None:
    assert helper(b"") == b""  # type: ignore[operator]
