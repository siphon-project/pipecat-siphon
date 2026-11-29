"""Channel and byte-order helpers for 16-bit linear PCM.

CPython 3.13 removed ``audioop``, which the serializer used for exactly these operations. Pipecat
ships the G.711 codecs and the resampler but no channel helpers beyond interleaving, so the four
things the serializer needs are done here on the standard library's :mod:`array`: no new
dependency, and no per-sample Python loop except the stereo mix.

Samples are signed 16-bit in host byte order, which is what pipecat produces and what
``audioop`` assumed.
"""

from __future__ import annotations

from array import array

__all__ = ["duplicate_to_stereo", "left_channel", "mix_to_mono", "right_channel", "swap_byte_order"]


def _samples(pcm: bytes) -> array[int]:
    return array("h", pcm)


def left_channel(pcm: bytes) -> bytes:
    """Return channel 0 of interleaved stereo PCM as mono.

    Args:
        pcm: 16-bit PCM audio in host byte order.

    Returns:
        Channel 0 as mono PCM.

    """
    return _samples(pcm)[0::2].tobytes()


def right_channel(pcm: bytes) -> bytes:
    """Return channel 1 of interleaved stereo PCM as mono.

    Args:
        pcm: 16-bit PCM audio in host byte order.

    Returns:
        Channel 1 as mono PCM.

    """
    return _samples(pcm)[1::2].tobytes()


def mix_to_mono(pcm: bytes) -> bytes:
    """Average the two channels of interleaved stereo PCM, flooring a half step.

    The sum of two 16-bit samples cannot overflow a Python int, and the average of two values in
    range is itself in range, so no clipping is needed.

    Args:
        pcm: 16-bit PCM audio in host byte order.

    Returns:
        Mono PCM with the two channels averaged, flooring a half step.

    """
    samples = _samples(pcm)
    return array(
        "h", [(left + right) >> 1 for left, right in zip(samples[0::2], samples[1::2], strict=True)]
    ).tobytes()


def duplicate_to_stereo(pcm: bytes) -> bytes:
    """Write mono PCM onto both channels of an interleaved stereo stream.

    Args:
        pcm: 16-bit PCM audio in host byte order.

    Returns:
        Interleaved stereo PCM with the mono audio on both channels.

    """
    mono = _samples(pcm)
    stereo = array("h", bytes(len(pcm) * 2))
    stereo[0::2] = mono
    stereo[1::2] = mono
    return stereo.tobytes()


def swap_byte_order(pcm: bytes) -> bytes:
    """Swap the two bytes of every sample, which converts between little and big endian.

    Args:
        pcm: 16-bit PCM audio in host byte order.

    Returns:
        PCM with the bytes of every sample swapped.

    """
    samples = _samples(pcm)
    samples.byteswap()
    return samples.tobytes()
