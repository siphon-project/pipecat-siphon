"""The voice session names moved to `pipecat_siphon.pbx`; their old places still serve them.

A bot written against 0.7 keeps working until 0.8 or 1.0, and is told what to change.
"""

import importlib
import warnings

import pytest

import pipecat_siphon
from pipecat_siphon import pbx
from pipecat_siphon.pbx import voice_session

MOVED = sorted(pipecat_siphon._MOVED_TO_PBX)
"""What 0.7 exported from the top level; anything added to `pbx` since is only there."""


@pytest.mark.parametrize("name", MOVED)
def test_the_top_level_name_still_works_and_warns(name: str) -> None:
    with pytest.warns(DeprecationWarning, match=rf"pipecat_siphon\.pbx\.{name}\b"):
        moved = getattr(pipecat_siphon, name)
    assert moved is getattr(pbx, name)


def test_a_from_import_of_an_old_name_still_works_and_warns() -> None:
    with pytest.warns(DeprecationWarning, match="moved to pipecat_siphon.pbx"):
        from pipecat_siphon import VoiceSessionClient
    assert VoiceSessionClient is pbx.VoiceSessionClient


def test_the_old_module_still_works_and_warns() -> None:
    old = importlib.import_module("pipecat_siphon.voice_session")
    with pytest.warns(DeprecationWarning, match=r"pipecat_siphon\.pbx\.voice_session"):
        from pipecat_siphon.voice_session import QUERY_PARAMETER, VoiceSession
    assert QUERY_PARAMETER == voice_session.QUERY_PARAMETER
    assert VoiceSession is voice_session.VoiceSession
    with pytest.raises(AttributeError):
        _ = old.no_such_name


def test_the_rest_of_the_package_does_not_warn() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        assert pipecat_siphon.SiphonFrameSerializer is not None
        importlib.reload(pbx)
    with pytest.raises(AttributeError):
        _ = pipecat_siphon.no_such_name


def test_every_moved_name_is_served_by_pbx() -> None:
    assert set(MOVED) <= set(pbx.__all__)


@pytest.mark.parametrize(
    "name", ["ReadyResult", "RecordingStopResult", "RecordingStopOutcome", "encode_ready"]
)
def test_names_added_since_the_move_are_only_in_pbx(name: str) -> None:
    assert name in pbx.__all__
    with pytest.raises(AttributeError):
        getattr(pipecat_siphon, name)


def test_no_old_name_is_in_the_top_level_all() -> None:
    """A star import must not warn, and must not hand out the old names either."""
    assert not set(MOVED) & set(pipecat_siphon.__all__)
