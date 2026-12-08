"""Moved to `pipecat_siphon.pbx.voice_session`. Removed at 0.8 or 1.0.

Every name still reads from here, with a `DeprecationWarning`.
"""

import warnings
from typing import Any

from pipecat_siphon.pbx import voice_session as _moved


def __getattr__(name: str) -> Any:
    """Serve a name from the module's new place, with a `DeprecationWarning`."""
    value = getattr(_moved, name)
    warnings.warn(
        "pipecat_siphon.voice_session moved to pipecat_siphon.pbx.voice_session; "
        "the old module goes at 0.8 or 1.0",
        DeprecationWarning,
        stacklevel=2,
    )
    return value
