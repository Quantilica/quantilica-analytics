"""Base of the typed conversion: trim set, example limit and the error."""

from __future__ import annotations

TRIM_CHARS = " \t\r\n "
EXAMPLES = 5


class TiposError(RuntimeError):
    """A source cannot be conformed to its contract (``LakeError`` in the writers)."""
