"""The one Markdown heading rule of the connectors that split text at headings."""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator

_HEADING = re.compile(r"^#{1,6}\s+(.*?)\s*#*\s*$")
_FENCE = re.compile(r"^\s*(```|~~~)")


def lines(text: Iterable[str]) -> Iterator[tuple[str, str | None, bool]]:
    """Each line with the text of the ATX heading it is (None when it is no
    heading) and whether it is inside a fenced block. A fence line opens or
    closes the block; no line inside one is a heading."""
    fenced = False
    for line in text:
        if _FENCE.match(line):
            fenced = not fenced
        heading = None if fenced else _HEADING.match(line)
        yield line, heading.group(1) if heading else None, fenced
