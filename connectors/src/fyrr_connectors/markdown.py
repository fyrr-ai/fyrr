"""The one Markdown heading rule of the connectors that split text at headings."""

from __future__ import annotations

import re
from collections.abc import Iterable, Iterator

_HEADING = re.compile(r"^#{1,6}\s+(.*?)\s*#*\s*$")
# A code fence as CommonMark has it: at most three spaces of indentation, then
# three or more backticks or tildes, then the info string.
_FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")


def lines(text: Iterable[str]) -> Iterator[tuple[str, str | None, bool]]:
    """Each line with the text of the ATX heading it is (None when it is no
    heading) and whether it is inside a fenced block. A fence opens a block
    that only a fence of its character, at least as long and with nothing
    after it, closes, or the end of the text; no line inside one is a
    heading. The info string of a backtick fence holds no backtick."""
    opened: str | None = None
    for line in text:
        fence = _FENCE.match(line)
        if opened is not None:
            if (
                fence is not None
                and fence.group(1)[0] == opened[0]
                and len(fence.group(1)) >= len(opened)
                and not fence.group(2).strip(" \t")
            ):
                opened = None
            yield line, None, opened is not None
        elif fence is not None and not (fence.group(1)[0] == "`" and "`" in fence.group(2)):
            opened = fence.group(1)
            yield line, None, True
        else:
            heading = _HEADING.match(line)
            yield line, heading.group(1) if heading else None, False
