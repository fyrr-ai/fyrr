"""Choose inline message text without decoding unused HTML alternatives."""

import unicodedata
from collections.abc import Callable, Iterable
from email.errors import MessageError

from ._html import text

# Plain text is ready to use. HTML may never be needed, even in a nested alternative.
Body = str | Callable[[], str | Exception]


def _visible(value: str) -> str:
    blank = all(c.isspace() or unicodedata.category(c) == "Cf" for c in value)
    return "" if blank else value


def _html(decode: Callable[[], str]) -> str | Exception:
    # A mixed part may need to inspect HTML before an outer alternative
    # chooses plain text. Report a decoding failure only if that HTML wins.
    try:
        return _visible(text(decode()))
    except (MessageError, ValueError, LookupError, OverflowError) as error:
        return error


def inline(kind: str, decode: Callable[[], str]) -> Body:
    if kind == "text/html":
        return lambda: _html(decode)
    return _visible(decode())


def multipart(kind: str, parts: Iterable[Body]) -> Body:
    fallback = []
    for part in parts:
        if isinstance(part, str):
            if part:
                return part
        elif kind == "multipart/alternative":
            fallback.append(part)
        elif rendered := part():
            # A mixed message keeps the first visible part and its type.
            return lambda: rendered

    def html() -> str | Exception:
        for render in reversed(fallback):
            if value := render():
                return value
        return ""

    return html if fallback else ""


def content(body: Body) -> str:
    value = body if isinstance(body, str) else body()
    if isinstance(value, Exception):
        raise value
    return value
