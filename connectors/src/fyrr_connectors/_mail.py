"""Choose the inline text before adding searchable mail headers."""

import unicodedata
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from email import policy
from email.errors import MessageError
from email.headerregistry import Address
from email.message import Message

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


Header = Iterable[Address] | datetime | None


def render(body: str, read: Callable[[str], Header]) -> str:
    if not _visible(body):
        return ""
    if body == "\0":
        return body
    lines = []
    for name in ("From", "To", "Cc", "Date"):
        try:
            field = read(name)
            if isinstance(field, datetime):
                if field.tzinfo is None:
                    continue
                value = field.astimezone(UTC).isoformat().replace("+00:00", "Z")
            elif field:
                # The same recipients can arrive in a different order for each reader.
                people = sorted(field, key=lambda a: (a.addr_spec, a.display_name))
                if any(not a.username or not a.domain for a in people):
                    continue
                value = ", ".join(map(str, people[:50]))
            else:
                continue
            if value and "\0" not in value and value.splitlines() == [value]:
                value.encode("utf-8")
                lines.append(f"{name}: {value}")
        except (MemoryError, OSError, ImportError):
            raise
        except Exception:
            # A damaged address, encoded word or date affects only this line.
            continue
    return "\n".join([*lines, "", body]) if lines else body


def content(body: Body, message: Message) -> str:
    value = body if isinstance(body, str) else body()
    if isinstance(value, Exception):
        raise value

    def read(name: str) -> Header:
        values = [v for k, v in message.raw_items() if k.lower() == name.lower()]
        if len(values) != 1:
            return None
        # BytesParser preserves raw UTF-8 bytes as surrogates.
        raw = values[0].encode("utf-8", "surrogateescape").decode()
        header = policy.default.header_fetch_parse(name, raw)
        if header.defects:
            return None
        return header.datetime if name == "Date" else header.addresses

    return render(value, read)
