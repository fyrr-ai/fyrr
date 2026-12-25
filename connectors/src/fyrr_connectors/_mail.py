"""Choose the inline text before adding searchable mail headers."""

import re
import unicodedata
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from email import policy
from email.errors import MessageError
from email.headerregistry import Address
from email.message import Message
from email.utils import parsedate_to_datetime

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


def mail_date(raw: str) -> datetime:
    # The standard parser normalizes +0060 and returns a naive time for -0000.
    zone = re.search(r"(?<=:[0-9]{2})\s*([+-][0-9]+)(?=\s|$)", raw)
    if zone and not re.fullmatch(r"[+-](?:[01][0-9]|2[0-3])[0-5][0-9]", zone[1]):
        raise ValueError
    date = parsedate_to_datetime(raw)
    return date.replace(tzinfo=UTC) if zone and zone[1] == "-0000" else date


def too_complex(raw: str) -> bool:
    # The email parser repeatedly slices the remaining input for each token.
    return (
        len(raw) > 32 * 1024
        or len(raw.encode("utf-8", "surrogateescape")) > 32 * 1024
        or bool(re.search(r"(?:[.,;][ \t]*){64}", raw))
    )


def _usable(person: Address) -> bool:
    if not person.username or not person.domain:
        return False
    value = str(person)
    return value.splitlines() == [value] and not re.search(r"[\0\ud800-\udfff]", value)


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
                people = sorted(filter(_usable, field), key=lambda a: (a.addr_spec, a.display_name))
                value = ", ".join(map(str, people[:50]))
            else:
                continue
            if value:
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
        if len(values) != 1 or too_complex(values[0]):
            return None
        # BytesParser preserves raw UTF-8 bytes as surrogates.
        raw = values[0].encode("utf-8", "surrogateescape").decode()
        raw = re.sub(r"\r?\n(?=[ \t])", "", raw)
        if "\r" in raw or "\n" in raw:
            return None
        if name == "Date":
            return mail_date(raw)
        # Parser defects also flag dotted display names and UTF-8 local parts.
        return policy.default.header_fetch_parse(name, raw).addresses

    return render(value, read)
