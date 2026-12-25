"""Choose the inline text before adding searchable mail headers."""

import re
import unicodedata
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from email import policy
from email.errors import MessageError, NonASCIILocalPartDefect, ObsoleteHeaderDefect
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
MAX_MAILBOXES = 1024
_MAX_MAILBOX_BYTES = 1024


def _mail_date(raw: str) -> datetime | None:
    # Validate the zone before the standard parser can normalize an invalid offset.
    stamp = raw.partition("(")[0].strip()
    match = re.fullmatch(
        r"(?:[a-z]{3},?\s*)?[0-9]{1,2}\s+[a-z]{3}\s+[0-9]{2,4}\s+"
        r"[0-9]{1,2}(?:[:.][0-9]{1,2}){1,2}\s+"
        r"([+-](?:[01][0-9]|2[0-3])[0-5][0-9]|UTC?|GMT|Z|[ECMP][SD]T)",
        stamp,
        re.I | re.ASCII,
    )
    if not match:
        return None
    date = parsedate_to_datetime(stamp)
    return date.replace(tzinfo=UTC) if match[1] == "-0000" else date


def _split(raw: str) -> list[str]:
    """Split once, before the email parser starts slicing the remaining input."""
    pieces = []
    start = depth = 0
    quoted = escaped = False
    for i, char in enumerate(raw):
        if escaped:
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == '"' and not depth:
            quoted = not quoted
        elif not quoted:
            if char == "(":
                depth += 1
            elif char == ")" and depth:
                depth -= 1
            elif char == "," and not depth:
                pieces.append(raw[start:i])
                if len(pieces) >= MAX_MAILBOXES:
                    return []
                start = i + 1
    pieces.append(raw[start:])
    return pieces


def _too_long(value: str) -> bool:
    return (
        len(value) > _MAX_MAILBOX_BYTES
        or len(value.encode("utf-8", "surrogateescape")) > _MAX_MAILBOX_BYTES
        or bool(re.search(r"(?:[.,;][ \t]*){64}", value))
    )


def mailbox(raw: str, display: str | None = None) -> Address | None:
    # Graph supplies the name separately. BytesParser preserves original bytes as
    # surrogates, so decode each mailbox independently of its neighbors.
    try:
        raw = raw.strip(" \t")
        if _too_long(raw) or "@" not in raw or (display and _too_long(display)):
            return None
        raw = raw.encode("utf-8", "surrogateescape").decode()
        if raw.splitlines() != [raw]:
            return None
        # Some senders quote an entire encoded display name.
        raw = re.sub(r'^"(=\?[^"]+\?=)"(?=\s*<)', r"\1 ", raw)
        field = policy.default.header_fetch_parse("To", raw)
        if any(
            not isinstance(d, (NonASCIILocalPartDefect, ObsoleteHeaderDefect))
            for d in field.defects
        ):
            return None
        [person] = field.addresses
        if not person.username or not person.domain:
            return None
        if display is not None:
            person = Address(display, person.username, person.domain)
        value = str(person)
        if value.splitlines() != [value] or re.search(r"[\0\ud800-\udfff]", value):
            return None
        return person
    except (MemoryError, OSError, ImportError):
        raise
    except Exception:
        # Encoded words, codecs and address parsing can fail independently.
        return None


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
        if len(values) != 1:
            return None
        raw = values[0]
        if len(raw) > 32 * 1024 or len(raw.encode("utf-8", "surrogateescape")) > 32 * 1024:
            return None
        raw = re.sub(r"\r?\n(?=[ \t])", "", raw)
        if name == "Date":
            return _mail_date(raw)
        return [person for piece in _split(raw) if (person := mailbox(piece))]

    return render(value, read)
