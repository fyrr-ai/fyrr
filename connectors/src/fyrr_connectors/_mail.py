"""Choose the inline text before adding searchable mail headers."""

import re
import unicodedata
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from email import policy
from email.errors import MessageError, NonASCIILocalPartDefect, ObsoleteHeaderDefect
from email.header import decode_header, make_header
from email.headerregistry import Address
from email.message import Message
from email.utils import parsedate_to_datetime, unquote

from ._html import text
from .validate import MAX_CURSOR_BYTES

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
    # The standard parser can turn year 0000 into 2000 and normalize invalid offsets.
    stamp = raw.partition("(")[0].strip()
    match = re.fullmatch(
        r"(?:[a-z]{3},?\s*)?[0-9]{1,2}\s+[a-z]{3}\s+(?:19|[2-9][0-9])?[0-9]{2}\s+"
        r"[0-9]{1,2}(?:[:.][0-9]{1,2}){1,2}\s+"
        r"([+-](?:[01][0-9]|2[0-3])[0-5][0-9]|UTC?|GMT|Z|[ECMP][SD]T)",
        stamp,
        re.I | re.ASCII,
    )
    if not match:
        return None
    date = parsedate_to_datetime(stamp)
    return date.replace(tzinfo=UTC) if match[1] == "-0000" else date


# An encoded word or escaped character can contain a delimiter.
_TOKENS = re.compile(r'=\?[^?\s]+\?[bBqQ]\?[^?\s]*\?=|\\.|["(),:;@<]')


def _delimiters(raw: str) -> Iterable[re.Match[str]]:
    """Ignore delimiters inside quoted strings, comments and encoded words."""
    depth = 0
    quoted = False
    for token in _TOKENS.finditer(raw):
        char = token[0]
        if char == '"' and not depth:
            quoted = not quoted
        elif quoted:
            continue
        elif char == "(":
            depth += 1
        elif char == ")" and depth:
            depth -= 1
        elif not depth and len(char) == 1:
            yield token


def _split(raw: str) -> list[str]:
    """Split once, before the email parser starts slicing the remaining input."""
    if "@" not in raw:
        return []
    pieces = []
    start = 0
    group = address = False
    end = None
    for token in _delimiters(raw):
        char = token[0]
        if char in ("@", "<"):
            address = True
        elif char == ":" and not group and not address:
            # Only the members of a group are mailboxes.
            group = True
            start = token.end()
        elif char == ";" and group:
            group = False
            end = token.start()
        elif char == ",":
            pieces.append(raw[start : end if end is not None else token.start()])
            if len(pieces) >= MAX_MAILBOXES:
                return []
            start, end, address = token.end(), None, False
    pieces.append(raw[start:end])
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
        if "\0" in raw or raw.splitlines() != [raw]:
            return None
        if display is None and raw.endswith(">") and "<" in raw:
            # Decode adjacent encoded words together. A bad display name need not
            # discard a valid address, which still passes the strict parser below.
            # Require exactly one opening bracket outside quotes and comments.
            [opening] = [t.start() for t in _delimiters(raw) if t[0] == "<"]
            name, raw = raw[:opening], raw[opening:]
            try:
                display = str(make_header(decode_header(unquote(name.strip()))))
            except (LookupError, ValueError, MessageError):
                display = ""
            if display == raw[1:-1]:
                display = ""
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


def headers(read: Callable[[str], Header]) -> list[str]:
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
    return lines


def render(body: str, read: Callable[[str], Header]) -> str:
    if not _visible(body):
        return ""
    if body == "\0":
        return body
    lines = headers(read)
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


def full_cursor(stamp: str, pending: dict[str, str]) -> str:
    # IDs are ASCII and contain neither delimiter. On overflow, replay just
    # the remaining range rather than losing a mailbox or truncating an ID.
    prefix = stamp + ":pending:"
    entries = [f"{uid}:{pending[uid]}" for uid in sorted(pending)]
    size = len(prefix) + sum(map(len, entries)) + len(entries) - 1
    boundary = ""
    while size + len(boundary) > MAX_CURSOR_BYTES:
        entry = entries.pop()
        size -= len(entry) + 1
        boundary = ",*" + entry.partition(":")[0]
    return prefix + ",".join(entries) + boundary


def unfinished(
    cursor: str, stamp: str, accounts: dict[str, str], pattern: str = r"[a-zA-Z0-9_-]{0,512}"
) -> dict[str, str]:
    prefix = stamp + ":pending:"
    pending: dict[str, str] = {}
    if cursor.startswith(prefix):
        for entry in cursor[len(prefix) :].split(","):
            if entry.startswith("*"):
                pending.update((uid, "") for uid in accounts if uid >= entry[1:])
                break
            uid, sep, after = entry.partition(":")
            if uid in accounts and sep and re.fullmatch(pattern, after):
                pending[uid] = after
    return pending
