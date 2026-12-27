"""Read one IMAP mailbox over verified TLS without changing message flags."""

import codecs
import hashlib
import imaplib
import json
import re
import ssl
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from email import policy
from email.message import EmailMessage, MIMEPart
from email.parser import BytesParser
from itertools import islice, pairwise
from urllib.parse import quote

from .. import _mail
from .._delegated import DelegatedSnapshot
from .._files import FORMATS, file_text, require_documents
from .._snapshot import MAX_ENTRIES, Document
from ..arrow import Location, Section, Upsert
from ..local_files import _fit
from .config import Scope, Settings

MAX_BYTES = 16 << 20


class _StructureLimit(Exception):
    pass


def _parse(raw: bytes, attachments: bool) -> EmailMessage:
    # All parts share these limits. The root counts as the first part.
    parts = 1
    remaining_bytes = 256 * 1024
    remaining_marks = 4096
    remaining_cost = 1 << 26

    class Message(EmailMessage):
        depth = 1

        def attach(self, payload) -> None:
            nonlocal parts
            parts += 1
            payload.depth = self.depth + 1
            if parts > 4096 or payload.depth > 16:
                raise _StructureLimit
            super().attach(payload)

        def set_raw(self, name: str, value: str) -> None:
            nonlocal remaining_bytes, remaining_marks, remaining_cost
            # Each character represents one byte, including continuation lines.
            field = name.lower()
            if field in (
                "content-type",
                "content-disposition",
                "content-transfer-encoding",
                "mime-version",
            ):
                # Account for the parser's work on each value separately.
                cost = len(value) ** 2
                if len(value) > min(4096, remaining_bytes) or cost > remaining_cost:
                    raise _StructureLimit
                marks = value.count(";") + value.count("(")
                if marks > min(256, remaining_marks):
                    raise _StructureLimit
                remaining_bytes -= len(value)
                remaining_marks -= marks
                remaining_cost -= cost
            if field == "subject" and len(value) > 32 * 1024:
                raise _StructureLimit
            super().set_raw(name, value)

    # Record defects on individual parts so a broken attachment cannot
    # discard a readable sibling. Keep the root and body decoding strict.
    parser_policy = policy.default if attachments else policy.strict
    message = BytesParser(Message, policy=parser_policy).parsebytes(raw)
    if attachments and message.defects:
        raise message.defects[0]
    return message


class _Session(imaplib.IMAP4_SSL):
    expect_body = False

    def checked(self, result):
        # imaplib drops untagged warnings when it starts the next command.
        if {"NO", "BAD"} & self.untagged_responses.keys():
            raise ValueError("imap_read_failed")
        return result

    def read(self, size: int) -> bytes:
        # imaplib calls read for literals before returning the FETCH result.
        if not self.expect_body or size > MAX_BYTES + 1:
            # There is no command boundary to log out at with an unread literal.
            self.state = "LOGOUT"
            self.shutdown()
            raise ValueError("imap_literal_limit")
        self.expect_body = False
        return super().read(size)


def _number(value: bytes) -> bool:
    return bool(re.fullmatch(rb"[1-9][0-9]{0,9}", value)) and int(value) <= 0xFFFFFFFF


def _uids(client, *criteria) -> list[bytes]:
    match client.checked(client.uid("SEARCH", None, *criteria)):
        case "OK", [bytes(result)]:
            ids = result.split(b" ") if result else []
            if len(set(ids)) == len(ids) and all(map(_number, ids)):
                return sorted(ids, key=int)
    raise ValueError("imap_search_invalid")


def _fetch(client, uid: bytes) -> tuple[bytes, datetime | None] | None:
    client.expect_body = True
    # One byte over the limit tells a message that is too large.
    parts = f"(UID FLAGS INTERNALDATE BODY.PEEK[]<0.{MAX_BYTES + 1}>)"
    status, answer = client.checked(client.uid("FETCH", uid, parts))
    # Among the answers can be new flags of any message, without a literal.
    bodies = [pair for pair in pairwise(answer) if isinstance(pair[0], tuple)]
    if not any(body for (_, body), _ in bodies):
        # The answers for a message that is gone. NOOP lets the server say so.
        # A message that is still there can be empty.
        client.checked(client.noop())
        if not _uids(client, "UID", uid):
            return None
    match status, bodies:
        case "OK", [((bytes(header), bytes(raw)), bytes(tail))]:
            pass
        case _:
            raise ValueError("imap_fetch_invalid")
    # Servers can put the attributes before or after the body literal.
    marker = b"BODY[]<0> {" + str(len(raw)).encode() + b"}"
    if not header.upper().endswith((b" " + marker, b"(" + marker)):
        raise ValueError("imap_fetch_invalid")
    fields = header[: -len(marker)].rstrip() + tail
    stamp = re.search(rb'(?<=[( ])INTERNALDATE "((?:[^"\\\r\n]|\\.)*)"(?=[ )])', fields, re.I)
    if not stamp:
        raise ValueError("imap_fetch_invalid")
    fields = fields[: stamp.start()].rstrip() + fields[stamp.end() :]
    identity = b"UID " + uid
    flags = rb"FLAGS \(([^()]*)\)"
    attrs = identity + b" " + flags + b"|" + flags + b" " + identity
    found = re.fullmatch(rb"[1-9][0-9]* \( *(?:" + attrs + rb")\)", fields, re.I)
    if not found:
        raise ValueError("imap_fetch_invalid")
    values = found[1] if found[1] is not None else found[2]
    if {b"\\draft", b"\\deleted"}.intersection(values.lower().split()):
        return None
    # Only a verified UID and flags let us quarantine an invalid receipt time.
    date = rb" ?[0-9]{1,2}-[a-z]{3}-[0-9]{4} [0-9]{2}:[0-9]{2}:[0-9]{2} [+-][0-9]{4}"
    if not re.fullmatch(date, stamp[1], re.I):
        return raw, None
    try:
        received = datetime.strptime(stamp[1].decode("ascii"), "%d-%b-%Y %H:%M:%S %z")
        return raw, received.astimezone(UTC)
    except (ValueError, OverflowError):
        return raw, None


def _body(part: MIMEPart) -> _mail.Body:
    if (
        len(part.get_all("Content-Type", [])) > 1
        or part.get_filename() is not None
        or len(part.get_all("Content-Disposition", [])) > 1
        or part.get_content_disposition() not in (None, "inline")
    ):
        return ""
    if part.policy is policy.default and part.defects:
        raise part.defects[0]
    kind = part.get_content_type()
    if kind.startswith("multipart/"):
        return _mail.multipart(kind, (_body(child) for child in part.iter_parts()))
    if kind in ("text/plain", "text/html"):
        part.policy = policy.strict
        return _mail.inline(kind, lambda: part.get_content(errors="strict"))
    return ""


def _render(raw: bytes, attachments: bool) -> tuple[str, str, EmailMessage | None]:
    # The FETCH was verified: a message too large or not readable is quarantined.
    if len(raw) > MAX_BYTES:
        return "(No subject)", "\0", None
    try:
        message = _parse(raw, attachments)
        title = str(message.get("Subject", "")).strip() or "(No subject)"
        content = _mail.content(_body(message), message)
        # Some codecs can produce lone surrogates even with strict decoding.
        title.encode("utf-8")
        content.encode("utf-8")
        return title, content, message if attachments else None
    except (MemoryError, OSError, ImportError):
        raise
    except Exception:
        # MIME parsers and message-selected codecs have no common error type.
        return "(No subject)", "\0", None


def _named(part: MIMEPart, path: str = "") -> Iterator[tuple[str, str, MIMEPart]]:
    try:
        kind = part.get_content_type()
        name = part.get_filename()
        if (
            part.defects
            or kind.startswith("message/")
            or kind
            in (
                "multipart/encrypted",
                "application/pkcs7-mime",
                "application/x-pkcs7-mime",
                "application/pgp-encrypted",
            )
            or part.get_content_disposition() not in (None, "inline", "attachment")
            or any(
                len(part.get_all(key, [])) > 1
                for key in ("Content-Type", "Content-Disposition", "Content-Transfer-Encoding")
            )
        ):
            return
    except (MemoryError, OSError, ImportError):
        raise
    except Exception:
        return
    if name and not part.is_multipart():
        yield path or "1", name, part
    elif kind.startswith("multipart/") and not name and not part.is_attachment():
        for number, child in enumerate(part.iter_parts(), 1):
            yield from _named(child, f"{path}.{number}" if path else str(number))


def _sections(path: str, name: str, text: str) -> Iterator[Section]:
    # The reader returns record text, not the connector's location. Keep
    # the part number and filename in every 16 KiB record, even on a long file.
    header = f"Attachment {path} · {_fit(name)}\n"
    room = 16_384 - len(header.encode())
    remaining = memoryview(text.encode())
    index = 0
    while remaining:
        body, used = codecs.utf_8_decode(remaining[:room])
        if used < len(remaining) and (word := re.search(r"\s(\S+)\Z", body)):
            used -= len(word[1].encode())
            body = body[: word.start(1)]
        location = Location(kind="attachment", label=path, index=index)
        yield Section(text=header + body, location=location)
        remaining = remaining[used:]
        index += 1


def _attachments(
    message: EmailMessage, limit: int, remaining: int
) -> Iterator[tuple[Section, bytes]]:
    # All transfer encodings below are non-expanding. The one bounded
    # literal caps decoding even for a part that crosses the input budget.
    for path, name, part in islice(_named(message), 8):
        if remaining <= 0 or limit <= 0:
            return
        if not name.lower().endswith((".txt", ".md", *FORMATS)):
            continue
        try:
            header = str(part.get("Content-Transfer-Encoding", "7bit"))
            encoding = header.strip().lower()
            if encoding not in ("7bit", "8bit", "binary", "quoted-printable", "base64"):
                continue
            # Python 3.11 compares the untrimmed header when decoding the payload.
            if header != encoding:
                part.replace_header("Content-Transfer-Encoding", encoding)
            data = part.get_payload(decode=True)
            if not isinstance(data, bytes):
                continue
            limit -= len(data)
            if limit < 0:
                return
            if part.defects:
                continue
            text = None if name.lower().endswith(FORMATS) else data.decode("utf-8-sig")
        except (MemoryError, OSError, ImportError):
            raise
        except Exception:
            continue
        if text is None:
            try:
                text = file_text(name, data, remaining)
            except (ValueError, OSError) as error:
                raise RuntimeError("document_worker_failed") from error
        if not text.strip() or "\0" in text or len(text.encode()) > remaining:
            continue
        sections = list(_sections(path, name, text))
        size = sum(len(section.text.encode()) for section in sections)
        if size > remaining:
            continue
        remaining -= size
        stamp = hashlib.sha256(json.dumps([path, name]).encode())
        stamp.update(data)
        for section in sections:
            yield section, stamp.digest()


@dataclass(frozen=True)
class _Message(Document):
    attachments: tuple[tuple[Section, bytes], ...]

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        row = super().upsert(readers, limit)
        if not self.attachments:
            return row
        digest = hashlib.sha256(row.source_revision.encode())
        sections = list(row.sections)
        for section, stamp in self.attachments:
            digest.update(stamp)
            digest.update(hashlib.sha256(section.text.encode()).digest())
            sections.append(section)
        return replace(row, sections=sections, source_revision=digest.hexdigest())


class IMAP(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        if self.context.scope.include_attachments:
            require_documents()
        password = settings.password.reveal()
        mailbox = self.context.scope.mailbox
        if any(
            c in value
            for value in (settings.host, settings.username, password, mailbox)
            for c in "\r\n\0"
        ):
            raise ValueError("imap_login_invalid")
        try:
            with _Session(
                settings.host, settings.port, ssl_context=ssl.create_default_context(), timeout=30
            ) as client:
                client.login(settings.username, password)
                yield from self._mailbox(client, mailbox)
        except (imaplib.IMAP4.error, OSError, UnicodeError, LookupError):
            raise ValueError("imap_read_failed") from None

    def _mailbox(self, client, mailbox: str) -> Iterator[Document]:
        selected = client.checked(client.select(f'"{mailbox}"', readonly=True))
        match selected, client.response("UIDVALIDITY"):
            case ("OK", [bytes(count)]), (_, [bytes(epoch)]) if _number(epoch):
                if (
                    not count.isdigit()
                    or int(count) > MAX_ENTRIES
                    or "UIDNOTSTICKY" in client.untagged_responses
                ):
                    raise ValueError("imap_mailbox_invalid")
            case _:
                raise ValueError("imap_mailbox_invalid")
        settings = self.context.settings
        host = f"{settings.host.lower()}:{settings.port}"
        folder = quote(mailbox, safe="")
        ids = _uids(client, "ALL")
        if len(ids) < int(count):
            # Right only if as many were deleted meanwhile. NOOP lets the server say so.
            client.checked(client.noop())
            if len(ids) + len(client.untagged_responses.get("EXPUNGE", [])) < int(count):
                raise ValueError("imap_search_invalid")
        for uid in ids:
            fetched = _fetch(client, uid)
            if fetched is None:
                continue
            raw, received = fetched
            title, content, message = (
                _render(raw, self.context.scope.include_attachments)
                if received
                else ("(No subject)", "\0", None)
            )
            attachments: tuple[tuple[Section, bytes], ...] = ()
            if message is not None:
                limit = self.context.limits.document_max_bytes
                size = len(title.encode()) + (2 + len(content.encode()) if content else 0)
                attachments = tuple(_attachments(message, limit, limit - size))
            doc = _Message(
                attachments=attachments,
                root_id=f"imap:{settings.username}@{host}:{folder}:{epoch.decode()}:{uid.decode()}",
                source_type="imap-message",
                source_uri=f"imaps://{host}/{folder};UIDVALIDITY={epoch.decode()}/;UID={uid.decode()}",
                title=title,
                text=content,
                updated_at=received,
            )
            # Preserve the message if the combined row exceeds a batch or preparation limit.
            yield replace(doc, attachments=()) if attachments and not self._readable(doc) else doc
        if {"UIDVALIDITY", "UIDNOTSTICKY"} & client.untagged_responses.keys():
            raise ValueError("imap_mailbox_changed")
