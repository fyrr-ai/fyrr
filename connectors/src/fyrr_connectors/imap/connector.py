"""Read IMAP folders over verified TLS without changing message flags."""

import base64
import codecs
import hashlib
import imaplib
import json
import re
import ssl
from collections import defaultdict
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from email import policy
from email.message import EmailMessage, MIMEPart
from email.parser import BytesParser
from fnmatch import fnmatchcase
from functools import cached_property, partial
from itertools import chain, islice, pairwise
from urllib.parse import quote

from .. import _mail
from .._delegated import DelegatedSnapshot
from .._files import FORMATS, file_text, require_documents
from .._profiles import Principal
from .._snapshot import MAX_ENTRIES, MAX_KNOWN, Document
from ..arrow import Location, Section, Upsert, document_changes
from ..connector import ContentBatch, ContentBatcher, SourceContext, _scan_batches
from ..local_files import _fit
from ..validate import MAX_CURSOR_BYTES, MAX_ID_BYTES
from . import config

MAX_BYTES = 16 << 20
MAX_REQUESTS = 10_000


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
    requests: Iterator[int] | None = None
    response_bytes = 0

    def send(self, data):
        if (
            self.requests is not None
            and self.state != "LOGOUT"
            and next(self.requests, None) is None
        ):
            raise RuntimeError("request_limit")
        self.response_bytes = 0
        super().send(data)

    def readline(self) -> bytes:
        line = super().readline()
        self.response_bytes += len(line)
        if self.response_bytes > MAX_BYTES:
            self.state = "LOGOUT"
            self.shutdown()
            raise RuntimeError("response_limit")
        return line

    def checked(self, result):
        self.expect_body = False
        if result[0] == "NO" and result[1]:
            response = result[1][0].upper()
            if response.startswith(b"[LIMIT]"):
                raise ValueError("rate_limited")
            if response.startswith(b"[AUTHENTICATIONFAILED]"):
                raise ValueError("imap_login_invalid")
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


_SKIP = {r"\trash", r"\junk", r"\drafts", r"\all", r"\flagged", r"\important"}
_UNSELECTABLE = {r"\noselect", r"\nonexistent"}
_LIST = re.compile(
    r'\(([^()]*)\) (?:NIL|"([^"\\]|\\["\\])") '
    r'(?:"((?:[^"\\]|\\["\\])+)"|([^ (){%*"\\]+))',
    re.I,
)


def _folders(client, scope: config.Scope) -> list[str]:
    assert scope.mailboxes
    # Capabilities can change at login. A plain LIST can also carry RFC 6154 marks.
    status, capabilities = client.checked(client.capability())
    if status != "OK" or not all(isinstance(line, bytes) for line in capabilities):
        raise ValueError("imap_list_invalid")
    if b"SPECIAL-USE" in b" ".join(capabilities).upper().split():
        # imaplib.list quotes the return option as part of the pattern.
        result = client._simple_command("LIST", '""', '"*"', "RETURN (SPECIAL-USE)")
        status, lines = client.checked(client._untagged_response(*result, "LIST"))
    else:
        status, lines = client.checked(client.list('""', '"*"'))
    if status != "OK" or not lines:
        raise ValueError("imap_list_invalid")
    names: set[str] = set()
    eligible = []
    marked = False
    subtrees: set[str] = set()
    for line in lines:
        if not isinstance(line, bytes) or not (match := _LIST.fullmatch(line.decode("ascii"))):
            raise ValueError("imap_list_invalid")
        delimiter = match[2]
        name = re.sub(r"\\(.)", r"\1", match[3] or match[4])
        if not name.isprintable() or name in names:
            raise ValueError("imap_list_invalid")
        names.add(name)
        flags = set(match[1].lower().split())
        if flags & _SKIP:
            marked = True
            if delimiter:
                subtrees.add(name + delimiter[-1])
        elif not flags & _UNSELECTABLE:
            eligible.append(name)

    def matches(patterns) -> set[str]:
        found: set[str] = set()
        for pattern in patterns:
            group = {name for name in names if fnmatchcase(name, pattern)}
            if not group:
                raise ValueError("imap_selection_empty")
            found.update(group)
        return found

    if not marked and not scope.exclude and any(not p.strip("*?") for p in scope.mailboxes):
        raise ValueError("imap_exclude_required")
    selected = matches(scope.mailboxes) - matches(scope.exclude or ())
    # LIST can put a child before its marked parent. A moved folder inherits
    # the parent's exclusion, even when the child has no flags of its own.
    prefixes = tuple(subtrees)
    folders = [name for name in eligible if name in selected and not name.startswith(prefixes)]
    if not folders:
        raise ValueError("imap_selection_empty")
    return sorted(folders, key=lambda name: quote(name, safe=""))


def _attributes(row: bytes) -> tuple[bytes, bool]:
    match = re.fullmatch(
        rb"[1-9][0-9]* \( *(?:UID (\d+) FLAGS \(([^()]*)\)|FLAGS \(([^()]*)\) UID (\d+))\)",
        row,
        re.I,
    )
    if not match or not _number(uid := match[1] or match[4]):
        raise ValueError("imap_fetch_invalid")
    flags = match[2] if match[1] else match[3]
    return uid, bool({b"\\draft", b"\\deleted"}.intersection(flags.lower().split()))


def _flags(client) -> dict[bytes, bool]:
    status, rows = client.checked(client.uid("FETCH", "1:*", "(UID FLAGS)"))
    if status != "OK":
        raise ValueError("imap_fetch_invalid")
    result: dict[bytes, bool] = {}
    if rows == [None]:
        return result
    for row in rows:
        # Unsolicited flag changes may omit the UID or supersede an earlier
        # row. Only distinct identified messages count toward EXISTS.
        if re.fullmatch(rb"[1-9][0-9]* \(FLAGS \([^()]*\)\)", row, re.I):
            continue
        uid, hidden = _attributes(row)
        result[uid] = hidden
    return result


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
    actual, hidden = _attributes(fields)
    if actual != uid:
        raise ValueError("imap_fetch_invalid")
    if hidden:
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


# Reserve room for the stamp, separators and one root ID. Base85 stores a
# 16-byte fingerprint in 20 characters. The progress marker always fits.
_MAX_QUARANTINES = 16
_MAX_GAPS_PER_FOLDER = 16
_MAX_PROOFS = (MAX_CURSOR_BYTES - MAX_ID_BYTES - 78) // 20 - _MAX_QUARANTINES


def _position(root: str) -> tuple[str, str, int]:
    _, folder, epoch, uid = root.rsplit(":", 3)
    return folder, epoch, int(uid)


def _fingerprint(root: str, revision: str) -> bytes:
    return hashlib.blake2b(f"{root}\0{revision}".encode(), digest_size=16).digest()


def _pack(hashes: set[bytes]) -> str:
    return base64.b85encode(b"".join(sorted(hashes))).decode()


def _unpack(saved: str) -> set[bytes]:
    if len(saved) % 20:
        raise ValueError("invalid fingerprint length")
    data = base64.b85decode(saved)
    return {data[i : i + 16] for i in range(0, len(data), 16)}


class IMAP(DelegatedSnapshot[config.Settings, config.Scope]):
    Settings = config.Settings
    Scope = config.Scope

    _reuse: dict[str, str] | None = None
    _quarantined: set[bytes] | None = None
    _resume = ("", "", 0)
    _deferred: set[bytes] | None = None
    _ids_only = False

    def __init__(self, context: SourceContext[config.Settings, config.Scope]) -> None:
        super().__init__(context)
        if context.scope.mailboxes:
            self._scan_failures = frozenset(
                {"imap_exclude_required", "imap_list_invalid", "imap_read_failed"}
            )

    @cached_property
    def _requests(self) -> Iterator[int]:
        return iter(range(MAX_REQUESTS))

    def _unread_reason(self, root: str) -> str | None:
        parts = root.rsplit(":", 3)
        return self._unread_parts.get(parts[1]) if len(parts) == 4 else None

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if self.context.scope.mailbox is not None:
            return super()._visible(profile, current)
        delegate = self._delegate(profile)
        delegate._requests = self._requests
        # A late read failure invalidates this profile's proof for the whole folder.
        return {
            root
            for root, revision in delegate._access_revisions().items()
            if current.get(root) == revision and not delegate._unread_reason(root)
        }

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        # A UID proves immutable bytes, but a new renderer, audience or attachment
        # budget needs fresh rows. Keep legacy revisions as hashes of the actual text.
        binding = [
            vars(self.context.scope),
            self.context.settings.host.lower(),
            self.context.settings.port,
            self.context.settings.username,
            self.context.permissions,
            sorted(self._fixed_readers),
            vars(self.context.limits),
        ]
        stamp = "imap4:" + hashlib.sha256(json.dumps(binding, sort_keys=True).encode()).hexdigest()
        known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        quarantined: set[bytes] = set()
        verified: dict[str, str] = {}
        resume = ""
        deferred: set[bytes] = set()
        carry: set[bytes] = set()
        overflow = False
        incremental = not known
        large = False
        if not self.context.full and cursor and cursor.startswith(stamp + ":"):
            try:
                bad, proof, retry, resume = cursor[len(stamp) + 1 :].split(":", 3)
                if resume:
                    _position(resume)
                quarantined = _unpack(bad)
                overflow = retry == "*"
                if not overflow:
                    current, _, following = retry.partition(",")
                    deferred = _unpack(current)
                    carry = _unpack(following)
                large = proof == "-"
                if proof == "all":
                    incremental = True
                elif not large:
                    proofs = _unpack(proof)
                    verified = {r: v for r, v in known.items() if _fingerprint(r, v) in proofs}
                    incremental = verified == known and not resume
            except ValueError:
                resume = ""
                overflow = False
                quarantined.clear()
                deferred.clear()
                carry.clear()

        self._prior = known
        self._quarantined = quarantined
        self._resume = _position(resume) if resume else ("", "", 0)
        self._deferred = deferred
        self._reuse = (known if incremental else verified) or None
        seen: set[str] = set()
        batcher = ContentBatcher(self.context.limits)
        last = resume
        complete = False

        # Walk the old IDs once alongside the ordered scan. A temporarily
        # hidden UID or unlisted folder can return behind the saved position.
        unvisited = []
        if not incremental or deferred:
            unvisited = sorted(
                ((_position(r), r) for r in known if r.startswith("imap:")), reverse=True
            )
        missing: dict[str, set[str]] = defaultdict(set)

        def track_missing() -> None:
            through = _position(last) if last and not complete else None
            while unvisited and (through is None or unvisited[-1][0] <= through):
                (folder, _, _), root = unvisited.pop()
                if root not in seen:
                    missing[folder].add(root)

        def checkpoint(interrupted: bool) -> str:
            # Progress is the last attempted UID, independent of which writes the
            # writer accepted. Small refreshes can also retry retained revisions.
            nonlocal large
            track_missing()
            # A single expunge during a long scan must not schedule another
            # download of the entire folder. Bind small gaps to the old revision.
            retry: set[bytes] = set()
            if not incremental or deferred:
                retry.update(_fingerprint(folder, "") for folder in self._unread_parts)
            for folder, roots in missing.items():
                if len(retry) > _MAX_PROOFS:
                    break
                if folder in self._unread_parts or len(roots) > _MAX_GAPS_PER_FOLDER:
                    retry.add(_fingerprint(folder, ""))
                else:
                    retry.update(_fingerprint(root, known[root]) for root in roots)
            # On a retry pass, the remaining work and gaps behind the
            # watermark have different lifetimes. Only the gaps survive
            # completion, even if the same folder belongs to both sets.
            following = set()
            if incremental:
                retry.update(carry)
                if interrupted:
                    retry, following = deferred, retry
            else:
                large |= len(verified) + len(retry | deferred) > _MAX_PROOFS
                if interrupted or large:
                    retry.update(deferred)
            # Finish the pass before restarting it. A recovered folder can
            # otherwise erase the evidence that earlier gaps did not fit.
            if overflow or len(retry) + len(following) > _MAX_PROOFS:
                if not interrupted:
                    return f"{stamp}:{_pack(quarantined)}:::"
                saved = "*"
            else:
                saved = _pack(retry)
                if following:
                    saved += "," + _pack(following)
            if incremental or (large and not interrupted):
                proof = "all"
            elif large:
                proof = "-"
            else:
                proof = _pack({_fingerprint(r, v) for r, v in verified.items()})
            return f"{stamp}:{_pack(quarantined)}:{proof}:{saved}:{last if interrupted else ''}"

        def advance(root: str) -> None:
            nonlocal last
            last = root

        def changes() -> Iterator[tuple[Upsert, Callable[[], None]]]:
            nonlocal complete
            for doc in self._scan(seen):
                if isinstance(doc, _Message):
                    if change := self._listed_change(doc, known, seen):
                        yield change, partial(advance, doc.root_id)
                    else:
                        advance(doc.root_id)
                        if not incremental and not large:
                            verified[doc.root_id] = known[doc.root_id]
            complete = True
            track_missing()
            if quarantined:
                quarantined.intersection_update(
                    _fingerprint(root, known.get(root, "")) for root in seen
                )

        sent = cursor

        def save_progress(interrupted: bool) -> Iterator[ContentBatch]:
            if last and (interrupted or resume or deferred or not incremental or sent != cursor):
                updated = checkpoint(interrupted)
                if updated != sent:
                    yield ContentBatch(changes=document_changes([]), cursor=updated)

        upserts = _scan_batches(self._batches(changes(), batcher), batcher, cursor)
        deletes = self._batches(self._deletes(known, seen), batcher)
        try:
            for batch in chain(upserts, deletes):
                # Only checkpoint changes that actually fit in this batch.
                roots = batch.changes.column("root_id").to_pylist()
                revisions = batch.changes.column("source_revision").to_pylist()
                sections = batch.changes.column("sections")
                for i, (root, revision) in enumerate(zip(roots, revisions, strict=True)):
                    if revision is None:
                        verified.pop(root, None)
                        if missing and root.startswith("imap:"):
                            folder = _position(root)[0]
                            missing[folder].discard(root)
                            if not missing[folder]:
                                del missing[folder]
                            gap = _fingerprint(root, known[root])
                            deferred.discard(gap)
                            carry.discard(gap)
                    elif sections[i][0]["text"].as_buffer() == b"\0":
                        if len(quarantined) < _MAX_QUARANTINES:
                            quarantined.add(_fingerprint(root, known.get(root, "")))
                    elif not incremental and not large:
                        verified[root] = revision
                sent = checkpoint(not complete)
                yield replace(batch, cursor=sent)
        except (RuntimeError, ValueError) as error:
            if str(error) == "request_limit" or (
                str(error) == "imap_read_failed" and last != resume
            ):
                # A prefix of unchanged rows or a second walk may have no batch.
                yield from save_progress(True)
            raise
        yield from save_progress(False)

    def _roots(self, known: dict[str, str]) -> set[str]:
        # Deletion confirmation and reconciliation only need current UIDs and flags.
        self._ids_only = True
        try:
            return super()._roots(known)
        finally:
            self._ids_only = False

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        scope = self.context.scope
        if scope.include_attachments:
            require_documents()
        password = settings.password.reveal()
        if any(
            c in value for value in (settings.host, settings.username, password) for c in "\r\n\0"
        ):
            raise ValueError("imap_login_invalid")
        try:
            with _Session(
                settings.host, settings.port, ssl_context=ssl.create_default_context(), timeout=30
            ) as client:
                try:
                    client.login(settings.username, password)
                except imaplib.IMAP4.abort:
                    raise
                except (imaplib.IMAP4.error, UnicodeError):
                    raise ValueError("imap_login_invalid") from None
                if scope.mailbox is not None:
                    yield from self._mailbox(client, scope.mailbox)
                    return
                client.requests = self._requests
                for mailbox in _folders(client, scope):
                    try:
                        yield from self._mailbox(client, mailbox)
                    except ValueError as error:
                        if str(error) not in {
                            "imap_mailbox_invalid",
                            "imap_fetch_invalid",
                            "imap_search_invalid",
                            "imap_mailbox_changed",
                            "imap_read_failed",
                        }:
                            raise
                        key = quote(mailbox, safe="")
                        if "NOPERM" in client.untagged_responses:
                            self._unread_parts[key] = "forbidden"
                        else:
                            self._unread_parts.setdefault(key, "transient_failure")
        except (imaplib.IMAP4.error, OSError, UnicodeError, LookupError):
            raise ValueError("imap_read_failed") from None

    def _mailbox(self, client, mailbox: str) -> Iterator[Document]:
        escaped = mailbox.replace("\\", "\\\\").replace('"', '\\"')
        selected = client.checked(client.select(f'"{escaped}"', readonly=True))
        match selected, client.response("UIDVALIDITY"):
            case ("OK", [bytes(count)]), (_, [bytes(epoch)]) if _number(epoch):
                if not count.isdigit() or "UIDNOTSTICKY" in client.untagged_responses:
                    raise ValueError("imap_mailbox_invalid")
                if int(count) > MAX_ENTRIES:
                    raise ValueError("document_limit")
            case _:
                raise ValueError("imap_mailbox_invalid")
        settings = self.context.settings
        host = f"{settings.host.lower()}:{settings.port}"
        folder = quote(mailbox, safe="")
        previous, validity, through = self._resume
        # A cold legacy scan already receives flags with the body of every UID.
        if (
            self._ids_only
            or self._reuse is not None
            or self._quarantined
            or previous
            or self.context.scope.mailboxes
        ):
            hidden = _flags(client) if int(count) else {}
            ids = sorted(hidden, key=int)
        else:
            hidden = {}
            ids = _uids(client, "ALL")
        if len(ids) > MAX_ENTRIES:
            raise ValueError("document_limit")
        if len(ids) < int(count):
            # Right only if as many were deleted meanwhile. NOOP lets the server say so.
            client.checked(client.noop())
            if len(ids) + len(client.untagged_responses.get("EXPUNGE", [])) < int(count):
                raise ValueError("imap_search_invalid")
        retry = self._deferred and _fingerprint(folder, "") in self._deferred
        for uid in ids:
            if hidden.get(uid):
                continue
            root = f"imap:{settings.username}@{host}:{folder}:{epoch.decode()}:{uid.decode()}"
            uri = f"imaps://{host}/{folder};UIDVALIDITY={epoch.decode()}/;UID={uid.decode()}"
            if (
                self._ids_only
                or folder < previous
                or (folder == previous and epoch.decode() == validity and int(uid) <= through)
                or (
                    not retry
                    and self._reuse is not None
                    and re.fullmatch("[a-f0-9]{64}", self._reuse.get(root, ""))
                    and not (
                        self._deferred and _fingerprint(root, self._prior[root]) in self._deferred
                    )
                )
                or (
                    self._quarantined
                    and _fingerprint(root, self._prior.get(root, "")) in self._quarantined
                )
            ):
                yield Document(root, "imap-message", uri, "", "")
                continue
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
                root_id=root,
                source_type="imap-message",
                source_uri=uri,
                title=title,
                text=content,
                updated_at=received,
            )
            # Preserve the message if the combined row exceeds a batch or preparation limit.
            yield replace(doc, attachments=()) if attachments and not self._readable(doc) else doc
        if {"UIDVALIDITY", "UIDNOTSTICKY"} & client.untagged_responses.keys():
            raise ValueError("imap_mailbox_changed")
