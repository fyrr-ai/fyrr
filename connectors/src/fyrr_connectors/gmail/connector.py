"""Gmail messages with one verified label."""

import hashlib
import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from email.message import Message
from functools import cached_property, partial
from typing import Self
from urllib.parse import quote

from .. import _http, _mail
from .._files import require_documents
from .._http import entries
from .._mail_attachments import AttachmentSnapshot, MailDocument
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document
from ..arrow import Upsert, document_changes
from ..config import ConfigError
from ..connector import ContentBatch, ContentBatcher, _scan_batches
from ..validate import MAX_ID_BYTES, check_text
from .attachments import MAX_FILES, attach, decoded
from .config import EXCLUDED, Scope, Settings

_USER = "/gmail/v1/users/me"


def _headers(part: dict) -> Message:
    headers = Message()
    for header in entries(part.get("headers", []), ValueError("gmail_header_invalid")):
        match header:
            case {"name": str(name)} if name.lower() == "bcc":
                continue
            case {"name": str(name)} if re.fullmatch(r"[!-9;-~]+", name):
                value = header.get("value")
                # The email package wraps surrogate bytes in a non-string Header.
                if not isinstance(value, str) or re.search(r"[\ud800-\udfff]", value):
                    if name.lower() not in ("from", "to", "cc", "date"):
                        raise ValueError("gmail_header_invalid")
                    value = ""
                headers[name] = value
            case _:
                raise ValueError("gmail_header_invalid")
    return headers


def _attachment(part: dict) -> bool:
    # A broken sibling header or body must not hide a later inline part.
    if part.get("filename") or (
        isinstance(body := part.get("body"), dict) and "attachmentId" in body
    ):
        return True
    fields = part.get("headers")
    if not isinstance(fields, list):
        return False
    headers = Message()
    for header in fields:
        match header:
            case {"name": str(name), "value": str(value)} if name.lower() in (
                "content-disposition",
                "content-type",
            ):
                headers[name] = value
    return headers.get_content_disposition() == "attachment" or headers.get_filename() is not None


def _body(part: dict, attachments: bool, headers: Message | None = None) -> _mail.Body:
    """Choose one inline representation. Never descend into attached messages."""
    if attachments and _attachment(part):
        return ""
    if headers is None:
        headers = _headers(part)
    body = part.get("body", {})
    if not isinstance(body, dict) or not isinstance(part.get("filename", ""), str):
        raise ValueError("gmail_body_invalid")
    if (
        part.get("filename")
        or "attachmentId" in body
        or headers.get_filename() is not None
        or any(
            value.partition(";")[0].strip().lower() != "inline"
            for value in headers.get_all("Content-Disposition", [])
        )
    ):
        return ""
    kind = part.get("mimeType")
    if not isinstance(kind, str):
        raise ValueError("gmail_part_invalid")
    kind = kind.lower()
    if attachments and kind == "multipart/encrypted":
        return ""
    if kind.startswith("multipart/"):
        children = entries(part.get("parts"), ValueError("gmail_part_invalid"))
        return _mail.multipart(kind, (_body(child, attachments) for child in children))
    if kind not in ("text/plain", "text/html"):
        return ""
    if type(body.get("size")) is not int:
        raise ValueError("gmail_body_invalid")
    if body["size"] == 0 and body.get("data", "") == "":
        return ""
    return _mail.inline(kind, lambda: _decode(body))


def _decode(body: dict) -> str:
    try:
        return decoded(body).decode()
    except UnicodeDecodeError:
        # Keep the root in the scan, but quarantine this message.
        return "\0"


def _message(item: dict, account: str, attachments: bool) -> MailDocument:
    match item:
        case {"id": identity, "payload": dict(payload), "internalDate": str(stamp)}:
            pass
        case _:
            raise ValueError("gmail_message_invalid")
    try:
        if not re.fullmatch(r"[0-9]+", stamp):
            raise ValueError
        updated = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=int(stamp))
    except (ValueError, OverflowError):
        raise ValueError("gmail_timestamp_invalid") from None
    headers = _headers(payload)
    subject = headers.get("Subject", "").strip()
    try:
        content = _mail.content(_body(payload, attachments, headers), headers)
    except RecursionError:
        # Keep the root in the scan and quarantine only this deeply nested message.
        content = "\0"
    return _document(account, identity, subject, content, updated)


def _document(
    account: str, identity: str, subject: str, content: str, updated: datetime | None
) -> MailDocument:
    return MailDocument(
        root_id=f"gmail:{account}:{identity}",
        source_type="gmail-message",
        source_uri=f"https://mail.google.com/mail/?authuser={quote(account)}#all/{identity}",
        title=subject or "(No subject)",
        text=content,
        updated_at=updated,
    )


def _valid(value) -> bool:
    return isinstance(value, dict) and not value.keys() & {"error", "errors", "partial"}


def _verify(api, account: str, label: str) -> None:
    profile = api.get(f"{_USER}/profile", params={})
    address = profile.get("emailAddress") if _valid(profile) else None
    if not isinstance(address, str) or not address.isascii() or address.lower() != account:
        raise ValueError("gmail_account_mismatch")
    info = api.get(f"{_USER}/labels/{label}", params={})
    if not _valid(info) or info.get("id") != label:
        raise ValueError("gmail_label_mismatch")


def _ids(api, label: str, account: str, query: str = "-in:drafts") -> Iterator[str]:
    params = {
        "labelIds": label,
        "includeSpamTrash": "false",
        "q": query,
        "maxResults": "500",
    }
    seen: set[str] = set()
    ids: set[str] = set()
    while True:
        page = api.get(f"{_USER}/messages", params=params)
        if not isinstance(page, dict) or page.keys() - {
            "messages",
            "nextPageToken",
            "resultSizeEstimate",
        }:
            raise ValueError("gmail_page_invalid")
        items = entries(page.get("messages", []), ValueError("gmail_page_invalid"))
        # Gmail omits the array on zero results. An arbitrary object is not an empty label.
        estimate = page.get("resultSizeEstimate")
        if "resultSizeEstimate" in page and (type(estimate) is not int or estimate < 0):
            raise ValueError("gmail_page_invalid")
        if not items and (seen or "nextPageToken" in page or estimate != 0):
            raise ValueError("gmail_page_invalid")
        for item in items:
            identity = item.get("id")
            if not isinstance(identity, str) or not re.fullmatch(r"[a-zA-Z0-9_-]+", identity):
                raise ValueError("gmail_id_invalid")
            check_text("root_id", f"gmail:{account}:{identity}", MAX_ID_BYTES)
            if identity in ids:
                raise ValueError("gmail_page_invalid")
            if len(ids) >= _http.MAX_ENTRIES:
                raise ValueError("document_limit")
            ids.add(identity)
            yield identity
        if "nextPageToken" not in page:
            return
        token = page["nextPageToken"]
        if not isinstance(token, str) or not token.strip() or len(token) > 4096 or token in seen:
            raise ValueError("gmail_token_invalid")
        seen.add(token)
        params["pageToken"] = token


def _read(
    api, identity: str, account: str, label: str, attachments: bool = False, *, incomplete=None
) -> Document | None:
    try:
        item = api.get(f"{_USER}/messages/{identity}", params={"format": "full"})
    except RecursionError:
        # The JSON decoder can reach its limit before we have MIME headers.
        return _document(account, identity, "", "\0", None)
    if not _valid(item) or item.get("id") != identity:
        raise ValueError("gmail_message_mismatch")
    labels = entries(item.get("labelIds"), ValueError("gmail_labels_invalid"), str)
    if label not in labels or any(not re.fullmatch(r"[a-zA-Z0-9_-]+", v) for v in labels):
        raise ValueError("gmail_label_mismatch")
    if EXCLUDED.intersection(labels):
        return None
    doc = _message(item, account, attachments)
    if attachments:
        return replace(
            doc,
            attach=partial(
                attach, api, f"{_USER}/messages/{identity}", item, incomplete=incomplete
            ),
        )
    return doc


def _verified_prefix(ids: list[str], account: str, known: dict[str, str], saved: str) -> set[str]:
    # The first indexed ID anchors the prefix even when earlier arrivals
    # have since been published. Unknown IDs still need a read on every run.
    match = re.fullmatch(r"([0-9]{1,6}):([a-zA-Z0-9_-]+):([0-9a-f]{64})", saved)
    if not match:
        return set()
    count, first, expected = match.groups()
    digest = hashlib.sha256()
    verified: set[str] = set()
    for identity in ids:
        if not verified and identity != first:
            continue
        root = f"gmail:{account}:{identity}"
        if root in known:
            verified.add(root)
            digest.update(f"{identity}:{known[root]}\n".encode())
            if len(verified) == int(count):
                if digest.hexdigest() == expected:
                    return verified
                break
    return set()


class Gmail(AttachmentSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def __init__(self, context):
        super().__init__(context)
        if context.scope.group:
            if context.permissions != "sync":
                raise ConfigError("permissions", "team mail requires sync")
            if not context.settings.service_account or context.settings.profiles:
                raise ConfigError("settings", "team mail requires service_account without profiles")

    def _team(self):
        from .team import Team

        return Team(self)

    def _confirmed_access(self):
        if not self.context.scope.group:
            return super()._confirmed_access()
        self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        return self._team().access(self._known)

    def listing(self, cursor):
        if not self.context.scope.group:
            yield from super().listing(cursor)
            return
        known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        team = self._team()
        roots = team.roots(known) | team.roots(known)
        yield from self.listing_batches(cursor, sorted(roots), lambda: True)

    @cached_property
    def _client(self):
        return self.context.settings.sessions(
            "gmail.readonly", subject=self.context.scope.account.lower(), quota=self.context
        )

    @contextmanager
    def _mailbox(self):
        account = self.context.scope.account.lower()
        label = self.context.scope.label_id
        if self.context.scope.include_attachments:
            require_documents()
        with self._client() as api:
            _verify(api, account, label)
            yield api, account, label

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        if hasattr(self, "_known"):
            delegate._known = self._known
        return delegate

    def _document_change(self, doc, **kwargs):
        row = super()._document_change(doc, **kwargs)
        # A detached or replaced file can also make a reader's only proof
        # disappear between passes, even if both downloads succeeded.
        if (
            self._misses is not None
            and self.context.next_revisions
            and self._known.get(row.root_id) != row.source_revision
        ):
            self._misses.setdefault(row.root_id, set()).add(self._as_reader)
        return row

    def documents(self) -> Iterator[Document]:
        # Only indexed messages can receive grants. Still walk every page and
        # verify the actual text independently for the primary and each reader.
        indexed = getattr(self, "_known", None) if self.context.next_revisions else None
        with self._mailbox() as (api, account, label):
            for identity in _ids(api, label, account):
                if indexed is not None and f"gmail:{account}:{identity}" not in indexed:
                    continue
                if doc := _read(
                    api, identity, account, label, self.context.scope.include_attachments
                ):
                    yield doc

    def _roots(self, known: dict[str, str]) -> set[str]:
        return self._listed_roots(None)

    def _confirm_roots(self, known: dict[str, str], missing: set[str]) -> set[str]:
        return self._listed_roots(missing)

    def _listed_roots(self, missing: set[str] | None) -> set[str]:
        # A second walk only needs bodies for deletion candidates. If a
        # complete filtered ID list leaves too little budget for the bodies,
        # conservatively retain every listed candidate.
        with self._mailbox() as (api, account, label):
            ids = {
                f"gmail:{account}:{identity}": identity
                for identity in _ids(api, label, account)
                if missing is None or f"gmail:{account}:{identity}" in missing
            }
            if api.pages + len(ids) > _http.MAX_PAGES:
                return set(ids)
            return {
                root
                for root, i in ids.items()
                if _read(api, i, account, label, self.context.scope.include_attachments)
            }

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        scope = self.context.scope
        if scope.group:
            yield from self._team().content(known, cursor)
            return
        # Bump when rendering changes. Outside drafts only Gmail labels can
        # change. A fresh filtered list proves membership, never reader access.
        binding = (
            scope.account.lower(),
            scope.label_id,
            self.context.settings.api_endpoint,
            self.context.permissions,
            sorted(self._fixed_readers),
            self.context.limits.document_max_bytes,
        )
        attachments = scope.include_attachments
        prefix = "gmail-files1:" if attachments else "gmail1:"
        stamp = prefix + hashlib.sha256(json.dumps(binding).encode()).hexdigest()
        refresh = attachments or (bool(known) and (self.context.full or cursor != stamp))
        seen: set[str] = set()
        batcher = ContentBatcher(self.context.limits)
        digest = hashlib.sha256()
        published = 0
        first = ""
        complete = False

        def checkpoint() -> str:
            if refresh and not complete:
                return f"{stamp}:{published}:{first}:{digest.hexdigest()}"
            return stamp

        def changes() -> Iterator[Upsert | None]:
            nonlocal complete, first, published
            with self._mailbox() as (api, account, label):
                ids = _ids(api, label, account)
                resume = not self.context.full and cursor and cursor.startswith(stamp + ":")
                verified: set[str] = set()
                available = _http.MAX_ENTRIES
                if self.context.permissions == "sync" or resume or attachments:
                    listed = list(ids)
                    if attachments:
                        # Even if downloads exhaust this walk, the complete
                        # filtered list can still confirm missing messages.
                        seen.update(f"gmail:{account}:{i}" for i in listed)
                    if self.context.permissions == "sync":
                        # Leave every account room for the full listing, each
                        # message, all its downloads and the parent recheck.
                        indexed = sum(f"gmail:{account}:{i}" in known for i in listed)
                        cost = MAX_FILES + 2 if attachments else 1
                        available = (_http.MAX_PAGES - api.pages) // cost - indexed
                    if resume and cursor:
                        verified = _verified_prefix(
                            listed, account, known, cursor[len(stamp) + 1 :]
                        )
                    ids = iter(listed)
                for identity in ids:
                    root = f"gmail:{account}:{identity}"
                    if root not in known and available <= 0:
                        continue
                    change = None
                    if root not in verified and (refresh or root not in known):
                        doc = _read(api, identity, account, label, attachments)
                        if doc is None:
                            seen.discard(root)
                            continue
                        change = self._listed_change(doc, known, seen)
                    seen.add(root)
                    if root not in known:
                        available -= 1
                    # Attachment walks revisit even indexed messages, so include
                    # new, publishable rows in the resumable prefix as well.
                    revision = known.get(root)
                    if change and change.sections[0].text != "\0" and (attachments or revision):
                        revision = change.source_revision
                    if refresh and revision:
                        first = first or identity
                        published += 1
                        digest.update(f"{identity}:{revision}\n".encode())
                    if change or (refresh and root not in verified):
                        yield change
            # A root missed by this walk might return on confirmation. Do
            # not mark its old audience or rendering as already refreshed.
            complete = not known.keys() - seen

        sent = cursor
        batches = self._batches(changes(), batcher)
        try:
            for batch in _scan_batches(batches, batcher, cursor):
                sent = checkpoint()
                yield replace(batch, cursor=sent)
        except ValueError as error:
            progressed = checkpoint() != cursor if refresh else bool(seen - known.keys())
            if str(error) != "request_limit" or not seen or not progressed:
                raise
            if sent != checkpoint():
                yield ContentBatch(changes=document_changes([]), cursor=checkpoint())
            if not attachments:
                return
            # _scan_batches already emitted the pending upserts on exhaustion.
            batcher = ContentBatcher(self.context.limits)
        for batch in self._batches(self._deletes(known, seen), batcher):
            sent = checkpoint()
            yield replace(batch, cursor=sent)
        if refresh and sent != checkpoint():
            yield ContentBatch(changes=document_changes([]), cursor=checkpoint())
