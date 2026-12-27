"""Gmail messages with one verified label."""

import base64
import hashlib
import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from email.message import Message
from typing import Self
from urllib.parse import quote

from .. import _http, _mail
from .._delegated import DelegatedSnapshot
from .._http import entries
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document
from .._snapshot_http import client
from ..arrow import Upsert, document_changes
from ..connector import ContentBatch, ContentBatcher, _scan_batches
from ..validate import MAX_ID_BYTES, check_text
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


def _body(part: dict, headers: Message) -> _mail.Body:
    """Choose one inline representation. Never descend into attached messages."""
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
    if kind.startswith("multipart/"):
        children = entries(part.get("parts"), ValueError("gmail_part_invalid"))
        return _mail.multipart(kind, (_body(child, _headers(child)) for child in children))
    if kind not in ("text/plain", "text/html"):
        return ""
    if type(body.get("size")) is not int:
        raise ValueError("gmail_body_invalid")
    if body["size"] == 0 and body.get("data", "") == "":
        return ""
    return _mail.inline(kind, lambda: _decode(body))


def _decode(body: dict) -> str:
    data = body.get("data")
    if not isinstance(data, str) or not data:
        raise ValueError("gmail_body_invalid")
    if not data.endswith("="):
        data += "=" * (-len(data) % 4)
    try:
        raw = base64.b64decode(data, b"-_", validate=True)
    except ValueError:
        raise ValueError("gmail_body_invalid") from None
    if len(raw) != body["size"] or base64.urlsafe_b64encode(raw).decode() != data:
        raise ValueError("gmail_body_invalid")
    try:
        return raw.decode()
    except UnicodeDecodeError:
        # Keep the root in the scan, but quarantine this message.
        return "\0"


def _message(item: dict, account: str) -> Document:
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
        content = _mail.content(_body(payload, headers), headers)
    except RecursionError:
        # Keep the root in the scan and quarantine only this deeply nested message.
        content = "\0"
    return _document(account, identity, subject, content, updated)


def _document(
    account: str, identity: str, subject: str, content: str, updated: datetime | None
) -> Document:
    return Document(
        root_id=f"gmail:{account}:{identity}",
        source_type="gmail-message",
        source_uri=f"https://mail.google.com/mail/?authuser={quote(account)}#all/{identity}",
        title=subject or "(No subject)",
        text=content,
        updated_at=updated,
    )


def _valid(value) -> bool:
    return isinstance(value, dict) and not value.keys() & {"error", "errors", "partial"}


def _ids(api, label: str, account: str) -> Iterator[str]:
    params = {
        "labelIds": label,
        "includeSpamTrash": "false",
        "q": "-in:drafts",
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
            if identity in ids or len(ids) >= _http.MAX_ENTRIES:
                raise ValueError("gmail_page_invalid")
            ids.add(identity)
            yield identity
        if "nextPageToken" not in page:
            return
        token = page["nextPageToken"]
        if not isinstance(token, str) or not token.strip() or len(token) > 4096 or token in seen:
            raise ValueError("gmail_token_invalid")
        seen.add(token)
        params["pageToken"] = token


def _read(api, identity: str, account: str, label: str) -> Document | None:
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
    return None if EXCLUDED.intersection(labels) else _message(item, account)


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


class Gmail(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    @contextmanager
    def _mailbox(self):
        account = self.context.scope.account.lower()
        label = self.context.scope.label_id
        settings = self.context.settings
        auth = {"Authorization": f"Bearer {settings.access_token.reveal()}"}
        with client(settings.api_endpoint, auth, quota=self.context) as api:
            profile = api.get(f"{_USER}/profile", params={})
            address = profile.get("emailAddress") if _valid(profile) else None
            if not isinstance(address, str) or not address.isascii() or address.lower() != account:
                raise ValueError("gmail_account_mismatch")
            info = api.get(f"{_USER}/labels/{label}", params={})
            if not _valid(info) or info.get("id") != label:
                raise ValueError("gmail_label_mismatch")
            yield api, account, label

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        if hasattr(self, "_known"):
            delegate._known = self._known
        return delegate

    def documents(self) -> Iterator[Document]:
        # Only indexed messages can receive grants. Still walk every page and
        # verify the actual text independently for the primary and each reader.
        indexed = getattr(self, "_known", None) if self.context.next_revisions else None
        with self._mailbox() as (api, account, label):
            for identity in _ids(api, label, account):
                if indexed is not None and f"gmail:{account}:{identity}" not in indexed:
                    continue
                if doc := _read(api, identity, account, label):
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
            return {root for root, i in ids.items() if _read(api, i, account, label)}

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        scope = self.context.scope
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
        stamp = "gmail1:" + hashlib.sha256(json.dumps(binding).encode()).hexdigest()
        refresh = bool(known) and (self.context.full or cursor != stamp)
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
                if self.context.permissions == "sync" or resume:
                    listed = list(ids)
                    if self.context.permissions == "sync":
                        # Each access walk needs the complete listing plus one
                        # independent body read for every indexed message in it.
                        indexed = sum(f"gmail:{account}:{i}" in known for i in listed)
                        available = _http.MAX_PAGES - api.pages - indexed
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
                        doc = _read(api, identity, account, label)
                        if doc is None:
                            continue
                        change = self._listed_change(doc, known, seen)
                    seen.add(root)
                    if root not in known:
                        available -= 1
                    elif refresh:
                        first = first or identity
                        published += 1
                        revision = (
                            change.source_revision
                            if change and change.sections[0].text != "\0"
                            else known[root]
                        )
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
            if str(error) != "invalid_page" or not seen or not progressed:
                raise
            if sent != checkpoint():
                yield ContentBatch(changes=document_changes([]), cursor=checkpoint())
            return
        for batch in self._batches(self._deletes(known, seen), batcher):
            sent = checkpoint()
            yield replace(batch, cursor=sent)
        if refresh and sent != checkpoint():
            yield ContentBatch(changes=document_changes([]), cursor=checkpoint())
