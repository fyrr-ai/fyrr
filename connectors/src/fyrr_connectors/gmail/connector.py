"""Gmail messages with one verified label."""

import base64
import re
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from email.message import Message
from urllib.parse import quote

from .. import _mail
from .._delegated import DelegatedSnapshot
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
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


def _ids(api, label: str) -> Iterator[str]:
    params = {"labelIds": label, "includeSpamTrash": "false", "q": "-in:drafts"}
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
            if identity in ids:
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


class Gmail(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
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
            for identity in _ids(api, label):
                try:
                    item = api.get(f"{_USER}/messages/{identity}", params={"format": "full"})
                except RecursionError:
                    # The JSON decoder can reach its limit before we have MIME headers.
                    yield _document(account, identity, "", "\0", None)
                    continue
                if not _valid(item) or item.get("id") != identity:
                    raise ValueError("gmail_message_mismatch")
                labels = entries(item.get("labelIds"), ValueError("gmail_labels_invalid"), str)
                if label not in labels or any(
                    not re.fullmatch(r"[a-zA-Z0-9_-]+", v) for v in labels
                ):
                    raise ValueError("gmail_label_mismatch")
                if not EXCLUDED.intersection(labels):
                    yield _message(item, account)
