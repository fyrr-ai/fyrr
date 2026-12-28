"""Named MIME parts from Gmail's full message and read-only attachments endpoint."""

import base64
import hashlib
import json
import re
from collections.abc import Callable, Iterator
from dataclasses import replace
from email import policy
from email.header import decode_header, make_header
from email.message import EmailMessage
from itertools import islice

from .._files import FORMATS
from .._http import MAX_RESPONSE
from .._item_scan import ItemError
from .._mail_attachments import extract
from ..arrow import Upsert

MAX_FILES = 8
_ENCRYPTED = {
    "application/pkcs7-mime",
    "application/x-pkcs7-mime",
    "application/pgp-encrypted",
}


def decoded(body: dict) -> bytes:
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
    return raw


def _named(part: dict, path: str = "") -> Iterator[tuple[str, str, dict]]:
    try:
        kind = part["mimeType"].partition(";")[0].strip().lower()
        headers = EmailMessage(policy=policy.default)
        for header in part.get("headers", []):
            key = header["name"].lower()
            if key in ("content-type", "content-disposition", "content-transfer-encoding"):
                if key in headers:
                    return
                headers.set_raw(key, header["value"])
        if (
            kind.startswith("message/")
            or kind == "multipart/encrypted"
            or headers.get_content_disposition() not in (None, "inline", "attachment")
        ):
            return
        name = part.get("filename") or headers.get_filename()
        if name:
            if "=?" in name:
                name = str(make_header(decode_header(name)))
            name.encode()
    except (MemoryError, OSError, ImportError):
        raise
    except Exception:
        # Encoded words and MIME parameters can fail independently of the body.
        return
    if kind.startswith("multipart/"):
        children = part.get("parts")
        if (
            not name
            and not headers.is_attachment()
            and isinstance(children, list)
            and len(path) < 128
        ):
            for i, child in enumerate(children, 1):
                yield from _named(child, f"{path}.{i}" if path else str(i))
    elif name and not part.get("parts"):
        yield path or "1", name, part


def _stable_message(item: dict) -> dict:
    # Gmail can issue a fresh download ID on every full read, even for nested files.
    def stable_part(part):
        if not isinstance(part, dict):
            return part
        result = part.copy()
        if isinstance(body := part.get("body"), dict) and "attachmentId" in body:
            result["body"] = {key: value for key, value in body.items() if key != "attachmentId"}
        if isinstance(children := part.get("parts"), list):
            result["parts"] = [stable_part(child) for child in children]
        return result

    return item | {"payload": stable_part(item.get("payload"))}


def attach(
    api,
    parent: str,
    item: dict,
    row: Upsert,
    limit: int,
    *,
    incomplete: Callable[[], None] | None = None,
) -> Upsert:
    budget = min(limit, MAX_RESPONSE)
    remaining = limit - len(row.sections[0].text.encode())
    sections = list(row.sections)
    digest = hashlib.sha256(row.source_revision.encode())
    downloaded = False
    malformed = False
    for path, name, part in islice(_named(item["payload"]), MAX_FILES):
        body = part.get("body")
        if not name.lower().endswith((".txt", ".md", *FORMATS)):
            continue
        if part["mimeType"].partition(";")[0].strip().lower() in _ENCRYPTED:
            continue
        if not isinstance(body, dict) or type(size := body.get("size")) is not int or size < 0:
            malformed = True
            continue
        if not 0 < size <= budget or remaining <= 0:
            continue
        if "attachmentId" in body:
            identity = body["attachmentId"]
            if not isinstance(identity, str) or not re.fullmatch(
                r"[a-zA-Z0-9_-]{1,4096}={0,2}", identity
            ):
                malformed = True
                continue
            downloaded = True
            try:
                body = api.get(f"{parent}/attachments/{identity}", params={})
            except ValueError as error:
                if str(error) == "response_limit":
                    continue
                if str(error) == "response_invalid":
                    malformed = True
                    continue
                raise
            if (
                not isinstance(body, dict)
                or body.keys() & {"error", "errors", "partial"}
                or body.get("attachmentId", identity) != identity
            ):
                raise ItemError
        data = body.get("data")
        if (
            type(body.get("size")) is not int
            or body["size"] != size
            or not isinstance(data, str)
            or len(data.rstrip("=")) != (size * 8 + 5) // 6
        ):
            malformed = True
            continue
        budget -= size
        try:
            raw = decoded(body)
        except ValueError:
            malformed = True
            continue
        parts = extract(path, name, raw, remaining)
        if not parts:
            continue
        remaining -= sum(len(p.text.encode()) for p in parts)
        sections.extend(parts)
        digest.update(json.dumps([path, part.get("partId"), name, part["mimeType"]]).encode())
        digest.update(hashlib.sha256(raw).digest())
        for section in parts:
            digest.update(hashlib.sha256(section.text.encode()).digest())
    if malformed and incomplete:
        incomplete()
    if downloaded:
        try:
            current = api.get(parent, params={"format": "full"})
            same = isinstance(current, dict) and _stable_message(current) == _stable_message(item)
        except RecursionError:
            # The recheck also visits nested parts skipped during text extraction.
            same = False
        if not same:
            raise ItemError
    return (
        replace(row, sections=sections, source_revision=digest.hexdigest())
        if len(sections) > len(row.sections)
        else row
    )
