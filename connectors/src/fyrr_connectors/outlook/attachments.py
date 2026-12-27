"""Read bounded file attachments under the listed message's Graph identity."""

import base64
import codecs
import hashlib
import json
import re
from collections.abc import Iterator
from dataclasses import replace
from itertools import islice
from urllib.parse import quote

from .._files import FORMATS, file_text
from .._graph import pages
from .._http import MAX_RESPONSE
from .._item_scan import ItemError
from ..arrow import Location, Section, Upsert
from ..local_files import _fit
from ..validate import MAX_METADATA_VALUE_BYTES
from .config import MAIL_ID

_MAX_FILES = 8
_FIELDS = ("id", "name", "size", "isInline", "contentType", "lastModifiedDateTime")
_ENCRYPTED = {"application/pkcs7-mime", "application/x-pkcs7-mime", "application/pgp-encrypted"}


def _listed(api, path: str) -> Iterator[dict]:
    # Even empty pages count against the request budget.
    count = 0

    def get_page(target, *, params):
        nonlocal count
        count += 1
        data = api.get(target, params=params)
        if count == _MAX_FILES and isinstance(data, dict):
            data.pop("@odata.nextLink", None)
        return data

    params = {"$select": ",".join(_FIELDS), "$top": str(_MAX_FILES)}
    listing = pages(api, path, params=params, get_page=get_page)
    seen = set()
    for file in islice(listing, _MAX_FILES):
        identity, name = file.get("id"), file.get("name")
        mime = file.get("contentType") or ""
        if (
            file.get("@odata.type") != "#microsoft.graph.fileAttachment"
            or file.get("isInline") is not False
            or file.keys() & {"error", "@removed"}
            or not isinstance(identity, str)
            or len(identity) > MAX_METADATA_VALUE_BYTES
            or not re.fullmatch(MAIL_ID, identity)
            or identity in seen
            or not isinstance(name, str)
            or not name.lower().endswith((".txt", ".md", *FORMATS))
            or not isinstance(mime, str)
            or mime.partition(";")[0].strip().lower() in _ENCRYPTED
            or not isinstance(file.get("lastModifiedDateTime"), str | None)
            or type(file.get("size")) is not int
            or file["size"] <= 0
        ):
            continue
        seen.add(identity)
        yield file


def _download(api, path: str, file: dict, budget: int) -> bytes | None:
    if file["size"] > budget:
        return None
    try:
        detail = api.get(path + "/" + quote(file["id"], safe=""), params=None)
    except ValueError as error:
        if str(error) == "response_limit":
            return None
        raise
    fields = ("@odata.type", *_FIELDS)
    if (
        not isinstance(detail, dict)
        or detail.keys() & {"error", "@removed"}
        or any(detail.get(key) != file.get(key) for key in fields)
        or not isinstance(encoded := detail.get("contentBytes"), str)
        or len(encoded) % 4
    ):
        return None
    # Graph's size is a listing hint. Check the actual length before decoding.
    padding = int(encoded.endswith("=")) + int(encoded.endswith("=="))
    if len(encoded) // 4 * 3 - padding > budget:
        return None
    try:
        return base64.b64decode(encoded, validate=True)
    except ValueError:
        return None


def _sections(identity: str, name: str, text: str) -> Iterator[Section]:
    # The reader returns record text. Repeat the location across 16 KiB records.
    header = f"Attachment {identity} · {_fit(name)}\n"
    room = 16_384 - len(header.encode())
    remaining = memoryview(text.encode())
    index = 0
    while remaining:
        body, used = codecs.utf_8_decode(remaining[:room])
        if used < len(remaining) and (word := re.search(r"\s(\S+)\Z", body)):
            used -= len(word[1].encode())
            body = body[: word.start(1)]
        location = Location(kind="attachment", label=identity, index=index)
        yield Section(text=header + body, location=location)
        remaining = remaining[used:]
        index += 1


def attach(api, folder: str, item: dict, row: Upsert, limit: int) -> Upsert:
    parent = folder + "/messages/" + quote(item["id"], safe="")
    path = parent + "/attachments"
    budget = min(limit, MAX_RESPONSE)
    remaining = limit - len(row.sections[0].text.encode())
    sections = list(row.sections)
    digest = hashlib.sha256(row.source_revision.encode())
    for file in sorted(_listed(api, path), key=lambda f: f["id"]):
        if remaining <= 0 or budget <= 0:
            break
        data = _download(api, path, file, budget)
        if not data:
            continue
        budget -= len(data)
        name = file["name"]
        if name.lower().endswith(FORMATS):
            try:
                text = file_text(name, data, remaining)
            except (ValueError, OSError) as error:
                raise RuntimeError("document_worker_failed") from error
        else:
            try:
                text = data.decode("utf-8-sig")
            except UnicodeDecodeError:
                continue
        if not text.strip() or "\0" in text or len(text.encode()) > remaining:
            continue
        parts = list(_sections(file["id"], name, text))
        size = sum(len(part.text.encode()) for part in parts)
        if size > remaining:
            continue
        remaining -= size
        sections.extend(parts)
        digest.update(json.dumps([file.get(key) for key in _FIELDS]).encode())
        digest.update(hashlib.sha256(data).digest())
        for part in parts:
            digest.update(hashlib.sha256(part.text.encode()).digest())

    # A message can move or change while we read its files.
    fields = "id,parentFolderId,changeKey"
    current = api.get(parent, params={"$select": fields})
    if (
        not isinstance(current, dict)
        or current.keys() & {"error", "@removed"}
        or any(current.get(key) != item[key] for key in fields.split(","))
    ):
        raise ItemError
    if len(sections) == len(row.sections):
        return row
    return replace(row, sections=sections, source_revision=digest.hexdigest())
