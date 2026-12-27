"""Read bounded file attachments under the listed message's Graph identity."""

import base64
import hashlib
import json
import re
from collections.abc import Callable, Iterator
from dataclasses import replace
from itertools import islice
from urllib.parse import quote

from .._files import FORMATS
from .._graph import pages
from .._http import MAX_RESPONSE
from .._item_scan import ItemError
from .._mail_attachments import extract
from ..arrow import Upsert
from ..validate import MAX_METADATA_VALUE_BYTES
from .config import MAIL_ID

_MAX_FILES = 8
_FIELDS = ("id", "name", "size", "isInline", "contentType", "lastModifiedDateTime")
_ENCRYPTED = {"application/pkcs7-mime", "application/x-pkcs7-mime", "application/pgp-encrypted"}


def _listed(api, path: str, incomplete: Callable[[], None] | None) -> Iterator[dict]:
    # Even empty pages count against the request budget.
    count = 0

    def get_page(target, *, params):
        nonlocal count
        count += 1
        data = api.get(target, params=params)
        if (
            isinstance(data, dict)
            and "error" not in data
            and ("value" not in data or data.get("@odata.nextLink", "") is None)
        ):
            raise ItemError
        if count == _MAX_FILES and isinstance(data, dict):
            data.pop("@odata.nextLink", None)
        return data

    params = {"$select": ",".join(_FIELDS), "$top": str(_MAX_FILES)}
    listing = pages(api, path, params=params, get_page=get_page)
    seen = set()
    for file in islice(listing, _MAX_FILES):
        identity, name = file.get("id"), file.get("name")
        mime = file.get("contentType") or ""
        if incomplete and (not file.get("@odata.type") or file.keys() & {"error", "@removed"}):
            incomplete()
            continue
        if (
            file.get("@odata.type") != "#microsoft.graph.fileAttachment"
            or file.get("isInline") is True
            or (isinstance(name, str) and not name.lower().endswith((".txt", ".md", *FORMATS)))
            or (isinstance(mime, str) and mime.partition(";")[0].strip().lower() in _ENCRYPTED)
            or file.get("size") == 0
        ):
            continue
        if (
            file.get("isInline") is not False
            or file.keys() & {"error", "@removed"}
            or not isinstance(identity, str)
            or len(identity) > MAX_METADATA_VALUE_BYTES
            or not re.fullmatch(MAIL_ID, identity)
            or identity in seen
            or not isinstance(name, str)
            or not isinstance(mime, str)
            or not isinstance(file.get("lastModifiedDateTime"), str | None)
            or type(file.get("size")) is not int
            or file["size"] <= 0
        ):
            if incomplete:
                incomplete()
            continue
        seen.add(identity)
        yield file


def _download(
    api, path: str, file: dict, budget: int, incomplete: Callable[[], None] | None
) -> bytes | None:
    if file["size"] > budget:
        return None
    try:
        detail = api.get(path + "/" + quote(file["id"], safe=""), params=None)
    except ValueError as error:
        if str(error) == "response_limit":
            return None
        if incomplete and str(error) == "response_invalid":
            incomplete()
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
        if incomplete:
            incomplete()
        return None
    # Graph's size is a listing hint. Check the actual length before decoding.
    padding = int(encoded.endswith("=")) + int(encoded.endswith("=="))
    size = len(encoded) // 4 * 3 - padding
    if incomplete and size != file["size"]:
        incomplete()
        return None
    if size > budget:
        return None
    try:
        return base64.b64decode(encoded, validate=True)
    except ValueError:
        if incomplete:
            incomplete()
        return None


def attach(
    api,
    folder: str,
    item: dict,
    row: Upsert,
    limit: int,
    *,
    incomplete: Callable[[], None] | None = None,
) -> Upsert:
    parent = folder + "/messages/" + quote(item["id"], safe="")
    path = parent + "/attachments"
    budget = min(limit, MAX_RESPONSE)
    remaining = limit - len(row.sections[0].text.encode())
    sections = list(row.sections)
    digest = hashlib.sha256(row.source_revision.encode())
    for file in sorted(_listed(api, path, incomplete), key=lambda f: f["id"]):
        if remaining <= 0 or budget <= 0:
            break
        data = _download(api, path, file, budget, incomplete)
        if not data:
            continue
        budget -= len(data)
        name = file["name"]
        parts = extract(file["id"], name, data, remaining)
        if not parts:
            continue
        remaining -= sum(len(part.text.encode()) for part in parts)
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
