"""Read the current OCR text and named metadata from Paperless-ngx API v10."""

import json
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import date
from functools import cache
from urllib.parse import parse_qsl, urlsplit

from .. import _http
from .._snapshot import MAX_KNOWN, Document, Snapshot
from .._snapshot_http import client
from ..arrow import Upsert
from ..connector import ListingBatch
from ..discord.connector import _reject_constant, _unique_keys
from ..validate import MAX_CONNECTOR_MAP_BYTES, MAX_URI_BYTES
from .config import Scope, Settings

_PAGE = 100


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _get(api, path, *, params=None, deletion=False, _retry):
    with api.response("GET", path, _retry, params=params) as response:
        if response.status_code != 200 and not (deletion and response.status_code == 404):
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE, quota=True)
        raw = _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit"))
        try:
            data = json.loads(
                raw.decode(), object_pairs_hook=_unique_keys, parse_constant=_reject_constant
            )
        except (ValueError, RecursionError):
            raise ValueError("response_invalid") from None
        # Authenticated Paperless replies carry X-Api-Version, including a
        # localized DRF Not Found. A proxy's 404 cannot prove absence.
        if deletion and (
            response.status_code != 404
            or not re.fullmatch(r"[1-9][0-9]+", response.headers.get("X-Api-Version", ""))
            or not isinstance(data, dict)
            or set(data) != {"detail"}
            or not isinstance(data["detail"], str)
            or not data["detail"].strip()
        ):
            raise ValueError("paperless_deletion_unverified")
        return data


def _link(value, endpoint, params, page):
    if page is None:
        return value is None
    if not isinstance(value, str) or not value.startswith(endpoint + "?") or "#" in value:
        return False
    expected = params if page == 1 else dict(params, page=str(page))
    return sorted(parse_qsl(urlsplit(value).query, keep_blank_values=True)) == sorted(
        expected.items()
    )


def _id(value):
    return type(value) is int and 0 < value < 2**63


def _text(value):
    if not isinstance(value, str) or "\0" in value or re.search(r"[\ud800-\udfff]", value):
        raise ValueError("paperless_document_invalid")
    return value


def _rows(api, resource):
    path = f"/api/{resource}/"
    params = {"page_size": str(_PAGE)}
    if resource == "documents":
        params.update(
            ordering="id", fields="id,title,content,created,correspondent,document_type,tags"
        )
    seen: set[int] = set()
    invalid = ValueError("paperless_page_invalid")
    count = None
    last = 0
    page = 1
    while True:
        data = _get(api, path, params=dict(params, page=str(page)))
        if not isinstance(data, dict) or type(data.get("count")) is not int:
            raise invalid
        if count is None:
            count = data["count"]
        rows = _http.entries(data.get("results"), invalid)
        more = count > len(seen) + _PAGE
        endpoint = api.origin + path
        previous = page - 1 if page > 1 else None
        if (
            data["count"] != count
            or not 0 <= count <= _http.MAX_ENTRIES
            or len(rows) != min(_PAGE, count - len(seen))
            or not _link(data.get("next", False), endpoint, params, page + 1 if more else None)
            or not _link(data.get("previous", False), endpoint, params, previous)
        ):
            raise invalid
        for row in rows:
            key = row.get("id")
            if not _id(key) or key in seen or (resource == "documents" and key <= last):
                raise invalid
            seen.add(key)
            last = key
            yield row
        if not more:
            return
        page += 1


@dataclass(frozen=True)
class _Scan(Document):
    fields: dict

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # The same fields form the searchable header covered by the revision.
        row = super().upsert(readers, limit)
        return replace(row, metadata=replace(row.metadata, connector_map=self.fields))


class Paperless(Snapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _blanks = 0

    def _without_text(self) -> int:
        return self._blanks

    def _client(self):
        settings = self.context.settings
        return client(
            settings.api_endpoint,
            {
                "Authorization": f"Token {settings.token.reveal()}",
                "Accept": "application/json; version=10",
            },
        )

    def documents(self) -> Iterator[Document]:
        invalid = ValueError("paperless_document_invalid")
        with self._client() as api:

            @cache
            def names(resource):
                result = {}
                for row in _rows(api, resource):
                    name = _text(row.get("name"))
                    if not name.strip():
                        raise invalid
                    result[row["id"]] = name
                return result

            def resolve(resource, key):
                if not _id(key) or key not in names(resource):
                    raise invalid
                return names(resource)[key]

            for row in _rows(api, "documents"):
                uri = f"{api.origin}/documents/{row['id']}/details"
                try:
                    title, text = _text(row["title"]), _text(row["content"])
                    day = row["created"]
                    tags = _http.entries(row["tags"], invalid, int)
                    correspondent, kind = row["correspondent"], row["document_type"]
                    if (
                        len(set(tags)) != len(tags)
                        or date.fromisoformat(day).isoformat() != day
                        or len(uri.encode()) > MAX_URI_BYTES
                    ):
                        raise invalid
                except (KeyError, TypeError, ValueError):
                    raise invalid from None
                fields = {
                    "correspondent": None
                    if correspondent is None
                    else resolve("correspondents", correspondent),
                    "document_type": None if kind is None else resolve("document_types", kind),
                    "tags": [resolve("tags", tag) for tag in sorted(tags)],
                    "date": day,
                }
                header = json.dumps(fields, ensure_ascii=False, separators=(",", ":"))
                if len(header.encode()) > MAX_CONNECTOR_MAP_BYTES:
                    raise invalid
                if not text.strip() and self._first_walk is None:
                    self._blanks += 1
                yield _Scan(
                    root_id=f"paperless-ngx:{row['id']}",
                    source_type="paperless-ngx",
                    source_uri=uri,
                    title=title.strip() or f"Document {row['id']}",
                    text=header + "\n\n" + text,
                    fields=fields,
                )

    def _confirm(self, missing):
        if not missing:
            return
        with self._client() as api:
            for root in missing:
                match = re.fullmatch(r"paperless-ngx:([1-9][0-9]{0,18})", root)
                if not match or not _id(int(match[1])):
                    raise ValueError("paperless_deletion_unverified")
                _get(api, f"/api/documents/{match[1]}/", deletion=True)

    def _deletable(self, missing: set[str]) -> Iterator[str]:
        gone = list(super()._deletable(missing))
        self._confirm(gone)
        yield from gone

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        roots = self._roots({}) | self._roots({})
        known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        self._confirm(known.keys() - roots)
        yield from self.listing_batches(cursor, sorted(roots), lambda: True)
