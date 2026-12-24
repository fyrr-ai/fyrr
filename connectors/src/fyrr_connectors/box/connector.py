"""Direct files in one Box folder."""

import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import datetime

from .. import _http
from .._delegated import DelegatedSnapshot
from .._files import FORMATS, file_text, require_documents
from .._http import MAX_RESPONSE, entries
from .._snapshot import Document
from .._snapshot_http import client
from ..arrow import Upsert
from .config import Scope, Settings


def _files(client, folder: str, scope: Scope, count) -> Iterator[dict]:
    params = {"usemarker": "true", "fields": "id,type,name,parent,file_version,size,modified_at"}
    seen: set[str] = set()
    listed: set[tuple[str, str]] = set()
    while True:
        page = client.get(f"/2.0/folders/{folder}/items", params=params)
        if (
            not isinstance(page, dict)
            or "offset" in page
            or "total_count" in page
            or page.keys() & {"error", "errors", "partial", "truncated"}
            or page.get("type") == "error"
        ):
            raise ValueError("box_page_invalid")
        items = entries(page.get("entries"), ValueError("box_page_invalid"))
        limit = page.get("limit", 1000)
        if type(limit) is not int or not 0 < limit <= 1000 or len(items) > limit:
            raise ValueError("box_page_invalid")
        count(len(items))
        for item in items:
            kind, identity = item.get("type"), item.get("id")
            if (
                kind not in ("file", "folder", "web_link")
                or not isinstance(identity, str)
                or not re.fullmatch("[1-9][0-9]*", identity)
                or (kind, identity) in listed
                or len(listed) >= _http.MAX_ENTRIES
            ):
                raise ValueError("box_item_invalid")
            listed.add((kind, identity))
        marker = page.get("next_marker")
        if "next_marker" not in page or marker == "":
            # Confirm an ambiguous end of listing against the entire folder.
            if "limit" not in page:
                raise ValueError("box_page_invalid")
            summary = client.get(
                f"/2.0/folders/{folder}/items", params={"limit": 1, "fields": "id"}
            )
            if (
                not isinstance(summary, dict)
                or summary.keys() & {"error", "errors", "partial", "truncated"}
                or summary.get("type") == "error"
                or type(summary.get("total_count")) is not int
                or summary["total_count"] != len(listed)
            ):
                raise ValueError("box_page_invalid")
            marker = None
        if marker is not None:
            if (
                not isinstance(marker, str)
                or marker != marker.strip()
                or len(marker) > 4096
                or marker in seen
            ):
                raise ValueError("box_marker_invalid")
            seen.add(marker)
            params["marker"] = marker
        for item in items:
            if item["type"] != "file":
                continue
            name = item.get("name")
            if not isinstance(name, str) or not name.strip() or "\0" in name:
                raise ValueError("box_item_invalid")
            if name.lower().endswith((".txt", ".md")) or (
                scope.include_documents and name.lower().endswith(FORMATS)
            ):
                yield item
        if marker is None:
            return


def _read(client, session, url, retry, *, redirect=False):
    client.pages += 1
    if client.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    with _http.response(session, "GET", url) as response:
        if response.status_code == 200:
            return _http.read_body(response, MAX_RESPONSE, ValueError("response_limit"))
        if not redirect or response.status_code != 302:
            return _http.json_response(response, retry, ValueError, MAX_RESPONSE)
        location = response.headers.get("Location", "")
    if not re.fullmatch(r"https://(?:[a-zA-Z0-9-]+\.)+boxcloud\.com/[^#\\\s]+", location):
        raise ValueError("invalid_download_redirect")
    # The signed URL gets neither the bearer nor cookies or .netrc credentials.
    with _http.session() as anonymous:
        anonymous.auth = lambda request: request
        return _read(client, anonymous, location, retry)


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _fetch(client, url, *, _retry):
    return _read(client, client.session, url, _retry, redirect=True)


@dataclass(frozen=True)
class _File(Document):
    version: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # Distinct Box versions can render to identical text and metadata.
        row = super().upsert(readers, limit)
        return replace(row, source_revision=f"{self.version}-{row.source_revision}")


def _document(client, folder: str, item: dict, limit: int) -> Document | None:
    try:
        identity = item["id"]
        version = item["file_version"]["id"]
        size = item["size"]
        updated = datetime.fromisoformat(item["modified_at"])
        if (
            item["parent"]["id"] != folder
            or not re.fullmatch("[1-9][0-9]{0,31}", version)
            or type(size) is not int
            or size < 0
            or updated.tzinfo is None
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ValueError("box_file_invalid") from None
    text = "\0"  # Quarantine oversized files and invalid UTF-8.
    if size <= limit:
        data = _fetch(client, f"{client.origin}/2.0/files/{identity}/content?version={version}")
        if len(data) != size:
            raise ValueError("box_size_mismatch")
        if item["name"].lower().endswith(FORMATS):
            text = file_text(item["name"], data, limit)
        else:
            try:
                text = data.decode("utf-8-sig")
            except UnicodeDecodeError:
                text = "\0"
        if not text.strip():
            return None
    return _File(
        version=version,
        root_id=f"box:{folder}:{identity}",
        source_type="box-file",
        source_uri=f"https://app.box.com/file/{identity}",
        title=item["name"],
        text=text,
        project=folder,
        updated_at=updated,
    )


class Box(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        settings = self.context.settings
        limit = min(MAX_RESPONSE, self.context.limits.document_max_bytes)
        with client(
            settings.api_endpoint, {"Authorization": f"Bearer {settings.access_token.reveal()}"}
        ) as api:
            for item in _files(api, scope.folder_id, scope, self._listed):
                if doc := _document(api, scope.folder_id, item, limit):
                    yield doc
