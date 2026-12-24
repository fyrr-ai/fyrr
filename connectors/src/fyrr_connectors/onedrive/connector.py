"""Direct files in one OneDrive folder."""

import hashlib
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import datetime
from urllib.parse import urlsplit

from .. import _http
from .._files import FORMATS, file_text, require_documents
from .._graph import pages
from .._graph_access import GraphSnapshot
from .._snapshot import Document
from .._snapshot_http import client
from ..arrow import Upsert
from .config import GRAPH_ID, Scope, Settings, canonical_drive_id

_DOWNLOAD = re.compile(
    r"https://(?:(?:[a-zA-Z0-9-]+\.)+(?:sharepoint\.com|files\.1drv\.com)"
    r"|my\.microsoftpersonalcontent\.com)/[^#\\\s]+"
)
_FIELDS = {
    "$select": "id,name,file,folder,package,remoteItem,deleted,parentReference,"
    "size,eTag,webUrl,lastModifiedDateTime,malware"
}


@dataclass(frozen=True)
class _File:
    identity: str
    name: str
    size: int
    etag: str
    url: str
    updated: datetime
    malware: bool


def _file(item, scope: Scope) -> _File | None:
    if not isinstance(item, dict) or "error" in item:
        raise ValueError("onedrive_item_invalid")
    for facet in ("remoteItem", "deleted", "folder", "package"):
        if isinstance(item.get(facet), dict):
            return None
        if item.get(facet) is not None:
            raise ValueError("onedrive_item_invalid")
    match item:
        case {
            "id": str(identity),
            "name": str(name),
            "file": dict(),
            "parentReference": {"driveId": str(drive), "id": scope.folder_id},
        } if (
            canonical_drive_id(drive) == scope.drive_id
            and re.fullmatch(GRAPH_ID, identity)
            and name.strip()
            and "\0" not in name
        ):
            pass
        case _:
            raise ValueError("onedrive_item_invalid")
    if not (
        name.lower().endswith((".txt", ".md"))
        or (scope.include_documents and name.lower().endswith(FORMATS))
    ):
        return None
    match item:
        case {
            "size": int(size),
            "eTag": str(etag),
            "webUrl": str(url),
            "lastModifiedDateTime": str(modified),
        } if not isinstance(size, bool) and size >= 0 and etag.strip():
            pass
        case _:
            raise ValueError("onedrive_metadata_invalid")
    try:
        link = urlsplit(url)
        updated = datetime.fromisoformat(modified)
        if link.scheme != "https" or not link.hostname or link.username is not None:
            raise ValueError
        if updated.tzinfo is None:
            raise ValueError
    except ValueError:
        raise ValueError("onedrive_metadata_invalid") from None
    # Graph marks an infected file with any non-null value, also an empty object.
    malware = item.get("malware") is not None
    return _File(identity, name, size, etag, url, updated, malware)


def _read(api, session, url, retry, size, limit, *, redirect=False):
    """The bytes of a file listed with `size`, or None when they are over `limit`."""
    api.pages += 1
    if api.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    with _http.response(session, "GET", url) as response:
        if response.status_code == 200:
            try:
                data = _http.read_body(response, limit, OverflowError())
            except OverflowError:
                return None
            headers = response.headers
            chunked = "chunked" in headers.get("Transfer-Encoding", "").lower()
            # Such a body ends where the connection does, so a cut one looks complete.
            if not chunked and "Content-Length" not in headers and len(data) != size:
                raise ValueError("onedrive_size_mismatch")
            return data
        if not redirect or response.status_code != 302:
            return _http.json_response(response, retry, ValueError, _http.MAX_RESPONSE)
        location = response.headers.get("Location", "")
    if not _DOWNLOAD.fullmatch(location):
        raise ValueError("invalid_download_redirect")
    # Never send Graph credentials, cookies or .netrc credentials to a signed URL.
    with _http.session() as anonymous:
        anonymous.auth = lambda request: request
        return _read(api, anonymous, location, retry, size, limit)


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _fetch(api, path, size, limit, *, _retry):
    return _read(api, api.session, api.origin + path, _retry, size, limit, redirect=True)


@dataclass(frozen=True)
class _Document(Document):
    etag: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        row = super().upsert(readers, limit)
        # A new eTag needs fresh proof even if the extracted text hasn't changed.
        revision = hashlib.sha256((row.source_revision + self.etag).encode()).hexdigest()
        return replace(row, source_revision=revision)


def folder_files(api, scope: Scope, document_limit: int, listed) -> Iterator[tuple[_File, str]]:
    """Read direct children and recheck membership after each download."""
    base = f"/v1.0/drives/{scope.drive_id}/items"
    limit = min(_http.MAX_RESPONSE, document_limit)
    listed(0)
    for item in pages(api, f"{base}/{scope.folder_id}/children", params=_FIELDS):
        listed(1)
        file = _file(item, scope)
        if file is None:
            continue
        path = f"{base}/{file.identity}"
        text = "\0"  # Quarantine infected and oversized files and invalid UTF-8.
        # SharePoint can rewrite a file on download, so its bytes need not match its size.
        # Microsoft can refuse the download of a file it marked as malware.
        data = None
        if not file.malware and file.size <= limit:
            data = _fetch(api, f"{path}/content", file.size, limit)
        if data is not None:
            if file.name.lower().endswith(FORMATS):
                text = file_text(file.name, data, limit)
            else:
                try:
                    text = data.decode("utf-8-sig")
                except UnicodeDecodeError:
                    text = "\0"
        # The item ID survives moves. Recheck its parent and version after download.
        current = api.get(path, params=_FIELDS)
        if _file(current, scope) != file:
            raise ValueError("onedrive_file_changed")
        if text.strip():
            yield file, text


class OneDrive(GraphSnapshot[Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        settings = self.context.settings
        with client(settings.api_endpoint, settings.headers()) as api:
            limit = self.context.limits.document_max_bytes
            for file, text in folder_files(api, scope, limit, self._listed):
                yield _Document(
                    etag=file.etag,
                    root_id=f"onedrive:{scope.drive_id}:{file.identity}",
                    source_type="onedrive-file",
                    source_uri=file.url,
                    title=file.name,
                    text=text,
                    project=scope.folder_id,
                    updated_at=file.updated,
                )
