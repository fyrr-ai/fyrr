"""Direct files in one OneDrive folder."""

import re
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from functools import partial
from urllib.parse import urlsplit

from .. import _http
from .._delegated import CheckpointedFiles
from .._files import FORMATS, require_documents
from .._graph import pages
from .._graph_access import GraphSnapshot, TokenSettings
from .._snapshot import File
from ..connector import ScopeT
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


def _read(api, path, retry, size, limit, *, anonymous=None):
    """The bytes of a file listed with `size`, or None when they are over `limit`."""
    if anonymous is None:
        opened = api.response("GET", path, retry)
    else:
        api.pages += 1
        if api.pages > _http.MAX_PAGES:
            raise ValueError("invalid_page")
        opened = _http.response(anonymous, "GET", path)
    with opened as response:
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
        if anonymous is not None or response.status_code != 302:
            return _http.json_response(response, retry, ValueError, _http.MAX_RESPONSE)
        location = response.headers.get("Location", "")
    if not _DOWNLOAD.fullmatch(location):
        raise ValueError("invalid_download_redirect")
    # Never send Graph credentials, cookies or .netrc credentials to a signed URL.
    with _http.session() as anonymous:
        anonymous.auth = lambda request: request
        return _read(api, location, retry, size, limit, anonymous=anonymous)


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _fetch(api, path, size, limit, *, _retry):
    return _read(api, path, _retry, size, limit)


def _confirm(api, path: str, scope: Scope, file: _File) -> None:
    # The item ID survives moves. Recheck its parent and version after download.
    if _file(api.get(path, params=_FIELDS), scope) != file:
        raise ValueError("onedrive_file_changed")


class _GraphFile(File):
    def download(self, limit: int) -> bytes | None:
        # Even a file that cannot be downloaded needs its metadata confirmed.
        return self.read()


def _download(api, path: str, scope: Scope, file: _File, limit: int) -> bytes | None:
    # SharePoint can rewrite a file on download, so its bytes need not match its size.
    data = None
    if not file.malware and file.size <= limit:
        data = _fetch(api, f"{path}/content", file.size, limit)
    _confirm(api, path, scope, file)
    return data


class GraphFiles(GraphSnapshot[ScopeT], CheckpointedFiles[TokenSettings, ScopeT]):
    def _folder_files(self, api, scope: Scope, site: str | None = None) -> Iterator[File]:
        base = f"/v1.0/drives/{scope.drive_id}/items"
        limit = min(_http.MAX_RESPONSE, self.context.limits.document_max_bytes)
        prefix = f"sharepoint:{site}:file" if site else "onedrive"
        self._listed(0)
        for item in pages(api, f"{base}/{scope.folder_id}/children", params=_FIELDS):
            self._listed(1)
            file = _file(item, scope)
            if file is None:
                continue
            path = f"{base}/{file.identity}"
            yield _GraphFile(
                root_id=f"{prefix}:{scope.drive_id}:{file.identity}",
                source_type="sharepoint-file" if site else "onedrive-file",
                source_uri=file.url,
                title=file.name,
                project=site or scope.folder_id,
                updated_at=file.updated,
                version=file.etag,
                size=None if file.malware else file.size,
                read=partial(_download, api, path, scope, file, limit),
            )


class OneDrive(GraphFiles[Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[File]:
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        with self._session(self._client()) as api:
            yield from self._folder_files(api, scope)
