"""Direct files in one OneDrive folder."""

import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import datetime
from functools import partial
from urllib.parse import unquote, urlsplit

from .. import _http
from .._delegated import _PREFIX, CheckpointedFiles
from .._file_scan import _MAX_RETRIES, BlockedFile, FileScan
from .._files import FORMATS, require_documents
from .._graph import pages
from .._graph_access import GraphSnapshot, TokenSettings
from .._item_scan import ItemError
from .._snapshot import Document, File
from ..arrow import Upsert, _instant
from ..connector import ContentBatch, ContentBatcher, ScopeT
from ..validate import MAX_URI_BYTES, check_text
from .config import GRAPH_ID, Scope, Settings, canonical_drive_id

_DOWNLOAD = re.compile(
    r"https://(?:(?:[a-zA-Z0-9-]+\.)+(?:sharepoint\.com|files\.1drv\.com)"
    r"|my\.microsoftpersonalcontent\.com)/[^#\\\s]+"
)
_FIELDS = {
    "$select": "id,name,file,folder,package,remoteItem,deleted,parentReference,"
    "size,eTag,webUrl,lastModifiedDateTime,malware"
}


def _check_download(location: str) -> None:
    if (
        not isinstance(location, str)
        or not _DOWNLOAD.fullmatch(location)
        or re.search(r"[\x00-\x1f\x7f-\x9f]|%(?![0-9a-fA-F]{2})", location)
    ):
        raise ItemError("invalid_download_redirect")
    path = unquote(urlsplit(location).path)
    if re.search(r"[\\\x00-\x1f\x7f]", path) or set(path.split("/")) & {".", ".."}:
        raise ItemError("invalid_download_redirect")


@dataclass(frozen=True)
class _File:
    identity: str
    name: str
    size: int
    etag: str
    url: str
    updated: datetime
    malware: bool


def _identity(item, scope: Scope) -> str | None:
    if isinstance(item, dict):
        for facet in ("remoteItem", "deleted", "folder", "package"):
            if isinstance(item.get(facet), dict) and "error" not in item:
                return None
    match item:
        case {
            "id": str(identity),
            "parentReference": {"driveId": str(drive), "id": scope.folder_id},
        } if canonical_drive_id(drive) == scope.drive_id and re.fullmatch(GRAPH_ID, identity):
            return identity
    # Without a stable root in the requested folder the listing cannot prove absence.
    raise ItemError("onedrive_item_invalid")


def _file(item, scope: Scope, identity: str) -> _File | None:
    name = item.get("name")
    if (
        "error" in item
        or any(item.get(k) is not None for k in ("remoteItem", "deleted", "folder", "package"))
        or not isinstance(item.get("file"), dict)
        or not isinstance(name, str)
        or not name
        or name.strip() != name
        or re.search(r'[\x00-\x1f\x7f-\x9f\ud800-\udfff/\\:*?"<>|]', name)
        or re.search(r"%(?:2[fF]|5[cC])", name)
    ):
        raise ItemError("onedrive_item_invalid")
    if not (
        name.lower().endswith((".txt", ".md"))
        or (scope.include_documents and name.lower().endswith(FORMATS))
    ):
        return None
    if "@microsoft.graph.downloadUrl" in item:
        _check_download(item["@microsoft.graph.downloadUrl"])
    match item:
        case {
            "size": int(size),
            "eTag": str(etag),
            "webUrl": str(url),
            "lastModifiedDateTime": str(modified),
        } if not isinstance(size, bool) and size >= 0 and etag.strip():
            pass
        case _:
            raise ItemError("onedrive_metadata_invalid")
    try:
        check_text("webUrl", url, MAX_URI_BYTES)
        link = urlsplit(url)
        _ = link.port
        updated = datetime.fromisoformat(modified)
        if link.scheme != "https" or not link.hostname or link.username is not None:
            raise ValueError
        _instant("updated_at", updated)
    except ValueError:
        raise ItemError("onedrive_metadata_invalid") from None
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
                raise ItemError("onedrive_size_mismatch")
            return data
        if anonymous is not None and response.status_code == 401:
            raise ItemError("http_failure")
        if anonymous is not None or response.status_code != 302:
            return _http.json_response(response, retry, ValueError, _http.MAX_RESPONSE)
        location = response.headers.get("Location", "")
    _check_download(location)
    # Never send Graph credentials, cookies or .netrc credentials to a signed URL.
    with _http.session() as anonymous:
        anonymous.auth = lambda request: request
        return _read(api, location, retry, size, limit, anonymous=anonymous)


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _fetch(api, path, size, limit, *, _retry):
    return _read(api, path, _retry, size, limit)


def _confirm(api, path: str, scope: Scope, file: _File) -> None:
    # The item ID survives moves. Recheck its parent and version after download.
    item = api.get(path, params=_FIELDS)
    if _identity(item, scope) != file.identity or _file(item, scope, file.identity) != file:
        raise ItemError("onedrive_file_changed")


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


class GraphFiles(
    GraphSnapshot[ScopeT], FileScan[TokenSettings, ScopeT], CheckpointedFiles[TokenSettings, ScopeT]
):
    _item_statuses = FileScan._item_statuses | {400, 413, 422, 451}
    _failure: ValueError | None = None
    _accepted = False
    _resume: dict[str, str] | None = None

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        if cursor and cursor.startswith(_PREFIX):
            # A folder checkpoint already includes the failed reads in its prefix.
            self._retry, self._failed = set(), set()
            yield from CheckpointedFiles.content(self, cursor)
        else:
            # FileScan remembers failures under an already published stamp.
            yield from super().content(cursor)

    def _listed_change(self, doc, known, seen, *, listing=False) -> Upsert | None:
        root = doc.root_id
        prior = known.get(root, "")
        stamp = (
            prior.partition(":")[2] if isinstance(doc, File) and self._unchanged(doc, known) else ""
        )
        pending = stamp and stamp in getattr(self, "_retry", ())
        if stamp and (listing or (not self.context.full and not pending)):
            if pending and len(self._failed) < _MAX_RETRIES:
                self._failed.add(stamp)
            self._accepted = True
            return None
        if pending:
            self._retry.discard(stamp)
        if (
            not listing
            and not self.context.full
            and isinstance(doc, File)
            and doc.size == 0
            and root not in known
            and doc.title.lower().endswith((".txt", ".md"))
        ):
            seen.remove(root)
            return None
        retry = False
        try:
            change = self._document_change(doc)
        except ValueError as error:
            if not isinstance(doc, File) or not (
                isinstance(error, ItemError)
                or (
                    str(error) == "http_failure"
                    and getattr(error, "status", 0) in self._item_statuses
                    and not getattr(error, "transient", False)
                )
            ):
                raise
            self._failure = error.with_traceback(None)
            change = self._document_change(replace(doc, read=lambda: None))
            retry = True
        if change is None:
            seen.remove(root)
            if stamp:
                known[root] = ""
            return None
        if change.sections[0].text == "\0":
            if isinstance(doc, BlockedFile):
                self._failure = doc.error
            if stamp and len(self._failed) < _MAX_RETRIES:
                self._failed.add(stamp)
            extract = (
                doc.title.lower().endswith(FORMATS)
                and isinstance(doc, File)
                and doc.size is not None
                and doc.size <= min(_http.MAX_RESPONSE, self.context.limits.document_max_bytes)
            )
            if not listing and not self.context.full and (retry or extract):
                # Checkpoint like a writer refusal. Resume past the failed read
                # on interruption, but retry it after the walk completes.
                return replace(
                    change, source_revision=change.source_revision.replace("invalid:", "retry:")
                )
        elif not self._accepted:
            batcher = ContentBatcher(self.context.limits)
            row = batcher.encode(change)
            self._accepted = not batcher.oversized(row) and self._fits_preparation(row, known)
        return change if change.source_revision != prior else None

    def _blocks(self, known, seen, saved, missing=None):
        if missing is None:
            self._accepted, self._failure = False, None
        # A resumed prefix can contain the only readable file in the folder.
        self._resume = known if self._position else None
        for result in super()._blocks(known, seen, saved, missing):
            if isinstance(result, tuple):
                row, added = result
                if row.source_revision.startswith("retry:"):
                    result = (
                        replace(
                            row, source_revision=row.source_revision.replace("retry:", "invalid:")
                        ),
                        added,
                    )
            yield result
        self._resume = None
        if missing is None and seen and not self._accepted:
            raise self._failure or ValueError("no_readable_items")

    def _changes(self, revisions, seen, *, listing: bool, indexed_only: bool) -> Iterator[Upsert]:
        # Full reads and reconcile can include SharePoint pages alongside files.
        self._accepted, self._failure = False, None
        for doc in self._scan(seen):
            if listing and isinstance(doc, Document):
                self._accepted = self._accepted or self._readable(doc)
                continue
            known = revisions()
            if indexed_only and self._accepted and doc.root_id not in known:
                continue
            if change := self._listed_change(doc, known, seen, listing=listing):
                yield change
        if seen and not self._accepted:
            raise self._failure or ValueError("no_readable_items")

    def _folder_files(self, api, scope: Scope, site: str | None = None) -> Iterator[File]:
        base = f"/v1.0/drives/{scope.drive_id}/items"
        limit = min(_http.MAX_RESPONSE, self.context.limits.document_max_bytes)
        prefix = f"sharepoint:{site}:file" if site else "onedrive"
        kind = "sharepoint-file" if site else "onedrive-file"
        self._listed(0)
        for item in pages(api, f"{base}/{scope.folder_id}/children", params=_FIELDS):
            self._listed(1)
            identity = _identity(item, scope)
            if identity is None:
                continue
            root = f"{prefix}:{scope.drive_id}:{identity}"
            try:
                file = _file(item, scope, identity)
            except ItemError as error:
                yield BlockedFile(root, kind, error)
                continue
            if file is None:
                continue
            path = f"{base}/{file.identity}"
            doc = _GraphFile(
                root_id=root,
                source_type=kind,
                source_uri=file.url,
                title=file.name,
                project=site or scope.folder_id,
                updated_at=file.updated,
                version=file.etag,
                size=None if file.malware else file.size,
                read=partial(_download, api, path, scope, file, limit),
            )
            if self._resume and not self._accepted and self._unchanged(doc, self._resume):
                self._accepted = True
            yield doc


class OneDrive(GraphFiles[Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[File]:
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        with self._session(self._client()) as api:
            yield from self._folder_files(api, scope)
