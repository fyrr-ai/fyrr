"""Files in a OneDrive folder or tree."""

import re
from collections import Counter, deque
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from functools import partial
from time import monotonic
from typing import Self
from urllib.parse import unquote, urlsplit
from uuid import uuid4

from .. import _http
from .._delegated import _PREFIX, CheckpointedFiles
from .._file_scan import BlockedFile, FileScan
from .._files import FORMATS, HTML, TEXT, require_documents
from .._graph import pages
from .._graph_access import GraphSnapshot, TokenSettings
from .._item_scan import ItemError
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document, File, Grant
from ..arrow import Upsert, _instant, document_changes
from ..config import ConfigError
from ..connector import ContentBatch, ContentBatcher, ScopeT
from ..validate import MAX_CURSOR_BYTES, MAX_ID_BYTES, MAX_URI_BYTES, check_text
from .config import GRAPH_ID, Drive, Scope, Settings, canonical_drive_id

MAX_DEPTH = 100
_ITEM_STATUSES = FileScan._item_statuses | {400, 413, 422, 451}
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
    parent: str
    name: str
    size: int
    etag: str
    url: str
    updated: datetime
    malware: bool


def _identity(item, scope: Drive, folder: str) -> str | None:
    if isinstance(item, dict):
        if "error" not in item and any(
            isinstance(item.get(k), dict) for k in ("remoteItem", "deleted", "package")
        ):
            return None
        if isinstance(item.get("folder"), dict):
            if item.get("file") is not None or (scope.include_subfolders and "error" in item):
                raise ItemError("onedrive_item_invalid")
            if not scope.include_subfolders and "error" not in item:
                return None
    match item:
        case {
            "id": str(identity),
            "parentReference": {"driveId": str(drive), "id": str(parent)},
        } if (
            parent == folder
            and canonical_drive_id(drive) == scope.drive_id
            and re.fullmatch(GRAPH_ID, identity)
        ):
            return identity
    # Without a stable root in the requested folder the listing cannot prove absence.
    raise ItemError("onedrive_item_invalid")


def _child_count(folder: dict) -> int | None:
    count = folder.get("childCount")
    if count is not None and (type(count) is not int or count < 0):
        raise ValueError("graph_response_invalid")
    return count


def _drive_root(api, scope: Drive) -> tuple[str, int | None]:
    # Resolve the alias once so parent checks use the actual driveItem ID.
    info = api.get(
        f"/v1.0/drives/{scope.drive_id}/root",
        params={"$select": "id,root,folder,parentReference,file,remoteItem,deleted,package"},
    )
    if (
        not isinstance(info, dict)
        or "error" in info
        or not isinstance(info.get("root"), dict)
        or not isinstance(info.get("folder"), dict)
        or any(info.get(k) is not None for k in ("file", "remoteItem", "deleted", "package"))
        or not isinstance(root := info.get("id"), str)
        or not re.fullmatch(GRAPH_ID, root)
        or root.lower() == "root"
    ):
        raise ValueError("onedrive_item_invalid")
    if (parent := info.get("parentReference")) is not None and (
        not isinstance(parent, dict)
        or not isinstance(drive := parent.get("driveId"), str)
        or canonical_drive_id(drive) != scope.drive_id
    ):
        raise ValueError("onedrive_item_invalid")
    return root, _child_count(info["folder"])


def delta_items(api, scope: Drive, *, walk=None) -> dict[str, dict]:
    """The last state of each live file in one complete library enumeration."""
    files: dict[str, dict] = {}
    path = f"/v1.0/drives/{scope.drive_id}/root/delta"
    entries = (
        pages(api, path, params=_FIELDS, entry_limit_error=ValueError("document_limit"))
        if walk is None
        else walk(path)
    )
    for item in entries:
        identity = item.get("id")
        if "error" in item or not isinstance(identity, str) or not re.fullmatch(GRAPH_ID, identity):
            raise ValueError("onedrive_item_invalid")
        # A move, replacement or deletion can repeat an ID across pages.
        files.pop(identity, None)
        if any(isinstance(item.get(k), dict) for k in ("deleted", "remoteItem", "package")):
            continue
        if isinstance(item.get("folder"), dict) and item.get("file") is None:
            continue
        parent = item.get("parentReference")
        if (
            not isinstance(item.get("file"), dict)
            or not isinstance(parent, dict)
            or not isinstance(folder := parent.get("id"), str)
            or not re.fullmatch(GRAPH_ID, folder)
            or _identity(item, scope, folder) != identity
        ):
            raise ValueError("onedrive_item_invalid")
        files[identity] = item
    return files


def _file(item, scope: Drive, identity: str) -> _File | None:
    name = item.get("name")
    if (
        "error" in item
        or any(item.get(k) is not None for k in ("remoteItem", "deleted", "folder", "package"))
        or not isinstance(item.get("file"), dict)
        or not isinstance(name, str)
        or not name
    ):
        raise ItemError("onedrive_item_invalid")
    if not (
        name.lower().endswith(TEXT) or (scope.include_documents and name.lower().endswith(FORMATS))
    ):
        return None
    # Graph addresses the file by ID. A percent escape in a name is literal.
    if re.search(r"[\x00-\x1f\x7f-\x9f\ud800-\udfff/\\]", name):
        raise ItemError("onedrive_item_invalid")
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
    return _File(identity, item["parentReference"]["id"], name, size, etag, url, updated, malware)


def _read(api, path, retry, size, limit, *, anonymous=None):
    """The bytes of a file listed with `size`, or None when they are over `limit`."""
    if anonymous is None:
        opened = api.response("GET", path, retry)
    else:
        api.count_request()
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


def _confirm(api, path: str, scope: Drive, file: _File) -> None:
    # The item ID survives moves. Recheck its parent and version after download.
    item = api.get(path, params=_FIELDS)
    if (
        _identity(item, scope, file.parent) != file.identity
        or _file(item, scope, file.identity) != file
    ):
        raise ItemError("onedrive_file_changed")


class _GraphFile(File):
    @property
    def empty_text_file(self) -> bool:
        return self.size == 0 and self.title.lower().endswith(TEXT)

    def download(self, limit: int) -> bytes | None:
        # Even a file that cannot be downloaded needs its metadata confirmed.
        return self.read()


def _denied(error: ValueError) -> bool:
    return getattr(error, "status", None) in (403, 404) and not getattr(error, "transient", False)


def _item_failure(error: ValueError) -> bool:
    if getattr(error, "transient", False):
        return False
    return isinstance(error, ItemError) or (
        str(error) == "http_failure" and getattr(error, "status", 0) in _ITEM_STATUSES
    )


def _download(
    api, path: str, scope: Drive, file: _File, limit: int, unavailable: Callable[[], None] | None
) -> bytes | None:
    # SharePoint can rewrite a file on download, so its bytes need not match its size.
    data = None
    try:
        if not file.malware and file.size <= limit:
            data = _fetch(api, f"{path}/content", file.size, limit)
        _confirm(api, path, scope, file)
    except ValueError as error:
        if unavailable is not None and _item_failure(error):
            unavailable()
            return None
        raise
    return data


class GraphFiles(
    GraphSnapshot[ScopeT], FileScan[TokenSettings, ScopeT], CheckpointedFiles[TokenSettings, ScopeT]
):
    _scan_failures = CheckpointedFiles._scan_failures | {"onedrive_tree_limit"}
    _parents: dict[str, set[str]] | None = None
    _personal: dict[str, set[str]] | None = None
    _unavailable: Callable[[str], None] | None = None
    _failure: ValueError | None = None
    _accepted = False
    _resume: dict[str, str] | None = None
    _empty_text: set[str] | None = None

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        # Keep FileScan's failed stamps on every batch, including a partial
        # flush before an error. A grouped checkpoint alone cannot distinguish
        # a failed full read from an unchanged published file.
        pending = ""
        if cursor and ":" in cursor and not cursor.startswith(_PREFIX):
            pending, _, checkpoint = cursor.partition(":")[2].partition(":")
            cursor = checkpoint or None
        self._start_retries(pending)

        def save(stamps: str) -> str:
            if not stamps:
                return cursor or uuid4().hex
            saved = uuid4().hex + ":" + stamps
            if (
                cursor
                and cursor.startswith(_PREFIX)
                and len(saved) + 1 + len(cursor) <= MAX_CURSOR_BYTES
            ):
                return saved + ":" + cursor
            return saved

        saved = self._retry_list()
        try:
            for batch in CheckpointedFiles.content(self, cursor):
                cursor = batch.cursor
                saved = self._retry_list()
                yield replace(batch, cursor=save(saved))
        except ValueError as error:
            # A full or timed batch can cover the entire unreadable folder.
            # Retry it from the start instead of resuming past the last failure.
            if error is self._failure and cursor and cursor.startswith(_PREFIX):
                cursor = None
                yield ContentBatch(changes=document_changes([]), cursor=save(saved))
            raise
        # Only a complete walk can retire retries for files no longer listed.
        final = self._retry_list(complete=True)
        if saved != final:
            yield ContentBatch(changes=document_changes([]), cursor=save(final))

    def _listed_change(self, doc, known, seen, *, listing=False) -> Upsert | None:
        root = doc.root_id
        prior = known.get(root, "")
        stamp = (
            prior.partition(":")[2] if isinstance(doc, File) and self._unchanged(doc, known) else ""
        )
        pending = stamp and stamp in getattr(self, "_retry", ())
        confirming = pending and root in self._blank_retries
        if confirming:
            listing = False
        if stamp and listing and (pending or stamp in getattr(self, "_failed", ())):
            self._failed[stamp] = None
            return None
        if stamp and (listing or (not self.context.full and not pending)):
            self._accepted = True
            return None
        if (
            not listing
            and not self.context.full
            and isinstance(doc, _GraphFile)
            and doc.empty_text_file
            and root not in known
        ):
            seen.remove(root)
            return None
        retry = False
        try:
            change = self._document_change(doc, published=prior, listing=listing)
        except ValueError as error:
            if not isinstance(doc, File) or not _item_failure(error):
                raise
            self._failure = error.with_traceback(None)
            change = self._document_change(replace(doc, read=lambda: None))
            retry = True
        if change is None:
            self._accepted = True
            if pending and self._empty_text is not None:
                # Keep the file in the checkpoint until confirmation. A blank
                # bit would skip a replacement under this same stamp on replay.
                self._blank_retries.add(root)
            else:
                seen.remove(root)
            return None
        if pending:
            self._retry.discard(stamp)
            self._failed.pop(stamp, None)
            if confirming and change.source_revision != prior:
                self._failed[stamp] = None
        if change.sections[0].text == "\0":
            if isinstance(doc, BlockedFile):
                self._failure = doc.error
            if stamp:
                self._failed[stamp] = None
            extract = (
                doc.title.lower().endswith(FORMATS + HTML)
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
        empty_text: set[str] = set()
        if missing is None:
            self._accepted, self._failure = False, None
            self._empty_text = empty_text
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
        self._empty_text = None
        if missing is None:
            seen.difference_update(self._blank_retries)
        if missing is None and seen and not self._accepted:
            # A checkpoint can prove blank text, but a zero-byte text file
            # can enter the same checkpoint from its listing alone.
            if self._without_text() > len(empty_text - seen):
                return
            self._failure = self._failure or ValueError("no_readable_items")
            raise self._failure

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

    def access(self) -> dict[str, Grant]:
        unavailable: set[str] = set()
        self._unavailable = unavailable.add
        try:
            grants = super().access()
        finally:
            self._unavailable = None
        for root in unavailable:
            grants.pop(root, None)
        return grants

    def _check_primary(self, root: str) -> None:
        # Check each failed download once, outside the profile's error handler
        # and before the primary session closes. Legacy reads already ran.
        if self._primary_reads and root in self._primary_reads and root not in self._verified:
            self._verified.add(root)
            if self._verify_files:
                return
            read = self._primary_reads[root]

            def check(exc_type, *_):
                if exc_type is None:
                    read()

            assert self._primary is not None
            self._primary.push(check)

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        delegate._personal = self._parents
        delegate._unavailable = self._check_primary
        return delegate

    def _children(self, api, base: str, scope: Drive, folder: str) -> Iterator[tuple[dict, str]]:
        limit = ValueError("onedrive_tree_limit" if scope.include_subfolders else "document_limit")
        for item in pages(
            api, f"{base}/{folder}/children", params=_FIELDS, entry_limit_error=limit
        ):
            self._listed(1)
            if scope.include_subfolders and (self._entries or 0) > _http.MAX_ENTRIES:
                raise limit
            identity = _identity(item, scope, folder)
            if identity is not None:
                yield item, identity

    def _walk_files(self, api, base: str, scope: Drive) -> Iterator[tuple[dict, str]]:
        self._listed(0)
        if self._personal is not None:
            # A profile can see a shared child without seeing its parent.
            # A refusal on a later page invalidates the entire folder.
            for folder, files in self._personal.items():
                try:
                    listed = [
                        (item, key)
                        for item, key in self._children(api, base, scope, folder)
                        if key in files
                    ]
                except ValueError as error:
                    if _denied(error):
                        continue
                    raise
                yield from listed
            return

        root, expected = (scope.folder_id, None) if scope.folder_id else _drive_root(api, scope)
        if not scope.include_subfolders:
            yield from self._children(api, base, scope, root)
            return
        pending = deque([(root, 0, expected)])
        folders = {root}
        parents: dict[str, str] = {}
        while pending:
            folder, depth, expected = pending.popleft()
            before = self._entries or 0
            for item, identity in self._children(api, base, scope, folder):
                if identity in folders or identity.lower() == "root":
                    raise ValueError("onedrive_item_invalid")
                if item.get("folder") is not None:
                    if (
                        identity in parents
                        or not isinstance(item["folder"], dict)
                        or any(
                            item.get(k) is not None for k in ("remoteItem", "deleted", "package")
                        )
                    ):
                        raise ValueError("onedrive_item_invalid")
                    folders.add(identity)
                    if depth >= MAX_DEPTH or len(folders) > _http.MAX_PAGES:
                        raise ValueError("onedrive_tree_limit")
                    pending.append((identity, depth + 1, _child_count(item["folder"])))
                    continue
                # A missing facet can hide an entire subtree, not just one file.
                if not isinstance(item.get("file"), dict):
                    raise ValueError("onedrive_item_invalid")
                if parents.get(identity) == folder:
                    raise ValueError("onedrive_item_invalid")
                # A move can list one file twice. Check readers at its last location.
                first = identity not in parents
                parents[identity] = folder
                if first:
                    yield item, identity
            count = (self._entries or 0) - before
            if expected is not None and count != expected:
                # The parent's count can predate an edit in this folder.
                info = api.get(f"{base}/{folder}", params={"$select": "id,folder"})
                if (
                    not isinstance(info, dict)
                    or "error" in info
                    or info.get("id") != folder
                    or not isinstance(info.get("folder"), dict)
                    or _child_count(info["folder"]) != count
                ):
                    raise ValueError("graph_response_invalid")
        if self._primary_reads is not None:
            self._parents = {}
            for identity, folder in parents.items():
                self._parents.setdefault(folder, set()).add(identity)

    def _folder_files(
        self,
        api,
        scope: Drive,
        site: str | None = None,
        *,
        items: dict[str, dict] | None = None,
        owner: str | None = None,
    ) -> Iterator[File]:
        base = f"/v1.0/drives/{scope.drive_id}/items"
        limit = min(_http.MAX_RESPONSE, self.context.limits.document_max_bytes)
        prefix = f"sharepoint:{site}:file" if site else "onedrive"
        if owner:
            prefix = f"onedrive:{owner}"
        kind = "sharepoint-file" if site else "onedrive-file"
        walk = (
            self._walk_files(api, base, scope)
            if items is None
            else ((item, key) for key, item in items.items())
        )
        for item, identity in walk:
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
                project=site or file.parent,
                updated_at=file.updated,
                version=file.etag,
                size=None if file.malware else file.size,
                read=partial(
                    _download,
                    api,
                    path,
                    scope,
                    file,
                    limit,
                    partial(self._unavailable, root) if self._unavailable else None,
                ),
            )
            if self._empty_text is not None and doc.empty_text_file:
                self._empty_text.add(root)
            if (
                self._resume
                and (self._retry or not self._accepted)
                and self._unchanged(doc, self._resume)
            ):
                stamp = self._resume[root].partition(":")[2]
                if stamp in self._retry:
                    self._failed[stamp] = None
                else:
                    self._accepted = True
            yield doc


def _owned_drive(api, uid: str, documents: bool) -> Drive:
    from ..outlook.team import _counted_pages

    invalid = ValueError("graph_response_invalid")
    path = f"/v1.0/users/{uid}/drives"
    params = {"$select": "id,driveType,owner,system"}
    found = None
    for drive in _counted_pages(api, path, params, invalid):
        if drive.keys() & {"error", "@removed"}:
            raise invalid
        if isinstance(drive.get("system"), dict) or drive.get("driveType") == "documentLibrary":
            continue
        if drive.get("system") is not None:
            raise invalid
        match drive:
            case {
                "driveType": "business",
                "id": str(key),
                "owner": {"user": {"id": str(owner)}},
            } if owner.lower() == uid and found is None:
                found = Drive.parse(
                    dict(drive_id=key, include_subfolders=True, include_documents=documents)
                )
            case _:
                raise invalid
    if not found:
        raise invalid
    return found


def _owner_id(root: str) -> str:
    return root.partition(":")[2].partition(":")[0]


def _raise_shared(error: ValueError) -> None:
    if (
        str(error) in ("request_limit", "document_limit", "graph_token_invalid")
        or getattr(error, "status", None) == 401
    ):
        raise error


class OneDrive(GraphFiles[Scope]):
    Settings = Settings
    Scope = Scope

    def __init__(self, context):
        team = bool(context.scope.group_id)
        if team and (not context.settings.app or context.permissions != "sync"):
            raise ConfigError("scope.group_id", "team drives require app and sync")
        super().__init__(context, team=team)

    @contextmanager
    def _group(self):
        group = self.context.scope.group_id
        if not group:
            yield
            return
        from ..outlook.team import _members

        with self._client() as api:
            members = _members(api, group)
            if members != _members(api, group):
                raise ValueError("outlook_group_changed")
            self._api = api
            self._owners = {uid: self._graph_reader(uid) for uid in sorted(members) if members[uid]}
            for uid in members.keys() - self._owners.keys():
                self._unread_parts[uid] = "unreadable"
            yield

    def content(self, cursor):
        with self._group():
            yield from super().content(cursor)

    def listing(self, cursor):
        with self._group():
            if self.context.scope.group_id and self.context.next_revisions is None:
                # Without indexed roots there is no way to fill in an unread drive.
                walked: dict[str, str] = {}
                roots = self._roots(walked) | self._roots(walked)
                yield from self.listing_batches(
                    cursor, sorted(roots), lambda: not self._unread_parts
                )
                return
            yield from super().listing(cursor)

    def _unread_reason(self, root: str) -> str | None:
        return self._unread_parts.get(_owner_id(root))

    def _confirmed_access(self):
        if not self.context.scope.group_id:
            return super()._confirmed_access()
        start = monotonic()
        self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        with self._group():
            # Check small drives first so a large one cannot crowd them out.
            pending = {root for root in self._known if _owner_id(root) in self._owners}
            sizes = Counter(map(_owner_id, pending))
            self._owners = {u: self._owners[u] for u in sorted(self._owners, key=sizes.__getitem__)}
            # Reserve half the requests for confirmation and two minutes of the
            # default ten-minute worker timeout for preparation and publication.
            limited: set[str] = set()
            halfway = (self._api.pages + _http.MAX_PAGES) // 2
            first = self._proof(pending, halfway, start + 240, limited)
            confirmed = self._proof(first, _http.MAX_PAGES, start + 480, limited)
            grants = {
                root: Grant(self._known[root], (self._owners[_owner_id(root)],))
                for root in confirmed
                if not self._unread_reason(root)
            }
            # A partial proof withholds only the unverified files. A failed
            # drive listing above withholds the entire drive.
            for uid in limited:
                self._unread_parts.setdefault(uid, "document_limit")
            return set(self._owners.values()), grants

    def _proof(self, pending: set[str], stop: int, deadline: float, limited: set[str]) -> set[str]:
        proven: set[str] = set()
        if not pending:
            return proven
        # Share a minute of retries across the pass so a failing drive
        # cannot spend the whole pass waiting while other owners are pending.
        budget = _http.CheckBudget(deadline, max(0, stop - self._api.pages), retry_seconds=60)
        token = _http.check_budget.set(budget)
        try:
            for doc in self._scan(set()):
                root = doc.root_id
                if root not in pending:
                    continue
                if self._api.pages >= stop or monotonic() >= deadline:
                    break
                if isinstance(doc, File) and self._unchanged(doc, self._known):
                    try:
                        data = doc.read()
                    except ItemError:
                        data = None
                    if (
                        data is not None
                        and doc.revision(data, (), self.context.limits) == self._known[root]
                    ):
                        proven.add(root)
                pending.remove(root)
            else:
                return proven
        except ValueError as error:
            if str(error) not in ("request_limit", "document_limit"):
                raise
        except (_http.CheckLimit, TimeoutError):
            pass
        finally:
            _http.check_budget.reset(token)
        limited.update(map(_owner_id, pending))
        return proven

    def _failed_drive(self, uid: str, error: ValueError) -> None:
        _raise_shared(error)
        self._unread_parts[uid] = "unreadable"

    @staticmethod
    def _read_file(doc: File) -> bytes | None:
        try:
            return doc.read()
        except ValueError as error:
            _raise_shared(error)
            # Keep the stable ID. GraphFiles checkpoints an ItemError for
            # retry even if this file's listing stamp does not change.
            raise ItemError(str(error)) from error

    def _team_files(self) -> Iterator[File]:
        from ..outlook.team import _counted_pages

        # Resolve all owners before reading files. Conflicting claims rule out both.
        drives: dict[str, tuple[str, Drive]] = {}
        for uid in self._owners:
            try:
                drive = _owned_drive(self._api, uid, self.context.scope.include_documents)
            except ValueError as error:
                self._failed_drive(uid, error)
                continue
            assert drive.drive_id
            if drive.drive_id in drives:
                other, _ = drives[drive.drive_id]
                self._unread_parts[other] = self._unread_parts[uid] = "unreadable"
            else:
                drives[drive.drive_id] = (uid, drive)

        total = 0

        def entries(path):
            nonlocal total
            for item in _counted_pages(
                self._api, path, _FIELDS, ValueError("graph_response_invalid")
            ):
                total += 1
                if total > _http.MAX_ENTRIES:
                    raise ValueError("document_limit")
                if "@removed" in item:
                    raise ValueError("onedrive_item_invalid")
                yield item

        for uid, drive in drives.values():
            if uid in self._unread_parts:
                continue
            try:
                items = delta_items(self._api, drive, walk=entries)
                if not items:
                    self._unread_parts[uid] = "unreadable"
                    continue
                for doc in self._folder_files(self._api, drive, items=items, owner=uid):
                    check_text("root_id", doc.root_id, MAX_ID_BYTES)
                    if isinstance(doc, BlockedFile):
                        yield doc
                    else:
                        yield replace(doc, read=partial(self._read_file, doc))
            except ValueError as error:
                self._failed_drive(uid, error)

    def documents(self) -> Iterator[File]:
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        if scope.group_id:
            yield from self._team_files()
            return
        with self._session(self._client()) as api:
            yield from self._folder_files(api, scope)
