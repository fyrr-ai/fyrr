"""Files in a Dropbox folder or tree."""

import json
import re
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from contextlib import ExitStack
from dataclasses import dataclass, replace
from functools import cached_property, partial
from typing import Self
from unicodedata import ucd_3_2_0
from uuid import uuid4

from .. import _http
from .._delegated import _NO_QUARANTINES, CheckpointedFiles
from .._file_scan import BlockedFile, FileScan
from .._files import FORMATS, TEXT, require_documents
from .._http import MAX_RESPONSE, entries
from .._item_scan import ItemError
from .._profiles import Principal
from .._snapshot import File
from .._snapshot_http import OAuthToken, client
from ..arrow import document_changes
from ..config import ConfigError
from ..connector import ContentBatch, ContentBatcher
from .config import API, CONTENT, Scope, Settings

MAX_DEPTH = 100


def _dropbox_lower(path: str) -> str:
    # Dropbox uses Unicode 4.1 simple lowercase (UnicodeData.txt, field 13).
    if path.isascii():
        return path.lower()
    # Dotted I and capital glottal stop have different modern mappings.
    path = path.replace("İ", "i").replace("\u0241", "\u0294")
    old = ucd_3_2_0.category
    result = []
    for c in path:
        lower = c.lower()
        # Keep mappings present in Unicode 3.2 plus the 4.0 and 4.1 additions.
        if (
            lower != c
            and "Cn" in (old(c), old(lower))
            and not re.fullmatch(r"[ȻȽϷϹϺӶ\u10a0-\u10c5\u2c00-\u2c2e\u2c80-\u2ce2𐐦𐐧]", c)
        ):
            lower = c
        result.append(lower)
    return "".join(result)


def _items(api, folder: str, scope: Scope, listed) -> Iterator[dict]:
    prefix = _dropbox_lower(folder) + "/"
    extensions = TEXT + (FORMATS if scope.include_documents else ())
    path = "/2/files/list_folder"
    page = api.post_read(path, json={"path": folder, "recursive": False})
    seen: set[str] = set()
    while True:
        if (
            not isinstance(page, dict)
            or "error" in page
            or (scope.include_subfolders and page.keys() & {"errors", "partial", "truncated"})
        ):
            raise ValueError("dropbox_page_invalid")
        cursor, more = page.get("cursor"), page.get("has_more")
        if (
            not isinstance(more, bool)
            or not isinstance(cursor, str)
            or not cursor.strip()
            or len(cursor) > 16384
            or (more and cursor in seen)
        ):
            raise ValueError("dropbox_cursor_invalid")
        items = entries(page.get("entries"), ValueError("dropbox_page_invalid"))
        listed(len(items))
        for item in items:
            if item.get(".tag") == "folder":
                if scope.include_subfolders and item.get("symlink_info") is None:
                    yield item
                continue
            name = item.get("name")
            lower = item.get("path_lower")
            if (
                item.get(".tag") != "file"
                or not isinstance(name, str)
                or not name
                or not isinstance(lower, str)
                or not lower.startswith(prefix)
                or lower.casefold() != (prefix + _dropbox_lower(name)).casefold()
                or not isinstance(item.get("is_downloadable", True), bool)
            ):
                raise ValueError("dropbox_entry_invalid")
            if (
                name.strip().lower().endswith(extensions)
                and item.get("is_downloadable", True)
                and item.get("symlink_info") is None
            ):
                yield item
        if not more:
            return
        seen.add(cursor)
        page = api.post_read(path + "/continue", json={"cursor": cursor})


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(api, identity, *, _retry):
    with api.response(
        "POST",
        "/2/files/download",
        _retry,
        download=True,
        headers={"Dropbox-API-Arg": json.dumps({"path": identity})},
    ) as response:
        if response.status_code != 200:
            error = ItemError if response.status_code in FileScan._item_statuses else ValueError
            return _http.json_response(response, _retry, error, MAX_RESPONSE)
        if "Content-Range" in response.headers:
            raise ItemError("dropbox_download_invalid")
        data = _http.read_body(response, MAX_RESPONSE, ItemError("response_limit"))
        return data, response.headers


def _unsafe(folder: str, item: dict) -> bool:
    name = item["name"]
    return (
        item["path_lower"] != _dropbox_lower(f"{folder}/{name}")
        or name != name.strip()
        or re.search(r"[/\\\x00-\x1f\x7f-\x9f\ud800-\udfff]|%(25|2[eEfF]|5[cC])", name) is not None
    )


@dataclass(frozen=True)
class _Folder:
    identity: str
    shared_id: str | None
    private: bool
    denied: bool | None
    limited: bool | None

    @property
    def readable(self) -> bool:
        return self.denied is False and self.limited is False

    def matches(self, other: "_Folder") -> bool:
        # A mount has a local ID per account and one shared ID across accounts.
        if self.shared_id is not None or other.shared_id is not None:
            return self.shared_id == other.shared_id
        # Two private parents at the same path can lead to the same shared child.
        return self.identity == other.identity or (self.private and other.private)


def _child(folder: str, item: dict) -> tuple[str, _Folder]:
    name, identity, lower = item.get("name"), item.get("id"), item.get("path_lower")
    info = item.get("sharing_info")
    sharing = {} if info is None else info
    if not isinstance(sharing, dict):
        raise ValueError("dropbox_entry_invalid")
    shared = sharing.get("shared_folder_id")
    if (
        not isinstance(name, str)
        or name.strip() in ("", ".", "..")
        or not isinstance(identity, str)
        or not re.fullmatch(r"id:[A-Za-z0-9_-]+", identity)
        or not isinstance(lower, str)
        or _unsafe(folder, item)
        or ("no_access" in sharing and not isinstance(sharing["no_access"], bool))
        or ("traverse_only" in sharing and not isinstance(sharing["traverse_only"], bool))
        or (
            shared is not None
            and (not isinstance(shared, str) or not re.fullmatch(r"[-_0-9a-zA-Z:]+", shared))
        )
    ):
        raise ValueError("dropbox_entry_invalid")
    return lower, _Folder(
        identity, shared, info is None, sharing.get("no_access"), sharing.get("traverse_only")
    )


def _document(api, folder: str, item: dict, read) -> File:
    identity, rev, size = item.get("id"), item.get("rev"), item.get("size")
    if (
        not isinstance(identity, str)
        or not re.fullmatch(r"id:[A-Za-z0-9_-]+", identity)
        or not isinstance(rev, str)
        or not re.fullmatch(r"[0-9a-f]{9,64}", rev)
        or type(size) is not int
        or size < 0
    ):
        raise ValueError("dropbox_file_invalid")
    root = f"dropbox:{identity}"
    name = item["name"]
    if _unsafe(folder, item):
        return BlockedFile(root, "dropbox-file", ItemError("dropbox_entry_invalid"))
    return _File(
        root,
        "dropbox-file",
        root,
        name,
        project=folder or "/",
        version=rev,
        size=size,
        read=partial(read, api, item),
    )


def _read(api, item: dict) -> bytes:
    data, headers = _download(api, item["id"])
    try:
        result = json.loads(headers.get("Dropbox-API-Result", ""))
    except (ValueError, RecursionError):
        raise ItemError("dropbox_download_invalid") from None
    # A move can change the parent without changing the file ID or revision.
    if (
        not isinstance(result, dict)
        or any(result.get(key) != item[key] for key in ("id", "rev", "path_lower", "name", "size"))
        or result.get("symlink_info") is not None
        or result.get("is_downloadable", True) is not True
        or type(result.get("size")) is not int
        or len(data) != item["size"]
    ):
        raise ItemError("dropbox_file_changed")
    return data


def _denied(error: ValueError) -> bool:
    return getattr(error, "status", None) in (403, 404, 409) and not getattr(
        error, "transient", False
    )


def _personal_read(api, item: dict) -> bytes | None:
    try:
        return _read(api, item)
    except ItemError as error:
        if _denied(error):
            return None
        raise


def _content_read(api, item: dict) -> bytes | None:
    try:
        return _read(api, item)
    except ItemError as error:
        if getattr(error, "transient", False):
            raise
        # Keep the listed size in the stamp for interrupted group replay.
        return None


class _File(File):
    def stamp(self, readers, limits) -> str:
        # A 64-digit Dropbox rev makes the old rev:digest look like digest:stamp.
        return "dbx:" + super().stamp(readers, limits)

    @staticmethod
    def legacy(known: str) -> bool:
        return re.fullmatch(r"[0-9a-f]{9,64}:[a-f0-9]{64}", known) is not None

    def legacy_revision(self, digest: str) -> str:
        return f"{self.version}:{digest}"


class Dropbox(CheckpointedFiles[Settings, Scope], FileScan[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    _scan_failures = CheckpointedFiles._scan_failures | {"dropbox_tree_limit"}
    _personal: dict[str, _Folder | None] | None = None
    _reading_content = False
    _on_file: Callable[[File], None] | None = None

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        self._reading_content = True
        try:
            yield from self._content(cursor)
        finally:
            self._reading_content = False

    def _content(self, cursor: str | None) -> Iterator[ContentBatch]:
        # A full read can fail under a published stamp. FileScan saves these
        # retries separately. Omit the common prefix to stay within its bound.
        if self.context.full or (cursor and cursor.startswith("dbx:")):
            pending = None
            if cursor and cursor.startswith("dbx:"):
                pending = ":" + cursor.replace(",", ",dbx:")
            for batch in FileScan.content(self, pending):
                if ":dbx:" in batch.cursor:
                    batch = replace(
                        batch, cursor=batch.cursor.partition(":")[2].replace(",dbx:", ",")
                    )
                yield batch
            return
        # A full final batch may already have saved the entire failed prefix.
        # Release it even when there are no pending rows to carry the reset.
        interrupted = bool(cursor)
        try:
            # Keep the listing session open for a final empty-file read.
            with ExitStack() as stack:
                self._primary = stack
                for batch in super().content(cursor):
                    interrupted = bool(self._position)
                    yield batch
        except ValueError as error:
            if interrupted and str(error) == "no_readable_items":
                yield ContentBatch(changes=document_changes([]), cursor=uuid4().hex)
            raise

    def _blocks(self, known, seen, saved, missing=None):
        if missing is not None:
            yield from super()._blocks(known, seen, saved, missing)
            return
        # A nonzero position resumes an interrupted batch. After completion
        # clear only the already-reported IDs. Keep the verified blank mask.
        if not self._position:
            for index, proof in enumerate(saved):
                if proof.roots and proof.roots != _NO_QUARANTINES:
                    saved[index] = replace(proof, roots=_NO_QUARANTINES, readable=proof.kept)
        self._accepted = False
        resuming = bool(self._position)
        skipped = 0
        empty: File | None = None

        def listed(doc: File) -> None:
            nonlocal skipped, empty
            if resuming and self._unchanged(doc, known):
                self._accepted = True
            elif doc.size == 0 and doc.root_id not in known and doc.title.lower().endswith(TEXT):
                skipped += 1
                empty = empty or doc

        self._on_file = listed
        try:
            for row in super()._blocks(known, seen, saved):
                # A replay normally advances past a repeated quarantine without
                # emitting it. A new attempt after a completed scan counts again.
                yield self._invalid if row is None and not resuming else row
        finally:
            self._on_file = None
        if seen and not self._accepted:
            # Checkpoints include both verified blanks and zero-byte text files
            # skipped from metadata alone. Only the latter need a download.
            if self._without_text() > skipped or (empty is not None and empty.read() == b""):
                return
            raise ValueError("no_readable_items")

    def _listed_change(self, doc, known, seen):
        change = super()._listed_change(doc, known, seen)
        self._invalid = change if change and change.source_revision.startswith("invalid:") else None
        if not self._accepted and doc.root_id in seen:
            if change is None:
                self._accepted = True
            elif change.sections[0].text != "\0":
                batcher = ContentBatcher(self.context.limits)
                row = batcher.encode(change)
                self._accepted = not batcher.oversized(row) and self._fits_preparation(row, known)
        return change

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        if self.context.scope.include_subfolders:
            delegate._personal = self._paths
        return delegate

    def _listed(self, entries: int) -> None:
        super()._listed(entries)
        if (self._entries or 0) > _http.MAX_ENTRIES:
            if self.context.scope.include_subfolders:
                raise ValueError("dropbox_tree_limit")
            raise ValueError("dropbox_page_invalid")

    def _files(self, api) -> Iterator[tuple[str, dict]]:
        scope = self.context.scope
        root = scope.folder_path or ""
        self._paths: dict[str, _Folder | None] = {_dropbox_lower(root): None}
        visited: set[str] = set()
        pending = deque([(root, 0, False)])
        while pending:
            folder, depth, traverse = pending.popleft()
            items: Iterable[dict] = _items(api, folder, scope, self._listed)
            if self._personal is not None and depth:
                # A denial on a later page invalidates the whole branch.
                try:
                    items = list(items)
                except ValueError as error:
                    if _denied(error):
                        continue
                    raise
            for item in items:
                if item[".tag"] == "file":
                    if not traverse:
                        yield folder, item
                    continue
                if self._personal is not None:
                    # Private names outside the primary tree cannot invalidate a profile.
                    path = item.get("path_lower")
                    if not isinstance(path, str) or path not in self._personal:
                        continue
                lower, child = _child(folder, item)
                if child.identity in visited or lower in self._paths:
                    raise ValueError("dropbox_entry_invalid")
                if depth >= MAX_DEPTH or len(self._paths) >= _http.MAX_PAGES:
                    raise ValueError("dropbox_tree_limit")
                # Even a skipped folder can conflict with a later page.
                visited.add(child.identity)
                self._paths[lower] = child
                traverse_only = False
                if self._personal is None:
                    if child.denied or child.limited:
                        raise ValueError("dropbox_folder_unreadable")
                else:
                    primary = self._personal[lower]
                    if child.denied or primary is None or not primary.matches(child):
                        continue
                    traverse_only = not (child.readable and primary.readable)
                pending.append((f"{folder}/{item['name']}", depth + 1, traverse_only))

    @cached_property
    def _client(self):
        settings = self.context.settings
        content = settings.content_endpoint or (
            CONTENT if settings.api_endpoint == API else settings.api_endpoint
        )
        connect = partial(client, settings.api_endpoint, content_origin=content)
        if app := settings.app:
            renew = OAuthToken(
                "dropbox",
                API + "/oauth2/token",
                grant_type="refresh_token",
                client_id=app.client_id,
                client_secret=app.client_secret,
                refresh_token=app.refresh_token,
            )
            return partial(connect, {}, token=renew)
        assert settings.access_token
        token = settings.access_token.reveal()
        if not token.isascii() or not token.isprintable() or " " in token:
            raise ConfigError("settings.access_token", "invalid Dropbox token")
        headers = {"Authorization": f"Bearer {token}"}
        return partial(connect, headers)

    def documents(self) -> Iterator[File]:
        if self.context.scope.include_documents:
            require_documents()
        read = _content_read if self._reading_content else _read
        if self._personal is not None:
            read = _personal_read
        with self._session(self._client()) as api:
            for folder, item in self._files(api):
                doc = _document(api, folder, item, read)
                if self._on_file and not self._accepted:
                    self._on_file(doc)
                yield doc
