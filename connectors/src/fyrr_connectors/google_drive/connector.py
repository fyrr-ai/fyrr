"""The Google Drive connector: native documents and uploaded files as text.

With `permissions = "sync"` the permission stream is the only source of
permission state: content carries no readers, and a document is readable once
its permission envelope is applied.

Design, the reference review and the tenant items: docs/connectors/google-drive.md.
"""

from __future__ import annotations

import hashlib
import threading
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime
from functools import partial, wraps
from typing import Any
from urllib.parse import quote

from google.auth.exceptions import RefreshError

from .._files import file_sections, require_documents
from .._filters import accounts
from ..arrow import (
    Delete,
    Metadata,
    Section,
    Upsert,
    batch_bytes,
    batch_weight,
    document_changes,
)
from ..connector import (
    Connector,
    ContainerGrant,
    ContentBatch,
    DocumentPermission,
    ListingBatch,
    PermissionBatch,
    PrincipalBatch,
    SourceGroup,
    SourceUser,
    SyncKind,
)
from . import acl, bounds
from .bounds import Budget
from .client import DIRECTORY, ApiError, Client
from .config import DOCUMENT_TYPES, MIME_TYPES, UPLOAD_ALIASES, UPLOADS, Scope, Settings
from .export import FORMATS, Unexportable, clean, text_upload
from .feeds import (
    FILE_FIELDS,
    FOLDER,
    Cursor,
    Feed,
    Folders,
    Restrictions,
    beneath,
    content_pages,
    discover,
    pages,
)
from .listing import Listing
from .permissions import PERMISSION_FIELDS, _principal, principals, revision

#: Bumped when the exported text of an unchanged file would differ; below 100,
#: as it orders the republished file after its earlier export (`_order`).
EXPORT_FORMAT = 2
EXPORT_WORKERS = 8
#: Permission documents gathered before a batch is cut.
LOOKUP_ROWS = 256
#: A My Drive file's own resource carries its permissions for who may share
#: it; other users and shared-drive files need a list call.
PERMISSION_FILE_FIELDS = (
    f"{FILE_FIELDS},inheritedPermissionsDisabled,permissionIds,permissions({PERMISSION_FIELDS})"
)
#: Marks a document the worker must quarantine, as `local_files` does.
QUARANTINE = [Section(text="\0")]


def _revision(file: dict[str, Any]) -> str:
    """Identity of what an export of `file` would publish; a sharing change
    leaves it alone."""
    parts = [EXPORT_FORMAT, file.get("modifiedTime"), file.get("name"), file.get("mimeType")]
    parts += file.get("parents") or []
    return hashlib.sha256(repr(parts).encode()).hexdigest()[:32]


def _order(file: dict[str, Any]) -> int:
    """Drive's version, then the export format: a file exported again by a newer
    format is newer than the one published, though Drive did not change it."""
    return int(file["version"]) * 100 + EXPORT_FORMAT


def _instant(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


def _run(operation):
    @wraps(operation)
    def run(self, *args, **kwargs):
        try:
            with ThreadPoolExecutor(EXPORT_WORKERS) as pool:
                self._pool = pool
                self._drives_lock = threading.Lock()
                yield from operation(self, *args, **kwargs)
        except RefreshError as error:
            response = error.args[1] if len(error.args) > 1 else None
            if (
                self._sync
                and isinstance(response, dict)
                and response.get("error") == "unauthorized_client"
            ):
                raise ValueError("google_drive_sync_requires_directory_delegation") from None
            raise
        finally:
            if hasattr(self, "_client"):
                self._client.close()

    return run


class GoogleDrive(Connector[Settings, Scope]):
    _pool: ThreadPoolExecutor
    _drives_lock: threading.Lock
    Settings = Settings
    Scope = Scope

    def _connect(self, sync_only: bool = False) -> None:
        settings, scope = self.context.settings, self.context.scope
        assert isinstance(settings, Settings) and isinstance(scope, Scope)
        self._blank: set[str] = set()
        self._sync = self.context.permissions == "sync"
        if sync_only and not self._sync:
            raise ValueError("google_drive_fixed_reads_no_permissions")
        if self._sync and not (settings.admin_email or "").strip():
            raise ValueError("google_drive_sync_requires_directory_delegation")
        if any(not owner.strip() for owner in scope.owners):
            raise ValueError("google_drive_owner_invalid")
        if set(scope.extensions) - set(MIME_TYPES):
            raise ValueError("google_drive_extension_unknown")
        if self._sync and scope.shared_with_me:
            # Another owner's permission list is not reliably readable, and a
            # list that stops being readable would keep its last readers.
            raise ValueError("google_drive_shared_with_me_requires_fixed_permissions")
        self._admin = settings.admin_email or ""
        self._mime_types = {MIME_TYPES[extension] for extension in scope.extensions}
        self._mime_types.update(
            mime for mime, ext in UPLOAD_ALIASES.items() if ext in scope.extensions
        )
        self._client = Client(settings.service_account.reveal(), settings.api_endpoint)
        self._folders = Folders(self._client, scope.folders)
        self._domain: acl.Domain | None = None
        self._domain_drives: frozenset[str] | Exception | None = None
        #: Whether the user of a shared drive's feed was refused a permission list: from
        #: then on a user who can edit the drive is asked first.
        self._refused = False

    def _directory(self, path: str, key: str, **params: Any) -> Iterator[dict[str, Any]]:
        """Every entry of a Directory list, read as the administrator."""
        params["fields"] = f"nextPageToken,{key}({params['fields']})"
        pages = self._client.pages(self._admin, path, api=DIRECTORY, **params)
        for number, page in enumerate(pages):
            entries = page.get(key, [])
            if not isinstance(entries, list) or (key == "users" and number == 0 and not entries):
                raise ValueError("google_drive_listing_invalid")
            yield from entries

    def _directory_users(self) -> Iterator[dict[str, Any]]:
        return self._directory(
            "users",
            "users",
            customer="my_customer",
            maxResults=500,
            orderBy="email",
            fields="primaryEmail,suspended,archived",
        )

    def _directory_groups(self) -> Iterator[dict[str, Any]]:
        return self._directory(
            "groups", "groups", customer="my_customer", maxResults=200, fields="email"
        )

    def _open(self, sync_only: bool = False, *, refused: set[str] | None = None) -> list[Feed]:
        """Without owners, read as the service account for fixed permissions
        or as every active Directory user for synchronized permissions."""
        self._connect(sync_only)
        scope = self.context.scope
        assert isinstance(scope, Scope)
        users = [owner.strip().lower() for owner in scope.owners]
        if self._sync:
            active = [
                user["primaryEmail"]
                for user in self._directory_users()
                if not (user.get("suspended") or user.get("archived"))
            ]
            if sync_only:
                self._active = active
            users = [user.lower() for user in active if not users or user.lower() in users]
        self._restrictions: dict[str, Restrictions] = {}
        return discover(
            self._client,
            scope,
            users,
            self._sync,
            refused,
            self._restrictions if sync_only else None,
        )

    def _published(self, roots: list[str]) -> dict[str, str] | None:
        """Published and pending revisions of `roots`; None without the worker."""
        lookup = self.context.lookup_revisions
        if lookup is None:
            return None
        # The host asks the worker 256 roots at a time.
        return lookup(roots) if roots else {}

    def _export(self, feed: Feed, file: dict[str, Any]) -> list[Section]:
        """The file's sections or a marker to keep its last good version."""
        limit = self.context.limits.document_max_bytes
        title = clean(file.get("name", ""), limit)
        try:
            if ext := UPLOADS.get(file["mimeType"]):
                data = self._client.download(feed.subject, file["id"], None)
                if len(data) > limit:
                    return QUARANTINE
                current = self._client.get(
                    feed.subject,
                    f"files/{file['id']}",
                    fields="id,version,mimeType,trashed",
                    supportsAllDrives="true",
                )
                if current.get("id") != file["id"]:
                    raise ValueError("google_drive_file_changed")
                if current.get("trashed") is not False or any(
                    current.get(k) != file[k] for k in ("version", "mimeType")
                ):
                    return QUARANTINE
                if ext in DOCUMENT_TYPES:
                    return file_sections("." + ext, data, limit, title=title)
                body = text_upload(data, ext)
                if not body.strip():
                    return []
                text = f"{title}\n\n{body}" if title else body
                return (
                    [Section(text=text)]
                    if len(text.encode()) <= limit and "\0" not in text
                    else QUARANTINE
                )
            export_type, parse, _, _ = FORMATS[file["mimeType"]]
            data = self._client.download(feed.subject, file["id"], export_type)
            sections = parse(data, limit, title)
            return QUARANTINE if any("\0" in s.text for s in sections) else sections
        except Unexportable:
            return QUARANTINE
        except ApiError as error:
            if (
                error.refused
                or (error.exhausted and 500 <= error.status < 600)
                or (error.status < 300 and error.reason == "incomplete_download")
                or (
                    error.status == 400
                    and error.reason
                    in {"cannotExportFile", "exportFormatNotFound", "fileNotExportable"}
                )
            ):
                return QUARANTINE
            raise

    def _upsert(self, feed: Feed, file: dict[str, Any], sections: list[Section]) -> Upsert:
        if ext := UPLOADS.get(file["mimeType"]):
            source_type = "google-drive-" + ext
            uri = f"https://drive.google.com/file/d/{file['id']}/view"
        else:
            _, _, source_type, path = FORMATS[file["mimeType"]]
            uri = f"https://docs.google.com/{path}/d/{file['id']}/edit"
        people = [*file.get("owners", []), file.get("lastModifyingUser") or {}]
        author = next((who["emailAddress"] for who in people if who.get("emailAddress")), None)
        change = Upsert(
            root_id=file["id"],
            source_revision=_revision(file),
            # Re-sharing a folder can restore a deleted child at the same Drive version.
            # Let the writer check the prior revision for service-account reads.
            revision_order=_order(file) if feed.subject else None,
            metadata=Metadata(
                source_uri=uri,
                source_type=source_type,
                title=clean(file.get("name", "")),
                author=clean(author or ""),
                project=clean(feed.name or ""),
                created_at=_instant(file.get("createdTime")),
                updated_at=_instant(file.get("modifiedTime")),
                connector_map={"file_id": file["id"], "drive_id": file.get("driveId")},
            ),
            sections=sections,
            readers=() if self._sync else self.context.readers,
        )

        if self._sync:
            return replace(change, metadata=accounts(change.metadata, _principal(author)))
        return change

    @staticmethod
    def _delete(file: dict[str, Any], revision: str) -> Delete:
        # Its own revision, so a restored file never looks already published.
        return Delete(root_id=file["id"], source_revision=revision, revision_order=_order(file))

    def _without_text(self) -> int:
        return len(self._blank)

    def _changes(
        self, feed: Feed, files: list[dict[str, Any]], pending: dict[str, Upsert | Delete]
    ) -> Iterator[Upsert | Delete]:
        """Document changes for current file resources of this feed. A file
        that merely left the scope is removed by the full-ID listing.
        A delete is due for what is published and for what this sync is about
        to hand over (`pending`): a file can change twice within one sync."""
        files = [
            file for file in files if file.get("mimeType") in self._mime_types and feed.owns(file)
        ]
        published = self._published([file["id"] for file in files])
        if published:
            self._has_published = True
        exports = []
        for file in files:
            known = None if published is None else published.get(file["id"])
            waiting = pending.get(file["id"])
            if isinstance(waiting, Upsert):
                # Exported for this batch already: by an earlier entry, or by another feed.
                known = waiting.source_revision
            if file.get("trashed"):
                self._blank.discard(file["id"])
                if published is None or known is not None or file["id"] in pending:
                    yield self._delete(file, f"trashed:{file['version']}")
            elif known != _revision(file) and self._folders.contain(feed, file):
                exports.append(file)
        exported = self._pool.map(lambda file: self._export(feed, file), exports)
        for file, sections in zip(exports, exported, strict=True):
            if sections:
                self._blank.discard(file["id"])
                yield self._upsert(feed, file, sections)
            else:
                self._blank.add(file["id"])
                if published is None or file["id"] in published or file["id"] in pending:
                    yield self._delete(file, _revision(file))

    def _candidates(
        self,
        feed: Feed,
        files: list[dict[str, Any]],
        fields: str = FILE_FIELDS,
        every_folder: bool = False,
    ) -> Iterator[list[dict[str, Any]]]:
        """`files`, and the files beneath changed folders, which have no
        change entry of their own: for content, a folder moved into a folder
        scope; for permissions (`every_folder`), any folder, since its sharing
        is inherited by everything beneath it."""
        for file in files:
            if file.get("mimeType") == FOLDER:
                # The changed resource is newer than a parent looked up earlier in this sync.
                self._folders.learn(feed, file)
        yield files
        # A new share may report only the folder, with no change for its children.
        every_folder = every_folder or (not feed.subject and feed.drive_id is None)
        if every_folder or self._folders:
            for file in files:
                if (
                    file.get("mimeType") == FOLDER
                    and not file.get("trashed")
                    and (every_folder or self._folders.contain(feed, file))
                ):
                    if not feed.subject and not feed.owns(file):
                        continue
                    # A directly shared folder does not grant membership in its drive.
                    yield from beneath(self._client, feed, file["id"], self._mime_types, fields)

    @_run
    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        refused: set[str] = set()
        feeds = self._open(refused=refused)
        if self._mime_types.intersection(DOCUMENT_TYPES.values()):
            require_documents()
        limits = self.context.limits
        state = Cursor.decode(cursor)
        # On replay, hold only marker batches until we know whether the
        # exact same failures would be reported again. Never hold an edit
        # or deletion, and stream large runs within the acquisition budget.
        checking = bool(state.unread.pop("content", None) or state.retry)
        held: list[ContentBatch] = []
        held_bytes = 0
        if not refused:
            # An undiscovered shared drive may still be in scope.
            state.retain(feeds)
        sent = cursor
        pending: dict[str, Upsert | Delete] = {}
        size = 0
        # A file too large even as a marker may be replaced before flush.
        oversized: set[str] = set()
        # Positions to replay when a partial batch omits deletes or oversized rows.
        replay = Cursor()
        # A direct retry has no change page to replay. Keep its ID until
        # the batch that actually includes the deletion.
        retry_deletes: set[tuple[str, str]] = set()
        self._has_published = False
        feed_read = readable = quarantined = False

        def changes() -> Iterator[tuple[Feed | None, Upsert | Delete | None]]:
            nonlocal feed_read
            for feed, files in content_pages(self._client, feeds, state, self._mime_types, refused):
                if files is None:
                    # Hand over new edits before potentially slow retries.
                    if pending and all(
                        isinstance(row, Upsert) and row.sections != QUARANTINE
                        for row in pending.values()
                    ):
                        yield feed, None
                    continue
                feed_read = True
                for candidates in self._candidates(feed, files):
                    # A trashed, empty or out-of-scope file can finish
                    # without emitting a change. Retire its retry too.
                    retry = state.retry.get(feed.key, {})
                    skipped = set()
                    for file in candidates:
                        root = file["id"]
                        if root not in retry:
                            continue
                        # Check retries from lists and direct reads alike.
                        # A move can leave a file without parents or a shared drive.
                        if (
                            not isinstance(file.get("mimeType"), str)
                            or not file["mimeType"]
                            or not isinstance(file.get("trashed"), bool)
                            or (
                                not file.get("driveId")
                                and not isinstance(file.get("ownedByMe"), bool)
                            )
                        ):
                            raise ValueError("google_drive_listing_invalid")
                        if root not in pending:
                            skipped.add(root)
                    for change in self._changes(feed, candidates, pending):
                        skipped.discard(change.root_id)
                        yield feed, change
                    for root in skipped:
                        retry.pop(root, None)
            # A refused feed has no file IDs to report. Its own marker
            # identifies no person and never stands for an individual file.
            if refused:
                state.unread["content"] = hashlib.sha256(
                    repr(sorted(refused)).encode()
                ).hexdigest()[:32]
            for key in sorted(refused):
                marker = Upsert(
                    root_id=f"fyrr:drive:{key}",
                    source_revision="unreadable",
                    metadata=Metadata(
                        source_uri="https://drive.google.com/", source_type="google-drive"
                    ),
                    sections=QUARANTINE,
                )
                yield None, marker

        def flush() -> Iterator[ContentBatch]:
            nonlocal size, sent, replay, readable, quarantined, checking, held_bytes
            if oversized:
                raise ValueError("google_drive_batch_limit")
            for row in pending.values():
                if isinstance(row, Upsert) and row.sections == QUARANTINE:
                    quarantined = True
                else:
                    checking = False
                    readable |= isinstance(row, Upsert)
            for key, root in retry_deletes:
                if isinstance(pending[root], Delete):
                    state.retry.get(key, {}).pop(root, None)
            retry_deletes.clear()
            sent = state.encode()
            batch = ContentBatch(changes=document_changes(pending.values()), cursor=sent)
            pending.clear()
            replay = Cursor()
            size = 0
            held_bytes += batch.changes.get_total_buffer_size() + len(sent)
            if checking and held_bytes <= bounds.MAX_BYTES:
                held.append(batch)
                return
            checking = False
            yield from held
            held.clear()
            yield batch

        try:
            for feed, change in changes():
                if change is None:
                    yield from flush()
                    continue
                encoded = document_changes([change])
                if encoded.get_total_buffer_size() > limits.max_bytes and isinstance(
                    change, Upsert
                ):
                    # The writer applies a fixed connection's readers
                    # from the source configuration: the marker needs none.
                    change = replace(change, sections=QUARANTINE, readers=())
                    encoded = document_changes([change])
                # The sum of the pending changes' `batch_weight`s bounds
                # the batch's bytes, readers and metadata included.
                weight = batch_weight(encoded)
                previous = pending.get(change.root_id)
                marker = isinstance(change, Upsert) and change.sections == QUARANTINE
                if (
                    marker
                    and previous
                    and (isinstance(previous, Delete) or previous.sections != QUARANTINE)
                ):
                    # A marker keeps the last good version. Hand over a
                    # pending edit or deletion before it can be replaced.
                    yield from flush()
                candidate = {**pending, change.root_id: change}
                if pending and (
                    len(pending) >= limits.max_rows
                    or batch_bytes(candidate.values(), size + weight, limits.max_bytes)
                    > limits.max_bytes
                ):
                    yield from flush()
                pending[change.root_id] = change
                size += weight
                if encoded.get_total_buffer_size() > limits.max_bytes:
                    oversized.add(change.root_id)
                else:
                    oversized.discard(change.root_id)

                if feed is not None:
                    if change.root_id in oversized or isinstance(change, Delete):
                        replay.remember(feed, state)
                    if isinstance(change, Delete):
                        if change.root_id in state.retry.get(feed.key, {}):
                            retry_deletes.add((feed.key, change.root_id))
                    elif marker and feed.key not in state.relist:
                        retry = state.retry.setdefault(feed.key, {})
                        if retry.get(change.root_id) != change.source_revision:
                            checking = False
                        retry[change.root_id] = change.source_revision
                    else:
                        state.retry.get(feed.key, {}).pop(change.root_id, None)
            if pending or state.encode() != sent:
                yield from flush()
        except Exception:
            ready = [
                change
                for root, change in pending.items()
                if root not in oversized and isinstance(change, Upsert)
            ]
            if checking and all(row.sections == QUARANTINE for row in ready):
                raise
            yield from held
            if ready:
                yield ContentBatch(changes=document_changes(ready), cursor=state.resume(replay))
            raise
        if sent != cursor:
            yield from held
        if (quarantined or any(state.retry.values())) and not readable:
            # Unchanged published files need no export, even on a retry
            # where the only file left to export is still unreadable.
            published = self.context.next_revisions
            if not feed_read or not (self._has_published or (published and published())):
                raise ValueError("google_drive_no_readable_items")

    @_run
    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        run = Listing(self, self._open())
        yield from self.listing_batches(cursor, run.roots(), lambda: run.settled)

    @_run
    def permissions(self, cursor: str | None) -> Iterator[PermissionBatch]:
        feeds = self._open(sync_only=True)
        state = Cursor.decode(cursor)
        active_drives = {feed.drive_id for feed in feeds if feed.drive_id is not None}
        gone_drives = sorted(drive_id for drive_id in state.grants if drive_id not in active_drives)
        state.retain(feeds)
        # Shared-drive membership first. The writer publishes the whole read at
        # once, so a revoke waits for the read to complete.
        drives: dict[str, acl.Drive] = {}
        grants = [
            ContainerGrant(
                container_id=drive_id,
                container_kind="drive",
                permission_revision=revision(()),
                readers=(),
            )
            for drive_id in gone_drives
        ]
        for feed in feeds:
            if feed.drive_id is not None:
                old = state.grants.get(feed.drive_id, "")
                drive = drives[feed.drive_id] = acl.Drive(self, feed.drive_id, old)
                stamp = drive.stamp()
                # Plain grant revisions also cover cursors without settings.
                if old != stamp and (":" in stamp or ":" in old):
                    state.restart(feed.key)
                state.follow(feed, bool(drive.ids))
                if old != stamp:
                    state.grants[feed.drive_id] = stamp
                    grants.append(
                        ContainerGrant(
                            container_id=feed.drive_id,
                            container_kind="drive",
                            permission_revision=revision(drive.tokens),
                            readers=drive.tokens,
                        )
                    )
        durable, sent = state.encode(), cursor
        pending: dict[str, DocumentPermission] = {}

        def flush() -> Iterator[PermissionBatch]:
            # Whole documents, within the writer's rows and the negotiated
            # header size; every part carries the cursor read so far.
            nonlocal sent
            documents, end = list(pending.values()), durable
            pending.clear()
            yield from self.split_batches(
                SyncKind.PERMISSIONS,
                sent,
                documents,
                lambda rows, part, last: PermissionBatch(documents=rows, cursor=end),
            )
            sent = end

        if grants:
            # Every part repeats the durable cursor: the writer holds a read whole.
            yield from self.split_batches(
                SyncKind.PERMISSIONS,
                cursor,
                grants,
                lambda rows, part, last: PermissionBatch(container_grants=rows, cursor=durable),
            )
            sent = durable
        # A user's last feed: a shared drive is read as users listed before it.
        last = {user: feed for feed in feeds for user in feed.users}
        for feed in feeds:
            refused = False
            for files, step in pages(
                self._client, feed, state, self._mime_types, PERMISSION_FILE_FIELDS
            ):
                for candidates in self._candidates(
                    feed, files, PERMISSION_FILE_FIELDS, every_folder=True
                ):
                    wanted = [
                        file
                        for file in candidates
                        if file.get("mimeType") in self._mime_types
                        and feed.owns(file)
                        and not file.get("trashed")
                        and self._folders.contain(feed, file)
                    ]
                    read = self._pool.map(
                        partial(acl.document_permission, self, feed, drives=drives), wanted
                    )
                    for document in read:
                        if document is not None:
                            if (
                                feed.drive_id
                                and document.permission_revision == acl.UNREAD
                                and not drives[feed.drive_id].withheld
                                # A membership retry alone says nothing about the editor.
                                and (self._refused or not drives[feed.drive_id].retry)
                            ):
                                refused = True
                                members_known = bool(drives[feed.drive_id].ids)
                                state.unread[feed.drive_id] = feed.asked(members_known)
                            if len(pending) >= LOOKUP_ROWS:
                                yield from flush()
                            pending[document.root_id] = document
                step()
                if feed.drive_id:
                    state.grants[feed.drive_id] = drives[feed.drive_id].stamp()
                durable = state.encode()
            if refused and feed.rank:
                acl.confirm_editor(self, feed)
            for user in feed.users:
                if last[user] is feed:
                    # Every read as the user has ended: its sessions close.
                    self._client.release(user)
        if pending or durable != sent:
            yield from flush()

    @_run
    def members(self, cursor: str | None) -> Iterator[PrincipalBatch]:
        self._connect(sync_only=True)
        budget = Budget()

        def bounded(values, *, edges=False):
            for value in values:
                budget.add(value, edges=int(edges), entries=int(not edges))
                yield value

        groups = {
            group["email"]: list(
                bounded(
                    self._directory(
                        f"groups/{quote(group['email'], safe='@')}/members",
                        "members",
                        maxResults=200,
                        fields="email,type",
                    ),
                    edges=True,
                )
            )
            for group in bounded(self._directory_groups())
        }
        users, found = principals(self._directory_users(), groups)
        snapshot_id = hashlib.sha256(f"{cursor}:{time.time_ns()}".encode()).hexdigest()
        # A failed Directory read raised above: no part exists, nothing is applied.
        yield from self.split_batches(
            SyncKind.MEMBERS,
            cursor,
            [*users, *found],
            lambda entries, part, last: PrincipalBatch(
                snapshot_id=snapshot_id,
                part=part,
                last=last,
                users=[entry for entry in entries if isinstance(entry, SourceUser)],
                groups=[entry for entry in entries if isinstance(entry, SourceGroup)],
                cursor=f"{snapshot_id}:{part}",
            ),
        )
