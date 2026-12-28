"""Feeds: what is read as whom, where each feed stands, and what is in scope.

A fixed source without owners follows the service account's own changes
and each joined drive's changes. Its own feed includes direct shares from
drives it has not joined. Otherwise a feed is
one user's Drive (`u:<digest of the address>`, only the files that user owns) or one
shared drive (`d:<id>`, read through one member), so every file belongs to
exactly one feed. With `scope.shared_with_me` a user's feed also takes the
files of other owners, unless that owner's own feed reports them; such a file
can then reach fyrr through several feeds, each time as the same change. A
feed is listed in full once and then followed through the Drive changes feed;
content also remembers failed file IDs for direct retry.
"""

from __future__ import annotations

import base64
import hashlib
import json
import threading
import zlib
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass, field, replace
from functools import partial
from typing import Any, TypeVar

from ..validate import MAX_CURSOR_BYTES
from .bounds import Budget
from .client import ApiError, Client
from .config import ALL_DRIVES, Scope

FOLDER = "application/vnd.google-apps.folder"
PAGE_SIZE = 100
FILE_FIELDS = (
    "id,name,mimeType,trashed,parents,driveId,version,createdTime,modifiedTime,"
    "ownedByMe,owners(emailAddress),lastModifyingUser(emailAddress)"
)
#: What tells the managers and the editors of a shared drive.
CAPABILITIES = "capabilities(canManageMembers,canEdit)"
MANAGER = 2
#: A parent chain longer than this is treated as out of scope.
MAX_DEPTH = 100


def _digest(users: str) -> str:
    """Stands for users in the stored cursor: it holds no addresses."""
    return hashlib.sha256(users.encode()).hexdigest()[:16]


def rank(drive: dict[str, Any]) -> int:
    """Whose permission lists Google shows to the user who read `drive`: 2, a
    `MANAGER`: those of all files; 1, an editor: of the files that user sees;
    0, a viewer: of the files shared with that user to edit."""
    can = drive.get("capabilities", {})
    return sum(can.get(name) is True for name in ("canManageMembers", "canEdit"))


@dataclass(frozen=True)
class Feed:
    key: str
    #: The user the feed is read as. Empty for the service account itself.
    subject: str
    drive_id: str | None = None
    #: The shared drive's name, used as the source project.
    name: str | None = None
    #: A user feed takes the files its user owns (`scope.my_drive`) ...
    owned: bool = True
    #: ... and those of other owners (`scope.shared_with_me`), except the
    #: `peers`: users whose own feed takes the files they own.
    shared: bool = False
    peers: frozenset[str] = frozenset()
    #: Direct shares may come from drives the service account is not a member of.
    shared_drives: frozenset[str] = frozenset()
    joined_drives: frozenset[str] = frozenset()
    #: Of a shared drive under `sync`: its first user with the highest `rank`,
    #: and that rank.
    editor: str = ""
    rank: int = 0

    @property
    def users(self) -> tuple[str, ...]:
        """Who is asked for a file's permission list."""
        return tuple(dict.fromkeys((self.subject, self.editor or self.subject)))

    def asked(self, members: bool) -> str:
        """Stands for what a permission sync could learn of a shared drive:
        from whom, and with its `members` known or not."""
        return _digest(f"{self.users}{self.rank}{members}")[:8]

    def owns(self, file: dict[str, Any]) -> bool:
        """Whether this feed reports `file`."""
        if self.drive_id is not None:
            return file.get("driveId") == self.drive_id
        if drive := file.get("driveId"):
            return drive not in self.joined_drives and (
                ALL_DRIVES in self.shared_drives or drive in self.shared_drives
            )
        if file.get("ownedByMe"):
            return self.owned
        owners = {str(owner.get("emailAddress", "")).lower() for owner in file.get("owners", [])}
        return self.shared and not owners & self.peers

    def corpus(self) -> dict[str, Any]:
        if self.drive_id is None:
            params = {"corpora": "user"}
            if self.shared_drives:
                params.update(
                    corpora="allDrives", includeItemsFromAllDrives="true", supportsAllDrives="true"
                )
            return params
        return {
            "corpora": "drive",
            "driveId": self.drive_id,
            "includeItemsFromAllDrives": "true",
            "supportsAllDrives": "true",
        }


@dataclass
class Cursor:
    """A changes token per feed and the active listing's start token and page."""

    feeds: dict[str, str] = field(default_factory=dict)
    listing: tuple[str, str, str | None] | None = None
    #: Start tokens of interrupted listings to restart from page one.
    starts: dict[str, str] = field(default_factory=dict)
    #: Permission sync only: the grant revision last handed over per shared drive.
    grants: dict[str, str] = field(default_factory=dict)
    #: Permissions: `Feed.asked` of drives with unknown readers.
    #: Content: a digest of refused feeds.
    unread: dict[str, str] = field(default_factory=dict)
    #: Content only: failed file IDs and revisions per feed. Sorted JSON
    #: keeps the cursor stable when Drive lists them in a different order.
    retry: dict[str, dict[str, str]] = field(default_factory=dict)
    #: During this run only. Encoded as starts when retry IDs no longer fit.
    relist: set[str] = field(default_factory=set)

    @classmethod
    def decode(cls, text: str | None) -> Cursor:
        if text is None:
            return cls()
        try:
            state = json.loads(zlib.decompress(base64.urlsafe_b64decode(text)))
            if state["v"] != 1:
                raise ValueError
            listing = state["listing"]
            return cls(
                feeds=dict(state["feeds"]),
                listing=tuple(listing) if listing else None,
                starts=dict(state.get("starts", {})),
                grants=dict(state["grants"]),
                unread=dict(state.get("unread", {})),
                retry={key: dict(items) for key, items in dict(state.get("retry", {})).items()},
            )
        except (ValueError, KeyError, TypeError, zlib.error):
            raise ValueError("google_drive_cursor_invalid") from None

    def encode(self) -> str:
        feeds, starts, listing = self.feeds, self.starts, self.listing
        if self.relist:
            # Preserve the latest changes token even for a full retry.
            starts = starts | {key: feeds[key] for key in self.relist if key in feeds}
            feeds = {key: value for key, value in feeds.items() if key not in self.relist}
            if listing and listing[0] in self.relist:
                listing = (listing[0], listing[1], None)
        state = {"v": 1, "feeds": feeds, "listing": listing, "grants": self.grants}
        if starts:
            state["starts"] = starts
        if self.unread:
            state["unread"] = self.unread
        retry = {key: items for key, items in self.retry.items() if items}
        if retry:
            state["retry"] = retry
        packed = json.dumps(state, separators=(",", ":"), sort_keys=True).encode()
        text = base64.urlsafe_b64encode(zlib.compress(packed, 9)).decode()
        if len(text) > MAX_CURSOR_BYTES and retry:
            # Bound the retry map across batches, even on a large broken drive.
            self.relist.update(retry)
            self.retry.clear()
            return self.encode()
        if len(text) > MAX_CURSOR_BYTES:
            # Never a truncated map: a dropped feed would be listed again forever.
            raise ValueError("google_drive_cursor_too_large")
        return text

    def retain(self, feeds: Iterable[Feed]) -> None:
        """Forget feeds that left the scope; the full-ID listing removes their documents."""
        keys = {feed.key for feed in feeds}
        self.feeds = {key: token for key, token in self.feeds.items() if key in keys}
        self.starts = {key: token for key, token in self.starts.items() if key in keys}
        self.retry = {key: items for key, items in self.retry.items() if key in keys}
        if self.listing is not None and self.listing[0] not in keys:
            self.listing = None
        self.grants = {key: value for key, value in self.grants.items() if f"d:{key}" in keys}
        self.unread = {key: value for key, value in self.unread.items() if f"d:{key}" in keys}

    def remember(self, feed: Feed, state: Cursor) -> None:
        """Replay from the earliest unfinished page of each feed."""
        if feed.key in state.feeds:
            self.feeds.setdefault(feed.key, state.feeds[feed.key])
        elif state.listing:
            self.starts[feed.key] = state.listing[1]

    def resume(self, replay: Cursor) -> str:
        """Retry omitted changes and restart an incomplete listing. Trash can
        move an unread file onto an earlier page, so keep the changes token
        taken before the listing but drop its page offset."""
        feeds = self.feeds | replay.feeds
        starts = self.starts | replay.starts
        for key in starts:
            feeds.pop(key, None)
        listing = self.listing
        if listing:
            key, start, _ = listing
            feeds.pop(key, None)
            starts.pop(key, None)
            listing = (key, start, None)
        return replace(self, feeds=feeds, starts=starts, listing=listing).encode()

    def restart(self, key: str) -> None:
        """Relist from page one without skipping pending changes."""
        if key in self.feeds:
            self.starts[key] = self.feeds.pop(key)
        if self.listing and self.listing[0] == key:
            self.starts[key] = self.listing[1]
            self.listing = None

    def follow(self, feed: Feed, members: bool) -> None:
        """Go on with a shared drive in a permission sync, its `members` known
        or not. The readers it does not know yet may be known now that others
        are asked: the drive is listed again. Not when these are all viewers:
        they could tell fewer than before."""
        drive_id, asked = feed.drive_id or "", feed.asked(members)
        if feed.rank and self.unread.get(drive_id, asked) != asked:
            del self.unread[drive_id]
            self.feeds.pop(feed.key, None)
        if not members:
            self.unread.setdefault(drive_id, asked)


T = TypeVar("T")


def _available(pages: Iterator[T], key: str, refused: set[str] | None) -> Iterator[T]:
    """Only content may skip a refused feed, and only before its first page.
    Losing any later page would let a partial listing appear complete."""
    try:
        first = next(pages)
    except ApiError as error:
        if refused is None or not error.refused:
            raise
        refused.add(key)
        return
    yield first
    yield from pages


@dataclass(frozen=True)
class Restrictions:
    members_only: bool = False
    domain_only: bool = False

    def include(self, rules: object) -> Restrictions:
        """Every listing must explicitly allow the wider audience."""
        if not isinstance(rules, dict):
            return Restrictions(True, True)
        return Restrictions(
            self.members_only or rules.get("driveMembersOnly") is not False,
            self.domain_only or rules.get("domainUsersOnly") is not False,
        )


def discover(
    client: Client,
    scope: Scope,
    users: Sequence[str],
    sync: bool,
    refused: set[str] | None,
    restrictions: dict[str, Restrictions] | None,
) -> list[Feed]:
    """The feeds of the scope, in a stable order. A shared drive is read
    through the first user who lists it."""
    users = sorted({user.strip().lower() for user in users})
    if "" in users:
        raise ValueError("google_drive_listing_invalid")
    feeds = [
        Feed(
            key=f"u:{_digest(user)}",
            subject=user,
            owned=scope.my_drive,
            shared=scope.shared_with_me,
            peers=frozenset(users) if scope.my_drive else frozenset(),
        )
        for user in users
        if scope.my_drive or scope.shared_with_me
    ]
    service_account = client.service_account_email if not sync and not users else None
    if service_account:
        users = [""]
    wanted = set(scope.shared_drives)
    drives: dict[str, Feed] = {}
    fields = "id,name"
    if sync:
        fields += f",{CAPABILITIES}"
    if restrictions is not None:
        fields += ",restrictions(driveMembersOnly,domainUsersOnly)"
    for user in users if wanted else ():
        pages = client.pages(
            user, "drives", pageSize=PAGE_SIZE, fields=f"nextPageToken,drives({fields})"
        )
        for page in _available(pages, f"u:{_digest(user)}", None if service_account else refused):
            for drive in page.get("drives", []):
                if restrictions is not None:
                    # An item may move between the change and its permission list.
                    current = restrictions.get(drive["id"], Restrictions())
                    restrictions[drive["id"]] = current.include(drive.get("restrictions"))
                if ALL_DRIVES in wanted or drive["id"] in wanted:
                    feed = drives.setdefault(
                        drive["id"],
                        Feed(
                            key=f"d:{drive['id']}",
                            subject=user,
                            drive_id=drive["id"],
                            name=drive.get("name"),
                        ),
                    )
                    if rank(drive) > feed.rank:
                        drives[drive["id"]] = replace(feed, editor=user, rank=rank(drive))
    if service_account:
        feeds.append(
            Feed(
                key=f"u:{_digest(service_account)}",
                subject="",
                owned=False,
                shared=scope.my_drive or scope.shared_with_me,
                shared_drives=frozenset(wanted),
                joined_drives=frozenset(drives),
            )
        )
    return feeds + [drives[drive_id] for drive_id in sorted(drives)]


def _query(feed: Feed, mime_types: Iterable[str], parent: str | None = None) -> str:
    kinds = " or ".join(f"mimeType = '{mime}'" for mime in sorted(mime_types))
    if not feed.subject and feed.drive_id is None and parent is None:
        # Outside joined drives only the shared folder itself may be listed.
        kinds += f" or (mimeType = '{FOLDER}' and sharedWithMe)"
    clauses = ["trashed = false", f"({kinds})"]
    if parent is not None:
        clauses.append(f"'{parent}' in parents")
    elif feed.drive_id is None and feed.subject:
        if not feed.shared:
            clauses.append("'me' in owners")
        elif not feed.owned:
            clauses.append("not 'me' in owners")
    return " and ".join(clauses)


def _listing(
    client: Client, feed: Feed, query: str, fields: str, page: str | None = None
) -> Iterator[dict[str, Any]]:
    params = feed.corpus() | {
        "q": query,
        "pageSize": PAGE_SIZE,
        "fields": f"nextPageToken,incompleteSearch,files({fields})",
    }
    if page is not None:
        params["pageToken"] = page
    return client.pages(feed.subject, "files", **params)


def _invalid_page(error: ApiError) -> bool:
    return error.status == 410 or (error.status == 400 and error.location == "pageToken")


def listed(
    client: Client, feed: Feed, mime_types: Iterable[str], fields: str = FILE_FIELDS
) -> Iterator[list[dict[str, Any]]]:
    """Every page of the feed's files of `mime_types`, or an error: never a
    short listing."""
    for body in _listing(client, feed, _query(feed, mime_types), fields):
        yield body.get("files", [])


def beneath(
    client: Client, feed: Feed, folder: str, mime_types: Iterable[str], fields: str = FILE_FIELDS
) -> Iterator[list[dict[str, Any]]]:
    """The files of `mime_types` under `folder`, at any depth, page by page."""
    wanted, queue, seen = set(mime_types), [folder], {folder}
    while queue:
        query = _query(feed, wanted | {FOLDER}, parent=queue.pop())
        for body in _listing(client, feed, query, fields):
            files = body.get("files", [])
            for file in files:
                if file.get("mimeType") == FOLDER and file["id"] not in seen:
                    seen.add(file["id"])
                    queue.append(file["id"])
            yield [file for file in files if file.get("mimeType") in wanted]


def start_token(client: Client, feed: Feed) -> str:
    """The feed's changes token for "from now on"."""
    drive = {"driveId": feed.drive_id, "supportsAllDrives": "true"} if feed.drive_id else {}
    return client.get(feed.subject, "changes/startPageToken", **drive)["startPageToken"]


def _first_listing(
    client: Client, feed: Feed, cursor: Cursor, mime_types: Iterable[str], fields: str
) -> Iterator[tuple[list[dict[str, Any]], Callable[[], None]]]:
    """List the feed in full. Its changes token is taken before the first
    page, so nothing that changes during the listing is missed."""
    if cursor.listing is not None and cursor.listing[0] == feed.key:
        _, start, page = cursor.listing
    else:
        if cursor.listing:
            # A newly discovered feed may sort before an unfinished one.
            key, token, _ = cursor.listing
            cursor.starts[key] = token
        start = cursor.starts.get(feed.key) or start_token(client, feed)
        page = None
    query = _query(feed, mime_types)

    def step(following: str | None) -> None:
        if following:
            cursor.listing = (feed.key, start, following)
        else:
            cursor.listing = None
            cursor.starts.pop(feed.key, None)
            cursor.feeds[feed.key] = start

    relisted = False
    while True:
        try:
            for body in _listing(client, feed, query, fields, page):
                # An export may fail before the first page is complete.
                cursor.listing = (feed.key, start, page)
                page = body.get("nextPageToken")
                yield body.get("files", []), partial(step, page)
            return
        except ApiError as error:
            if page is None or relisted or not _invalid_page(error):
                raise
            page = None  # An expired list page: list again, keep the start token.
            relisted = True


def pages(
    client: Client,
    feed: Feed,
    cursor: Cursor,
    mime_types: Iterable[str],
    fields: str = FILE_FIELDS,
    *,
    recover_invalid: bool = True,
) -> Iterator[tuple[list[dict[str, Any]], Callable[[], None]]]:
    """The feed's news since `cursor` as `(files, step)` per page: `files`
    are current file resources (in changes also folders and other types), and
    `step()` moves `cursor` past the page once its documents are handed over.
    A feed without a token is listed in full first. A bare `removed` entry is
    left to the full-ID listing: it cannot be told from one user losing
    access or from a move between feeds."""
    drive_field = "driveId," if feed.joined_drives else ""
    relisted = False
    while True:
        if feed.key not in cursor.feeds:
            yield from _first_listing(client, feed, cursor, mime_types, fields)
        try:
            for body in client.pages(
                feed.subject,
                "changes",
                pageToken=cursor.feeds[feed.key],
                pageSize=PAGE_SIZE,
                includeRemoved="true",
                supportsAllDrives="true",
                includeItemsFromAllDrives="true"
                if feed.drive_id or feed.shared_drives
                else "false",
                fields="nextPageToken,newStartPageToken,"
                f"changes(removed,changeType,{drive_field}fileId,file({fields}))",
                **({"driveId": feed.drive_id} if feed.drive_id else {}),
            ):
                following = body.get("nextPageToken")
                end = body.get("newStartPageToken")
                token = following or end
                if (following and end is not None) or not isinstance(token, str) or not token:
                    raise ValueError("google_drive_listing_invalid")
                files = []
                for change in body["changes"]:
                    removed = change.get("removed", False)
                    if not isinstance(removed, bool) or (removed and "file" in change):
                        raise ValueError("google_drive_listing_invalid")
                    kind = change.get("changeType", "file")
                    if kind == "drive" and "file" not in change and "fileId" not in change:
                        # Rejoining can restore files removed by reconciliation
                        # without any file changes in the drive's own log.
                        if feed.joined_drives and change.get("driveId") in feed.joined_drives:
                            cursor.restart(f"d:{change['driveId']}")
                        continue
                    if kind != "file":
                        raise ValueError("google_drive_listing_invalid")
                    if removed:
                        cursor.retry.get(feed.key, {}).pop(change.get("fileId", ""), None)
                        continue
                    file = change["file"]
                    if file["id"] != change["fileId"]:
                        raise ValueError("google_drive_listing_invalid")
                    files.append(file)
                yield files, partial(cursor.feeds.__setitem__, feed.key, token)
            return
        except ApiError as error:
            if not recover_invalid or relisted or not _invalid_page(error):
                raise
            # The token expired: list the feed again from a fresh start token.
            del cursor.feeds[feed.key]
            relisted = True
            continue


def content_pages(
    client: Client,
    feeds: list[Feed],
    cursor: Cursor,
    mime_types: Iterable[str],
    refused: set[str],
) -> Iterator[tuple[Feed, list[dict[str, Any]] | None]]:
    """Advance only after each page. None separates new changes from retries."""
    last = {feed.subject: feed for feed in feeds}
    for feed in feeds:
        waiting = set(cursor.retry.get(feed.key, {}))
        stream = pages(client, feed, cursor, mime_types)
        resumed = cursor.listing and cursor.listing[0] == feed.key and cursor.listing[2]
        for files, step in _available(stream, feed.key, None if resumed else refused):
            yield feed, files
            waiting.difference_update(file["id"] for file in files)
            step()
        # A failed export is independent of the change token. Recheck
        # only those files the feed has not already brought up to date.
        waiting.intersection_update(cursor.retry.get(feed.key, {}))
        if waiting and feed.key not in refused:
            yield feed, None
            again = []
            for root in sorted(waiting):
                try:
                    file = client.get(
                        feed.subject, f"files/{root}", fields=FILE_FIELDS, supportsAllDrives="true"
                    )
                except ApiError as error:
                    if error.refused or (error.exhausted and 500 <= error.status < 600):
                        continue
                    raise
                if file.get("id") != root:
                    raise ValueError("google_drive_listing_invalid")
                again.append(file)
                if len(again) == PAGE_SIZE:
                    yield feed, again
                    again = []
            if again:
                yield feed, again
        if last[feed.subject] is feed:
            client.release(feed.subject)


class Folders:
    """The `scope.folders` rule: a file is in scope when one of its ancestors
    is a configured folder. Parents are looked up once per run and user; an
    ancestor the user cannot read ends the walk out of scope."""

    def __init__(self, client: Client, folders: Sequence[str]) -> None:
        self._client = client
        self._lock = threading.RLock()
        self._budget = Budget()
        self._folders = frozenset(folders)
        self._parents: dict[tuple[str, str], str | None] = {}
        #: Whether the folder disables inherited permissions; None: unreadable.
        self._limits: dict[tuple[str, str], bool | None] = {}

    def __bool__(self) -> bool:
        return bool(self._folders)

    def _remember(
        self, key: tuple[str, str], parent: str | None, limits: tuple[bool | None, ...]
    ) -> None:
        previous = None
        if key in self._parents:
            old_limits = (self._limits[key],) if key in self._limits else ()
            previous = [key, self._parents[key], old_limits]
        self._budget.add([key, parent, limits], entries=int(previous is None), previous=previous)
        self._parents[key] = parent
        if limits:
            self._limits[key] = limits[0]
        else:
            self._limits.pop(key, None)

    def _parent(self, feed: Feed, folder: str, limits: bool = False) -> str | None:
        """Read a missing parent and, when requested, its inheritance flag."""
        with self._lock:
            key = (feed.subject, folder)
            if key not in self._parents or (limits and key not in self._limits):
                fields = "parents,inheritedPermissionsDisabled" if limits else "parents"
                flags: tuple[bool | None, ...] = ()
                try:
                    body = self._client.get(
                        feed.subject, f"files/{folder}", fields=fields, supportsAllDrives="true"
                    )
                    if limits:
                        flags = (bool(body.get("inheritedPermissionsDisabled")),)
                except ApiError as error:
                    if error.transient or error.status not in (403, 404):
                        raise
                    body = {}
                    flags = (None,)
                self._remember(key, (body.get("parents") or [None])[0], flags)
            return self._parents[key]

    def learn(self, feed: Feed, folder: dict[str, Any]) -> None:
        """Replace retained evidence, without charging discarded resource fields."""
        with self._lock:
            flags = (
                (bool(folder["inheritedPermissionsDisabled"]),)
                if "inheritedPermissionsDisabled" in folder
                else ()
            )
            self._remember(
                (feed.subject, folder["id"]), (folder.get("parents") or [None])[0], flags
            )

    def limited(self, feed: Feed, file: dict[str, Any]) -> bool:
        with self._lock:
            """Whether a folder above the file disables inherited permissions (a
            limited-access folder), or cannot be read: the drive's members are
            then not known to reach the file."""
            parent = (file.get("parents") or [None])[0]
            for _ in range(MAX_DEPTH):
                if parent is None or parent == feed.drive_id:
                    return False
                above = self._parent(feed, parent, limits=True)
                if self._limits[feed.subject, parent] is not False:
                    return True
                parent = above
            return True

    def contain(self, feed: Feed, file: dict[str, Any]) -> bool:
        with self._lock:
            if not self._folders:
                return True
            if file.get("mimeType") == FOLDER and file["id"] in self._folders:
                return True
            parent = (file.get("parents") or [None])[0]
            for _ in range(MAX_DEPTH):
                if parent is None:
                    return False
                if parent in self._folders:
                    return True
                parent = self._parent(feed, parent)
            return False
