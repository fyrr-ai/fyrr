"""Reading a file's readers: its permission list, and a shared drive's members."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from google.auth.exceptions import RefreshError

from ..connector import DocumentPermission, plain_address
from .bounds import Budget
from .client import ApiError
from .feeds import CAPABILITIES, MANAGER, PAGE_SIZE, Feed, Restrictions, rank
from .permissions import PERMISSION_FIELDS, elsewhere, member_drives, reader, readers, revision

if TYPE_CHECKING:
    from .connector import GoogleDrive


#: The permission revision of a file whose readers nobody in scope can tell. It has
#: none, but maintenance keeps its text: a later read may name them.
UNREAD = "fyrr:require-proof:v1"


def listed_permissions(
    connector: GoogleDrive, subject: str, file_id: str, **params: Any
) -> list[dict[str, Any]]:
    """The complete permission list, or an error: never a partial one."""
    pages = connector._client.pages(
        subject,
        f"files/{file_id}/permissions",
        supportsAllDrives="true",
        pageSize=100,
        fields=f"nextPageToken,permissions({PERMISSION_FIELDS})",
        **params,
    )
    return [permission for page in pages for permission in page.get("permissions", [])]


def drive_permissions(connector: GoogleDrive, drive_id: str) -> list[dict[str, Any]]:
    return listed_permissions(connector, connector._admin, drive_id, useDomainAdminAccess="true")


def domain_drives(connector: GoogleDrive) -> frozenset[str]:
    """Only the administrator's drive listing identifies the local organization."""
    if isinstance(connector._domain_drives, Exception):
        raise connector._domain_drives
    if connector._domain_drives is None:
        pages = connector._client.pages(
            connector._admin,
            "drives",
            useDomainAdminAccess="true",
            pageSize=PAGE_SIZE,
            fields="nextPageToken,drives(id)",
        )
        ids = set()
        budget = Budget()
        for page in pages:
            for drive in page["drives"]:
                budget.add(drive["id"])
                ids.add(drive["id"])
        connector._domain_drives = frozenset(ids)
    return connector._domain_drives


def drive_members(connector: GoogleDrive, drive_id: str) -> list[dict[str, Any]]:
    """The drive's members, read as the administrator; none for a drive of
    another organization, whose members its own administrator alone may read."""
    try:
        return drive_permissions(connector, drive_id)
    except ApiError as error:
        if error.transient or error.status not in (403, 404):
            raise
        if drive_id in domain_drives(connector):
            raise
        return []


class Domain:
    """Evidence shared by all local drives in one permissions pass."""

    def __init__(self, connector: GoogleDrive) -> None:
        self.connector = connector
        self.users: set[str] = set()
        for email in connector._active:
            if plain_address(email):
                email = email.lower()
                self.users.update((f"usr:{email}", f"grp:domain:{email.split('@')[1]}"))
        self.revision = revision(self.users)
        self.groups: set[str] | None = None
        self.group_revision = ""
        self.groups_unavailable = False

    def read_groups(self) -> None:
        if self.groups is not None:
            return
        budget = Budget()
        groups = set()
        try:
            for group in self.connector._directory_groups():
                budget.add(group)
                if plain_address(group["email"]):
                    groups.add(f"grp:{group['email'].lower()}")
        except (ApiError, RefreshError, ValueError, KeyError, TypeError):
            # No partial list. The next complete one restores eligible shares.
            groups.clear()
            self.groups_unavailable = True
        self.groups = groups
        self.group_revision = revision(groups)


def member_tokens(members: list[dict[str, Any]]) -> dict[str, str]:
    return {
        member["id"]: token
        for member in members
        if isinstance(member["id"], str)
        and member["id"]
        and member.get("type") in ("user", "group")
        and (token := reader(member))
        and any(
            detail.get("permissionType") == "member" and detail.get("inherited") is False
            for detail in member.get("permissionDetails") or ()
        )
    }


class Drive:
    """Full inheritance evidence stays separate from eligible readers."""

    def __init__(self, connector: GoogleDrive, drive_id: str, previous: str) -> None:
        rules = connector._restrictions[drive_id]
        listed = drive_members(connector, drive_id)
        self.ids = frozenset(member["id"] for member in listed)
        self.original_ids = self.ids
        self.members = member_tokens(listed) if rules.members_only else None
        self.original_members = self.members
        self.retry = False
        self.local: Domain | None = None
        self.withheld = self.uses_groups = False
        if rules.domain_only:
            try:
                local = drive_id in domain_drives(connector)
            except (ApiError, RefreshError, ValueError, KeyError, TypeError) as error:
                # Withhold these drives without blocking revokes on the others.
                connector._domain_drives = error
                local = False
            if local:
                if connector._domain is None:
                    connector._domain = Domain(connector)
                self.local = connector._domain
                self.uses_groups = previous.startswith("g:")
            else:
                self.withheld = True
        self.tokens = self.filter(
            sorted(set(self.members.values())) if self.members is not None else readers(listed)[0]
        )
        self.fingerprint = revision(self.tokens)
        if rules.domain_only or rules.members_only:
            inputs = [
                revision(self.ids),
                self.local.revision if self.local else "",
                str(self.withheld),
            ]
            if self.members is not None:
                inputs.append(revision(f"{key}:{value}" for key, value in self.members.items()))
            self.fingerprint = "r:" + revision(self.tokens, inputs)

    def filter(self, tokens: list[str]) -> list[str]:
        if self.withheld:
            return []
        if not self.local:
            return tokens
        if self.uses_groups or any(
            t.startswith("grp:") and not t.startswith("grp:domain:") for t in tokens
        ):
            self.uses_groups = True
            self.local.read_groups()
        groups = self.local.groups or ()
        return [token for token in tokens if token in self.local.users or token in groups]

    def stamp(self) -> str:
        """A drive follows group changes once any file or the drive uses them."""
        # A partial membership decision must be revisited even if the
        # next snapshot matches the first one exactly.
        if self.retry:
            return "g:" if self.uses_groups else "r:"
        if self.uses_groups and self.local:
            return "g:" + revision([self.fingerprint], [self.local.group_revision])
        return self.fingerprint


def file_permissions(
    connector: GoogleDrive, feed: Feed, file_id: str
) -> list[dict[str, Any]] | None:
    """The file's complete permission list; None when it vanished since the
    change was read, empty when a shared drive refuses it to the feed's user and
    no other of its `users` can tell it. Any other failed read raises: nothing is
    derived from it."""
    refused, users = [], feed.users
    if connector._refused:
        users = users[::-1]
    for user in users:
        try:
            listed = listed_permissions(connector, user, file_id)
            # Of a file that left the drive since the change was read, the editor may
            # know the new place, but no later pass follows it here: only what the
            # feed's user is told counts.
            if user == feed.subject or not elsewhere(listed, feed.drive_id):
                return listed
        except ApiError as error:
            refusal = error.status == 403 and error.reason == "insufficientFilePermissions"
            if error.transient or not (error.status == 404 or (refusal and feed.drive_id)):
                raise
            if refusal:
                refused.append(user)
            if user == feed.subject:
                if not refusal:
                    return None
                connector._refused = True
    if feed.rank == MANAGER and feed.editor in refused:
        # A manager sees every list: the next read asks who is one then.
        raise ApiError(403, "insufficientFilePermissions")
    return []


def confirm_editor(connector: GoogleDrive, feed: Feed) -> None:
    """Raise if the feed's editor lost the role while files were refused: the
    next read asks another. An editor is refused the files of a folder with
    limited access that is shared with that user to view."""
    path = f"drives/{feed.drive_id}"
    if rank(connector._client.get(feed.editor, path, fields=CAPABILITIES)) < feed.rank:
        raise ApiError(403, "insufficientFilePermissions")


def document_permission(
    connector: GoogleDrive, feed: Feed, file: dict[str, Any], drives: dict[str, Drive]
) -> DocumentPermission | None:
    """The file's readers; None when it vanished since the change was read."""
    listed = file.get("permissions")
    if (
        feed.drive_id is not None
        or listed is None
        or {p.get("id") for p in listed} != set(file.get("permissionIds") or ())
    ):
        listed = file_permissions(connector, feed, file["id"])
        if listed is None:
            return None
        # A permission list can already describe another drive. Only its
        # own feed can apply that drive's restrictions and membership.
        if not listed or any(
            origin != feed.drive_id and connector._restrictions.get(origin) != Restrictions()
            for origin in member_drives(listed)
        ):
            return DocumentPermission(root_id=file["id"], permission_revision=UNREAD, readers=())
    lost_share = lost_inheritance = False
    with connector._drives_lock:
        drive = drives.get(feed.drive_id or "")
        tokens, inherits = readers(
            listed, drive.ids if drive else None, feed.drive_id, drive.members if drive else None
        )
        if drive and drive.ids and not inherits:
            # A member left since the drive was read, or a limited-access folder.
            refreshed = drive_permissions(connector, feed.drive_id or "")
            drive.ids = frozenset(permission["id"] for permission in refreshed)
            if drive.members is not None:
                current = member_tokens(refreshed)
                drive.members = {
                    key: token for key, token in drive.members.items() if current.get(key) == token
                }
                if drive.members != drive.original_members or not drive.original_ids <= drive.ids:
                    drive.retry = True
            tokens, inherits = readers(listed, drive.ids, feed.drive_id, drive.members)
        if drive:
            tokens = drive.filter(tokens)
            if drive.withheld:
                inherits = False
            elif drive.retry and not tokens:
                original, _ = readers(
                    listed, drive.original_ids, feed.drive_id, drive.original_members
                )
                lost_share = bool(drive.filter(original))
            lost_inheritance = drive.members is not None and not drive.original_ids <= drive.ids
    # The list states the inheritance; a folder above may still cut it.
    inherits = inherits and not connector._folders.limited(feed, file)
    # A refreshed list cannot extend the grant already handed over.
    containers = [feed.drive_id] if inherits and feed.drive_id and not lost_inheritance else []
    if containers and drive and drive.members is not None:
        tokens = []
    # While the drive's members are unknown, so is that nobody may read the file.
    unknown = (
        drive is not None
        and not tokens
        and not containers
        and (
            lost_share
            or (inherits and lost_inheritance)
            or not drive.ids
            or drive.withheld
            or (drive.uses_groups and drive.local and drive.local.groups_unavailable)
        )
    )
    return DocumentPermission(
        root_id=file["id"],
        permission_revision=UNREAD if unknown else revision(tokens, containers),
        readers=tokens,
        containers=containers,
    )
