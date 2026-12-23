"""Reading a file's readers: its permission list, and a shared drive's members."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ..connector import DocumentPermission
from .client import ApiError
from .feeds import CAPABILITIES, MANAGER, PAGE_SIZE, Feed, rank
from .permissions import PERMISSION_FIELDS, elsewhere, readers, revision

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


def drive_members(connector: GoogleDrive, drive_id: str) -> list[dict[str, Any]]:
    """The drive's members, read as the administrator; none for a drive of
    another organization, whose members its own administrator alone may read."""
    try:
        return drive_permissions(connector, drive_id)
    except ApiError as error:
        if error.transient or error.status not in (403, 404):
            raise
        if connector._domain_drives is None:
            # Raises too if the administrator lost the privilege: no drive is hidden then.
            pages = connector._client.pages(
                connector._admin,
                "drives",
                useDomainAdminAccess="true",
                pageSize=PAGE_SIZE,
                fields="nextPageToken,drives(id)",
            )
            connector._domain_drives = frozenset(
                drive["id"] for page in pages for drive in page.get("drives", [])
            )
        if drive_id in connector._domain_drives:
            raise
        return []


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
    connector: GoogleDrive, feed: Feed, file: dict[str, Any], drives: dict[str, frozenset[str]]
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
        if not listed:
            return DocumentPermission(root_id=file["id"], permission_revision=UNREAD, readers=())
    with connector._drives_lock:
        drive = drives.get(feed.drive_id or "")
        tokens, inherits = readers(listed, drive, feed.drive_id)
        if drive and not inherits:
            # A member left since the drive was read, or a limited-access folder.
            drive = drives[feed.drive_id or ""] = frozenset(
                permission["id"] for permission in drive_permissions(connector, feed.drive_id or "")
            )
            tokens, inherits = readers(listed, drive, feed.drive_id)
    # The list states the inheritance; a folder above may still cut it.
    inherits = inherits and not connector._folders.limited(feed, file)
    containers = [feed.drive_id] if inherits and feed.drive_id else []
    # While the drive's members are unknown, so is that nobody may read the file.
    unknown = drive is not None and not drive and not tokens
    return DocumentPermission(
        root_id=file["id"],
        permission_revision=UNREAD if unknown else revision(tokens, containers),
        readers=tokens,
        containers=containers,
    )
