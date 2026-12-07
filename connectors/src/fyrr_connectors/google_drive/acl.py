"""Reading a file's readers: its permission list, and a shared drive's members."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from ..connector import DocumentPermission
from .client import ApiError
from .feeds import Feed
from .permissions import PERMISSION_FIELDS, readers, revision

if TYPE_CHECKING:
    from .connector import GoogleDrive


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


def document_permission(
    connector: GoogleDrive, feed: Feed, file: dict[str, Any], drives: dict[str, frozenset[str]]
) -> DocumentPermission | None:
    """The file's readers; None when it vanished since the change was
    read. Any other failed read raises: nothing is derived from it."""
    listed = file.get("permissions")
    if (
        feed.drive_id is not None
        or listed is None
        or {p.get("id") for p in listed} != set(file.get("permissionIds") or ())
    ):
        try:
            listed = listed_permissions(connector, feed.subject, file["id"])
        except ApiError as error:
            if error.transient or error.status != 404:
                raise
            return None
    with connector._drives_lock:
        drive = drives.get(feed.drive_id or "")
        tokens, inherits = readers(listed, drive, feed.drive_id)
        if drive is not None and not inherits:
            # A member left since the drive was read, or a limited-access folder.
            drive = drives[feed.drive_id or ""] = frozenset(
                permission["id"] for permission in drive_permissions(connector, feed.drive_id or "")
            )
            tokens, inherits = readers(listed, drive, feed.drive_id)
    # The list states the inheritance; a folder above may still cut it.
    inherits = inherits and not connector._folders.limited(feed, file)
    containers = [feed.drive_id] if inherits and feed.drive_id else []
    return DocumentPermission(
        root_id=file["id"],
        permission_revision=revision(tokens, containers),
        readers=tokens,
        containers=containers,
    )
