"""The `settings` and `scope` tables of a Google Drive source."""

from ..config import ORIGIN, ConfigModel, Secret, secret, setting

#: The default extension set stays limited to native Google files.
NATIVE_TYPES = {
    "gdoc": "application/vnd.google-apps.document",
    "gsheet": "application/vnd.google-apps.spreadsheet",
    "gslides": "application/vnd.google-apps.presentation",
}
DOCUMENT_TYPES = {
    "pdf": "application/pdf",
    "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
}
MIME_TYPES = {**NATIVE_TYPES, **DOCUMENT_TYPES, "csv": "text/csv", "txt": "text/plain"}
UPLOAD_ALIASES = {"application/csv": "csv"}
UPLOADS = {
    mime: ext for ext, mime in MIME_TYPES.items() if ext not in NATIVE_TYPES
} | UPLOAD_ALIASES
ALL_DRIVES = "*"


class Settings(ConfigModel):
    service_account: Secret = secret(
        description="Service-account key JSON. Reading as a user needs domain-wide delegation"
    )
    admin_email: str | None = setting(
        description="Directory administrator the sync impersonates; required for sync, "
        "unused for fixed",
        default=None,
    )
    api_endpoint: str = setting(
        description="Google API base URL; change it only for a test fake or a proxy",
        default="https://www.googleapis.com",
        pattern=ORIGIN,
    )


class Scope(ConfigModel):
    my_drive: bool = setting(
        description="My Drive files shared with the service account or owned by the selected users",
        default=True,
    )
    shared_drives: list[str] = setting(
        description='Shared-drive IDs, or "*" for every accessible drive',
        default_factory=lambda: [ALL_DRIVES],
    )
    shared_with_me: bool = setting(
        description="Files in the owners' Drive that someone else owns; needs fixed "
        "permissions, a sync connection is refused",
        default=False,
    )
    owners: list[str] = setting(
        description="User e-mails whose Drive is read. Empty reads as the service account "
        "with fixed permissions, or as every active directory user with sync",
        default_factory=list,
    )
    folders: list[str] = setting(
        description="Folder IDs; only files beneath them are in scope. Empty: no restriction",
        default_factory=list,
    )
    extensions: list[str] = setting(
        description="File types to read: " + ", ".join(MIME_TYPES),
        default_factory=lambda: list(NATIVE_TYPES),
        min_items=1,
    )
