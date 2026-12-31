"""OneDrive folder or tree addressed by Microsoft Graph IDs."""

import re

from .._files import SubtreeScope
from .._graph_access import Settings as Settings
from ..config import ConfigError, setting

GRAPH_ID = r"^[A-Za-z0-9_!-]+$"


def canonical_drive_id(value: str) -> str:
    # Personal drive IDs can differ in hex case between creation and lookup.
    return value.lower() if re.fullmatch(r"[a-fA-F0-9]{16}", value) else value


class Scope(SubtreeScope):
    _folder_field = "folder_id"
    drive_id: str = setting(description="OneDrive drive ID", pattern=GRAPH_ID)
    folder_id: str | None = setting(
        description="Folder driveItem ID. Omit for the whole drive",
        pattern=GRAPH_ID,
        default=None,
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        schema["properties"]["folder_id"]["not"] = {"pattern": "^[Rr][Oo][Oo][Tt]$"}
        return schema

    def __post_init__(self):
        super().__post_init__()
        object.__setattr__(self, "drive_id", canonical_drive_id(self.drive_id))
        if self.folder_id is not None and self.folder_id.lower() == "root":
            raise ConfigError("scope.folder_id", "expected a folder ID")
