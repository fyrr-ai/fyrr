"""OneDrive folder or tree addressed by Microsoft Graph IDs."""

import re

from .._files import FileScope
from .._graph_access import Settings as Settings
from ..config import ConfigError, setting

GRAPH_ID = r"^[A-Za-z0-9_!-]+$"


def canonical_drive_id(value: str) -> str:
    # Personal drive IDs can differ in hex case between creation and lookup.
    return value.lower() if re.fullmatch(r"[a-fA-F0-9]{16}", value) else value


class Scope(FileScope):
    drive_id: str = setting(description="OneDrive drive ID", pattern=GRAPH_ID)
    folder_id: str | None = setting(
        description="Folder driveItem ID. Omit for the whole drive",
        pattern=GRAPH_ID,
        default=None,
    )
    include_subfolders: bool = setting(
        description="Read the tree below the folder or drive root", default=False
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        schema["properties"]["folder_id"]["not"] = {"pattern": "^[Rr][Oo][Oo][Tt]$"}
        return {
            **schema,
            "if": {
                "required": ["include_subfolders"],
                "properties": {"include_subfolders": {"const": True}},
            },
            "else": {"required": ["folder_id"]},
        }

    def __post_init__(self):
        if not re.fullmatch(GRAPH_ID, self.drive_id):
            raise ConfigError("scope.drive_id", "expected a drive ID")
        object.__setattr__(self, "drive_id", canonical_drive_id(self.drive_id))
        if self.folder_id is None:
            if not self.include_subfolders:
                raise ConfigError("scope.folder_id", "required unless include_subfolders is true")
        elif not re.fullmatch(GRAPH_ID, self.folder_id) or self.folder_id.lower() == "root":
            raise ConfigError("scope.folder_id", "expected a folder ID")
