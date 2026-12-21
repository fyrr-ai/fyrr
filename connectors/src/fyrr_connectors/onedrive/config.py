"""One explicit OneDrive folder, addressed by Microsoft Graph IDs."""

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
    folder_id: str = setting(description="Folder driveItem ID", pattern=GRAPH_ID)

    def __post_init__(self):
        if not re.fullmatch(GRAPH_ID, self.drive_id):
            raise ConfigError("scope.drive_id", "expected a drive ID")
        object.__setattr__(self, "drive_id", canonical_drive_id(self.drive_id))
        if not re.fullmatch(GRAPH_ID, self.folder_id) or self.folder_id.lower() == "root":
            raise ConfigError("scope.folder_id", "expected a folder ID")
