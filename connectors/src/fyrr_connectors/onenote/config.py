"""A single OneNote section in a named owner's notebooks."""

import re

from .._graph_access import TokenSettings as Settings
from ..config import ConfigError, ConfigModel, setting

__all__ = ["ID", "Scope", "Settings"]

ID = r"^[A-Za-z0-9][A-Za-z0-9!._~-]{0,479}$"


class Scope(ConfigModel):
    owner_id: str = setting(
        description="Microsoft Entra object ID of the notebook owner",
        pattern=r"^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$",
    )
    section_id: str = setting(description="OneNote section ID", pattern=ID)

    def __post_init__(self):
        if self.owner_id != self.owner_id.strip():
            raise ConfigError("scope.owner_id", "unexpected whitespace")
        if not re.fullmatch(ID, self.section_id):
            raise ConfigError("scope.section_id", "expected a OneNote section ID")
