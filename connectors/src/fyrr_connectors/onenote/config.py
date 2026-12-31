"""A single OneNote section in a named owner's notebooks."""

from .._graph_access import TokenSettings as Settings
from ..config import ConfigModel, setting

__all__ = ["ID", "Scope", "Settings"]

ID = r"^[A-Za-z0-9][A-Za-z0-9!._~-]{0,479}$"


class Scope(ConfigModel):
    owner_id: str = setting(
        description="Microsoft Entra object ID of the notebook owner",
        pattern=r"^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$",
    )
    section_id: str = setting(description="OneNote section ID", pattern=ID)
