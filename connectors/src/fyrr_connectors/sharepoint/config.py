"""One SharePoint Online site identified by its full Microsoft Graph ID."""

import re

from .._graph_access import Settings as Settings
from ..config import ConfigError, ConfigModel, setting
from ..onedrive.config import Scope as Library

GUID = r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"


class Scope(ConfigModel):
    site_id: str = setting(description="Graph site ID (hostname,site collection GUID,web GUID)")

    library: Library | None = setting(
        description="Also read a folder or tree from one document library on this site",
        default=None,
    )

    def __post_init__(self):
        host = r"(?:[a-zA-Z0-9][a-zA-Z0-9-]{0,62}\.)+[a-zA-Z]{2,63}"
        if len(self.site_id.partition(",")[0]) > 253 or not re.fullmatch(
            f"{host},{GUID},{GUID}", self.site_id
        ):
            raise ConfigError("scope.site_id", "expected a full Microsoft Graph site ID")
