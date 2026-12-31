"""One SharePoint Online site by Graph ID or a selection of site paths."""

import re

from .._graph_access import Settings as Settings
from ..config import ConfigError, ConfigModel, setting
from ..onedrive.config import Drive as Library

GUID = r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"
HOST = r"(?:[a-zA-Z0-9][a-zA-Z0-9-]{0,62}\.)+[a-zA-Z]{2,63}"
_PATH = r"^(?:\*|/|(?:/[^/\\:#%\x00-\x1f\x7f]+)+)$"


def valid_site(site: str) -> bool:
    return len(site.partition(",")[0]) <= 253 and bool(re.fullmatch(f"{HOST},{GUID},{GUID}", site))


class Scope(ConfigModel):
    site_id: str | None = setting(
        description="Graph site ID (hostname,site collection GUID,web GUID)", default=None
    )
    library: Library | None = setting(
        description="Also read a folder or tree from one document library on this site",
        default=None,
    )
    sites: tuple[str, ...] | None = setting(
        description="Site paths or globs, * for all public group sites", min_items=1, default=None
    )
    exclude: tuple[str, ...] | None = setting(
        description="Site paths or globs to omit", default=None
    )
    include_documents: bool | None = setting(
        description="Also extract PDF and Office files in sites mode", default=None
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        for key in ("sites", "exclude"):
            schema["properties"][key]["items"]["pattern"] = _PATH
        return {
            **schema,
            "oneOf": [{"required": ["site_id"]}, {"required": ["sites"]}],
            "dependentRequired": {
                "library": ["site_id"],
                "exclude": ["sites"],
                "include_documents": ["sites"],
            },
        }

    def __post_init__(self):
        if (self.site_id is None) == (self.sites is None):
            raise ConfigError("scope", "set exactly one of site_id or sites")
        if self.site_id is not None:
            if not valid_site(self.site_id):
                raise ConfigError("scope.site_id", "expected a full Microsoft Graph site ID")
            if self.exclude is not None or self.include_documents is not None:
                raise ConfigError("scope", "exclude and include_documents require sites")
        elif self.library is not None:
            raise ConfigError("scope.library", "requires site_id")
        for path in (self.sites or ()) + (self.exclude or ()):
            if not re.fullmatch(_PATH, path) or set(path.split("/")) & {".", ".."}:
                raise ConfigError("scope", "expected a site path or glob")
