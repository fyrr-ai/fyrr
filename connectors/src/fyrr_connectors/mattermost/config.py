"""One public channel or a selection of Mattermost team channels."""

from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

ID = r"^[a-z0-9]{26}$"


class Settings(ConfigModel):
    api_endpoint: str = setting(description="Mattermost origin without /api/v4", pattern=ORIGIN)
    token: Secret = secret(description="Mattermost access token environment reference")


class Scope(ConfigModel):
    channel_id: str | None = setting(description="Public channel ID", pattern=ID, default=None)
    team_id: str | None = setting(description="Mattermost team ID", pattern=ID, default=None)
    include: tuple[str, ...] | None = setting(
        description="Channel IDs or public channel name globs",
        min_items=1,
        max_items=64,
        default=None,
    )
    exclude: tuple[str, ...] | None = setting(
        description="Excluded channel IDs or name globs", max_items=64, default=None
    )

    @classmethod
    def json_schema(cls) -> dict:
        schema = super().json_schema()
        schema["oneOf"] = [
            {"required": ["channel_id"], "maxProperties": 1},
            {"required": ["team_id", "include"], "not": {"required": ["channel_id"]}},
        ]
        for field in ("channel_id", "team_id"):
            schema["properties"][field]["not"] = {"pattern": "\n"}
        for field in ("include", "exclude"):
            schema["properties"][field]["items"].update(
                {"minLength": 1, "maxLength": 128, "not": {"pattern": r"[\u0000/\\\[\]]"}}
            )
        return schema

    def __post_init__(self):
        if self.channel_id is not None:
            if len(self.channel_id) != 26:
                raise ConfigError("scope.channel_id", "expected a Mattermost channel ID")
            if self.team_id is not None or self.include is not None or self.exclude is not None:
                raise ConfigError("scope", "channel_id must stand alone")
            return
        if not self.team_id or len(self.team_id) != 26 or not self.include:
            raise ConfigError("scope", "set channel_id or both team_id and include")
        for field, values in (("include", self.include), ("exclude", self.exclude or ())):
            if any(
                not value or len(value.encode()) > 128 or any(c in value for c in "\x00/\\[]")
                for value in values
            ):
                raise ConfigError(f"scope.{field}", "must contain bounded IDs or simple name globs")
