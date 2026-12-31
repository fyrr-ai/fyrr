"""One public Help Center locale and sections, or Support tickets."""

from typing import Literal

from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting


class Profile(Principal):
    access_token: Secret = secret(description="Reader's Zendesk OAuth access token")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    api_endpoint: str = setting(
        description="Brand-specific Zendesk HTTPS origin without a path",
        pattern=ORIGIN,
    )
    access_token: Secret | None = secret(
        description="Agent OAuth token with tickets:read for ticket sources",
        required=False,
    )

    def __post_init__(self):
        if self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = {self.access_token, *(p.access_token for p in self.profiles)}
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")


class Scope(ConfigModel):
    locale: str | None = setting(
        default=None,
        description="Lowercase Help Center locale, e.g. en-us",
        pattern="^[a-z]{2,3}(-[a-z0-9]{2,8}){0,3}$",
    )
    sections: list[Literal["*"]] | None = setting(
        description='Set ["*"] to read all public articles in the locale',
        default=None,
        min_items=1,
        max_items=1,
    )
    section_ids: list[int] | None = setting(
        description="Unique numeric Help Center section IDs",
        default=None,
        min_items=1,
        max_items=64,
    )
    tickets: list[Literal["*"]] | None = setting(
        description='Set ["*"] to export all tickets with fixed readers',
        default=None,
        min_items=1,
        max_items=1,
    )
    since_days: int | None = setting(
        description="Days to look back on the initial ticket export",
        default=None,
        minimum=1,
        maximum=365,
    )
    ticket_ids: list[int] | None = setting(
        description="Unique Support ticket IDs instead of Help Center sections",
        default=None,
        min_items=1,
        max_items=64,
    )

    def __post_init__(self):
        if self.tickets is not None:
            if any(
                x is not None
                for x in (self.ticket_ids, self.locale, self.sections, self.section_ids)
            ):
                raise ConfigError("scope.tickets", "cannot combine with ticket_ids or Help Center")
            return
        if self.since_days is not None:
            raise ConfigError("scope.since_days", 'requires tickets = ["*"]')
        if self.sections is not None:
            if self.section_ids is not None or self.ticket_ids is not None:
                raise ConfigError("scope.sections", "cannot combine with section_ids or ticket_ids")
            if self.locale is None:
                raise ConfigError("scope.locale", "required for sections")
            return
        if self.ticket_ids is not None:
            if self.locale is not None or self.section_ids is not None:
                raise ConfigError("scope.ticket_ids", "cannot combine tickets and Help Center")
            name, ids = "ticket_ids", self.ticket_ids
        else:
            if self.locale is None or self.section_ids is None:
                raise ConfigError(
                    "scope", "set locale with sections or section_ids, or set tickets or ticket_ids"
                )
            name, ids = "section_ids", self.section_ids
        if len(set(ids)) != len(ids) or not all(0 < i < 1 << 63 for i in ids):
            raise ConfigError(f"scope.{name}", "must be unique positive 64-bit IDs")
