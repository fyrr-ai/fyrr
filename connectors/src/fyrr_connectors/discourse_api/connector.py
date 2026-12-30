"""Fixed readers of a forum that requires login."""

from contextlib import contextmanager

from ..discourse.connector import Forum
from .config import Settings


class DiscourseApi(Forum[Settings]):
    Settings = Settings

    def __init__(self, context):
        if context.permissions != "fixed":
            raise ValueError("fixed_readers_required")
        super().__init__(context)

    @contextmanager
    def _client(self):
        settings = self.context.settings
        key = settings.api_key.reveal()
        if not key.isascii() or not key.isprintable() or " " in key:
            raise ValueError("discourse_login_invalid")
        with super()._client() as api:
            api.session.headers.update({"Api-Key": key, "Api-Username": settings.api_username})
            # A public forum can still serve posts if a proxy drops both headers.
            data = api.get("/session/current.json", params={})
            if (
                not isinstance(data, dict)
                or data.keys() != {"current_user"}
                or not isinstance(user := data["current_user"], dict)
                or user.get("staff") is not False
                or not isinstance(name := user.get("username"), str)
                or name.lower() != settings.api_username.lower()
            ):
                raise ValueError("discourse_login_invalid")
            scopes = api.get("/session/scopes.json", params={})
            match scopes:
                case {"scopes": [{"resource": "global", "action": "read"}]} if len(scopes) == 1:
                    yield api
                case _:
                    raise ValueError("discourse_login_invalid")
