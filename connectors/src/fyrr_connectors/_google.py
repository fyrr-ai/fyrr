"""One Google service account for content, separate pasted tokens for readers."""

import json
import re
from functools import partial
from types import SimpleNamespace

from ._profiles import Principal, profiles
from .config import ConfigError, ConfigModel, Secret, secret

_TOKEN_URI = "https://oauth2.googleapis.com/token"


class Profile(Principal):
    access_token: Secret = secret(description="Reader's own Google OAuth access token")


class GoogleSettings(ConfigModel):
    api_endpoint: str
    profiles: list[Profile] = profiles()
    access_token: Secret | None = secret(description="Google OAuth access token", required=False)
    service_account: Secret | None = secret(description="Service account key JSON", required=False)

    def __post_init__(self):
        if (self.access_token is None) == (self.service_account is None):
            raise ConfigError("settings", "set exactly one of access_token or service_account")
        if not self.api_endpoint.isprintable():
            raise ConfigError("settings.api_endpoint", "expected an API origin")
        if self.service_account and self.api_endpoint != type(self).api_endpoint:
            raise ConfigError("settings.api_endpoint", "use the default API with service_account")
        if any(p.user_id != p.user_id.strip() for p in self.profiles):
            raise ConfigError("settings.profiles.user_id", "unexpected whitespace")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        tokens = {
            self.access_token or self.service_account,
            *(p.access_token for p in self.profiles),
        }
        if len(tokens) != 1 + len(self.profiles):
            raise ConfigError("settings.profiles", "use a dedicated token for each account")

    def sessions(self, *scopes: str, subject=None, quota=None, headers=None, invalid_token=None):
        """Share the token across walks of this connector, never across profiles."""
        from ._snapshot_http import client

        headers = dict(headers or {})
        token = None
        if self.access_token:
            value = self.access_token.reveal()
            if not re.fullmatch(r"[!-~]+", value):
                raise invalid_token or ConfigError("settings.access_token", "invalid Google token")
            headers["Authorization"] = f"Bearer {value}"
        else:
            assert self.service_account
            token = ServiceToken(self.service_account, scopes, subject)
        return partial(client, self.api_endpoint, headers, quota=quota, token=token)


class ServiceToken:
    def __init__(self, key: Secret, scopes: tuple[str, ...], subject: str | None):
        from google.oauth2 import service_account

        from . import _http

        try:
            info = json.loads(key.reveal())
            if (
                not isinstance(info, dict)
                or info.get("token_uri") != _TOKEN_URI
                or info.get("universe_domain", "googleapis.com") != "googleapis.com"
            ):
                raise ValueError
            self.credentials = service_account.Credentials.from_service_account_info(
                info,
                scopes=["https://www.googleapis.com/auth/" + s for s in scopes],
                subject=subject,
            )
        except (ValueError, TypeError, AttributeError):
            raise _http.ApiError("google_service_account_invalid", status=401) from None

    def __call__(self, refresh: bool) -> str:
        from google.auth.credentials import TokenState

        if refresh or self.credentials.token_state != TokenState.FRESH:
            self.credentials.token = None
            self.credentials.refresh(_exchange)
        return self.credentials.token


def _exchange(url, method, body, headers, **kwargs):
    """Run google-auth's signed grant with the same bounds as a Graph login."""
    from . import _http

    invalid = ValueError("google_token_invalid")
    if url != _TOKEN_URI or method != "POST":
        raise invalid
    with _http.session(headers) as login:
        login.auth = lambda request: request
        with _http.response(login, method, url, data=body) as response:
            status = response.status_code
            if status in (400, 401):
                raise _http.ApiError("google_token_refused", status=401)
            if status != 200:
                raise _http.ApiError("http_failure", status=status)
            raw = _http.read_body(response, 64 << 10, invalid)
    data = _http.decode_json(raw, invalid)
    if (
        not isinstance(data, dict)
        or "error" in data
        or not isinstance(token := data.get("access_token"), str)
        or not re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", token)
        or type(seconds := data.get("expires_in")) is not int
        or not 0 < seconds <= 2**31 - 1
    ):
        raise invalid
    return SimpleNamespace(status=status, data=raw)
