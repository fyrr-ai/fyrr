"""HTTP transport for scan-based providers."""

import re
from contextlib import contextmanager
from datetime import UTC, datetime
from time import monotonic

from . import _http
from .config import ORIGIN, Secret


class OAuthToken:
    """Renew a bearer in memory from a reusable grant on a fixed token endpoint."""

    def __init__(
        self,
        provider: str,
        url: str,
        *,
        basic: tuple[str, Secret] | None = None,
        all_errors_refused: bool = False,
        **fields: str | Secret,
    ):
        self.basic = basic
        self.provider = provider
        self.url = url
        self.all_errors_refused = all_errors_refused
        self.fields = fields
        self._token = ""
        self._renew_at = 0.0

    def __call__(self, refresh: bool) -> str:
        now = monotonic()
        if not refresh and self._token and now < self._renew_at:
            return self._token
        if self.provider == "graph" and (budget := _http.source_check_budget()):
            # A source check reserves the Graph request separately and never
            # retries a rejected bearer. Sync counts each request at send time.
            if refresh:
                raise _http.ApiError("http_failure", status=401)
            budget.consume()
        self._token = ""
        form = {
            key: value.reveal() if isinstance(value, Secret) else value
            for key, value in self.fields.items()
        }
        # Never send API headers, cookies or .netrc credentials to the token endpoint.
        with _http.session() as login:
            if self.basic:
                login.auth = (self.basic[0], self.basic[1].reveal())
            else:
                login.auth = lambda request: request
            with _http.response(login, "POST", self.url, data=form) as response:
                if response.status_code != 200:
                    if self.all_errors_refused:
                        status = 401 if response.status_code == 400 else response.status_code
                        raise _http.ApiError(f"{self.provider}_token_refused", status=status)
                    if response.status_code in (400, 401):
                        raise _http.ApiError(f"{self.provider}_token_refused", status=401)
                    raise _http.ApiError("http_failure", status=response.status_code)
                invalid = ValueError(f"{self.provider}_token_invalid")
                raw = _http.read_body(response, 64 << 10, invalid)
        self._token, seconds = _http.bearer_token(
            raw, invalid, salesforce=self.provider == "salesforce"
        )
        self._renew_at = now + seconds - min(60, seconds / 10)
        return self._token


def parse_iso_utc(raw: object, *, error: str) -> datetime:
    """Parse an offset-aware ISO-8601 timestamp into UTC or raise ValueError(error)."""
    if not isinstance(raw, str):
        raise ValueError(error)
    try:
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            raise ValueError
        return dt.astimezone(UTC)
    except (ValueError, OverflowError):
        raise ValueError(error) from None


def bearer_client(settings, attr: str = "token", *, prefix: str = "Bearer ", accept: bool = False):
    headers = {"Authorization": f"{prefix}{getattr(settings, attr).reveal()}"}
    if accept:
        headers["Accept"] = "application/json"
    return client(settings.api_endpoint, headers)


@contextmanager
def client(origin, headers, *, quota=None, token=None, content_origin=None):
    """`quota`: the context of a source whose API has a quota per minute. With fixed readers a
    request waits for it. A permissions run that waits for one reader would hold up the
    revocations of the others."""
    origin = origin.rstrip("/")
    if not re.fullmatch(ORIGIN, origin) or (
        content_origin is not None and not re.fullmatch(ORIGIN, content_origin)
    ):
        raise ValueError("invalid_api_endpoint")
    with _http.session(headers) as session:
        # Keep proxy and CA settings, but never let .netrc supply or replace credentials.
        session.auth = lambda request: request
        yield _Client(
            session,
            origin,
            quota is not None and quota.permissions == "fixed",
            token,
            content_origin,
        )


class _Client:
    """Access tokens stay on trusted API origins. Only read operations may be retried."""

    def __init__(self, session, origin, quota, token, content_origin):
        self.content_origin = content_origin or origin
        self.token = token
        self.session = session
        self.origin = origin
        self.quota = quota
        self.pages = 0

    def get(self, path, *, params, rate_limit_wait=None):
        return self._request("GET", path, params=params, rate_limit_wait=rate_limit_wait)[0]

    def get_with_headers(self, path, *, params):
        return self._request("GET", path, params=params)

    def post_read(self, path, *, json, rate_limit_wait=None):
        """Only for read-only operations safe to repeat after a lost response."""
        return self._request("POST", path, json=json, rate_limit_wait=rate_limit_wait)[0]

    def response(self, method, path, retry, *, download=False, **kwargs):
        origin = self.content_origin if download else self.origin
        if not path.startswith("/"):
            raise ValueError("invalid_page")
        return self.trusted_response(method, origin + path, retry, **kwargs)

    def count_request(self) -> None:
        self.pages += 1
        if self.pages > _http.MAX_PAGES:
            raise ValueError("request_limit")

    def trusted_response(self, method, url, retry, **kwargs):
        """The caller must validate the URL before sending credentials to it."""
        refresh = False
        while True:
            self.count_request()
            token = self.token(refresh) if self.token else None
            response = _http.response(self.session, method, url, token, **kwargs)
            if response.status_code != 401 or not self.token or retry.refreshed:
                return response
            response.close()
            refresh = retry.refreshed = True

    @_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
    def _request(self, method, path, *, _retry, rate_limit_wait=None, **kwargs):
        with self.response(method, path, _retry, **kwargs) as response:
            # Normalize missing Retry-After before applying the shared retry budget.
            if (
                response.status_code == 429
                and rate_limit_wait
                and "Retry-After" not in response.headers
            ):
                response.headers["Retry-After"] = str(rate_limit_wait(response.headers))
            data = _http.json_response(
                response, _retry, ValueError, _http.MAX_RESPONSE, quota=self.quota
            )
            if isinstance(data, _http.Retry):
                return data
            return data, response.headers
