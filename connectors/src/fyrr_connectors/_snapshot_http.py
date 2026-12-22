"""HTTP transport for scan-based providers."""

from contextlib import contextmanager
from urllib.parse import urlsplit

from . import _http


@contextmanager
def client(origin, headers, *, quota=None):
    """`quota`: the context of a source whose API has a quota per minute. With fixed readers a
    request waits for it. A permissions run that waits for one reader would hold up the
    revocations of the others."""
    origin = origin.rstrip("/")
    url = urlsplit(origin)
    if (
        not url.hostname
        or url.username is not None
        or url.path
        or url.query
        or url.fragment
        or "\\" in origin
        or not (
            url.scheme == "https"
            or (url.scheme == "http" and url.hostname in ("localhost", "127.0.0.1", "::1"))
        )
    ):
        raise ValueError("invalid_api_endpoint")
    with _http.session(headers) as session:
        # Keep proxy and CA settings, but never let .netrc supply or replace credentials.
        session.auth = lambda request: request
        yield _Client(session, origin, quota is not None and quota.permissions == "fixed")


class _Client:
    """Access tokens stay on trusted API origins. Only read operations may be retried."""

    def __init__(self, session, origin, quota):
        self.session = session
        self.origin = origin
        self.quota = quota
        self.pages = 0

    def get(self, path, *, params, rate_limit_wait=None):
        return self._request("GET", path, params=params, rate_limit_wait=rate_limit_wait)[0]

    def get_with_headers(self, path, *, params):
        return self._request("GET", path, params=params)

    def post_read(self, path, *, json):
        """Only for read-only operations safe to repeat after a lost response."""
        return self._request("POST", path, json=json)[0]

    @_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
    def _request(self, method, path, *, _retry, rate_limit_wait=None, **kwargs):
        self.pages += 1
        if self.pages > _http.MAX_PAGES or not path.startswith("/"):
            raise ValueError("invalid_page")
        with _http.response(self.session, method, self.origin + path, **kwargs) as response:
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
