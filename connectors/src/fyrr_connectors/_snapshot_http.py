"""HTTP transport for scan-based providers."""

import re
from contextlib import contextmanager

from . import _http
from .config import ORIGIN


@contextmanager
def client(origin, headers, *, quota=None, token=None):
    """`quota`: the context of a source whose API has a quota per minute. With fixed readers a
    request waits for it. A permissions run that waits for one reader would hold up the
    revocations of the others."""
    origin = origin.rstrip("/")
    if not re.fullmatch(ORIGIN, origin):
        raise ValueError("invalid_api_endpoint")
    with _http.session(headers) as session:
        # Keep proxy and CA settings, but never let .netrc supply or replace credentials.
        session.auth = lambda request: request
        yield _Client(session, origin, quota is not None and quota.permissions == "fixed", token)


class _Client:
    """Access tokens stay on trusted API origins. Only read operations may be retried."""

    def __init__(self, session, origin, quota, token):
        self.token = token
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

    def response(self, method, path, retry, **kwargs):
        refresh = False
        while True:
            self.pages += 1
            if self.pages > _http.MAX_PAGES or not path.startswith("/"):
                raise ValueError("invalid_page")
            token = self.token(refresh) if self.token else None
            response = _http.response(self.session, method, self.origin + path, token, **kwargs)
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
