"""HTTP transport for scan-based providers."""

from contextlib import contextmanager
from urllib.parse import urlsplit

from . import _http


@contextmanager
def client(origin, headers):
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
        yield _Client(session, origin)


class _Client:
    """Access tokens stay on trusted API origins. Only read operations may be retried."""

    def __init__(self, session, origin):
        self.session = session
        self.origin = origin
        self.pages = 0

    @_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
    def get(self, path, *, params, _retry):
        self.pages += 1
        if self.pages > _http.MAX_PAGES or not path.startswith("/"):
            raise ValueError("invalid_page")
        with _http.response(self.session, "GET", self.origin + path, params=params) as response:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
