"""File formats and the signed media boundary shared by Atlassian Cloud sources."""

import re

from . import _http
from .google_drive.config import DOCUMENT_TYPES

MEDIA_TYPE = re.compile(r"[a-zA-Z0-9!#$&^_.+-]+/[a-zA-Z0-9!#$&^_.+-]+(?:;[^\r\n]*)?")
_TYPES = {
    **DOCUMENT_TYPES,
    "txt": "text/plain",
    "md": "text/markdown",
    "markdown": "text/markdown",
    "csv": "text/csv",
    "html": "text/html",
    "htm": "text/html",
}


def _body(response, retry, size, error):
    if response.status_code in (403, 404, 410):
        return None
    if response.status_code != 200:
        return _http.json_response(response, retry, ValueError, _http.MAX_RESPONSE)
    data = _http.read_body(response, size, error)
    if len(data) != size:
        raise error
    return data


def location(response):
    url = response.headers.get("Location", "")
    if not re.fullmatch(r"https://api\.media\.atlassian\.com/[^#\\\s]+", url):
        raise ValueError("invalid_download_redirect")
    return url


def download(response, retry, size, error, *, redirects=(302,)):
    if response.status_code not in redirects:
        return _body(response, retry, size, error)
    url = location(response)
    # Keep gateway credentials, cookies and .netrc out of the signed request.
    with _http.session() as anonymous:
        anonymous.auth = lambda request: request
        with _http.response(anonymous, "GET", url) as response:
            return _body(response, retry, size, error)


def supported(title, kind):
    suffix = title.lower().rpartition(".")[2] if "." in title else ""
    return suffix in _TYPES and (
        kind in (_TYPES[suffix], "application/octet-stream")
        or (kind == "text/plain" and suffix not in DOCUMENT_TYPES)
        or (kind == "application/csv" and suffix == "csv")
    )
