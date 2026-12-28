"""Versioned files belonging to a Confluence Cloud page."""

import re
from functools import partial

from .. import _http
from .._snapshot import File
from ..google_drive.config import DOCUMENT_TYPES
from ..local_files import _fit
from ..validate import MAX_METADATA_VALUE_BYTES

_TYPES = {
    **DOCUMENT_TYPES,
    "txt": "text/plain",
    "md": "text/markdown",
    "markdown": "text/markdown",
    "csv": "text/csv",
    "html": "text/html",
    "htm": "text/html",
}


def _body(response, retry, size):
    if response.status_code in (403, 404, 410):
        return None
    if response.status_code != 200:
        return _http.json_response(response, retry, ValueError, _http.MAX_RESPONSE)
    error = ValueError("confluence_attachment_invalid")
    data = _http.read_body(response, size, error)
    if len(data) != size:
        raise error
    return data


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(api, path, size, *, _retry):
    with api.response("GET", path, _retry) as response:
        if response.status_code != 302:
            return _body(response, _retry, size)
        location = response.headers.get("Location", "")
    if not re.fullmatch(r"https://api\.media\.atlassian\.com/[^#\\\s]+", location):
        raise ValueError("invalid_download_redirect")
    api.pages += 1
    if api.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    # Keep gateway credentials, cookies and .netrc out of the signed request.
    with _http.session() as anonymous:
        anonymous.auth = lambda request: request
        with _http.response(anonymous, "GET", location) as response:
            return _body(response, _retry, size)


def attachment(api, parent, row) -> File | None:
    cloud = parent.settings.cloud_id
    page = parent.root_id.rsplit(":", 1)[1]
    try:
        if row["status"] in ("trashed", "deleted", "archived", "historical", "draft"):
            return None
        identity, title = row["id"], row["title"]
        size, media, version = row["fileSize"], row["mediaType"], row["version"]["number"]
        if (
            row["status"] != "current"
            or row["pageId"] != page
            or not re.fullmatch(r"(?:att)?[1-9][0-9]{0,18}", identity)
            or not isinstance(title, str)
            or not title.strip()
            or "\0" in title
            or type(size) is not int
            or size < 0
            or type(version) is not int
            or version < 1
            or not re.fullmatch(r"[a-zA-Z0-9!#$&^_.+-]+/[a-zA-Z0-9!#$&^_.+-]+(?:;[^\r\n]*)?", media)
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ValueError("confluence_attachment_invalid") from None
    identity = "att" + identity.removeprefix("att")
    path = (
        f"/ex/confluence/{cloud}/wiki/rest/api/content/{page}"
        f"/child/attachment/{identity}/download?version={version}"
    )
    suffix = title.lower().rpartition(".")[2] if "." in title else ""
    kind = media.partition(";")[0].lower()
    supported = suffix in _TYPES and (
        kind in (_TYPES[suffix], "application/octet-stream")
        or (kind == "text/plain" and suffix not in DOCUMENT_TYPES)
        or (kind == "application/csv" and suffix == "csv")
    )
    return File(
        f"confluence:{cloud}:attachment:{identity}",
        "confluence-attachment",
        parent.source_uri,
        f"{_fit(parent.title, MAX_METADATA_VALUE_BYTES // 2)} · {title}",
        project=parent.space_name or parent.project,
        status="current",
        version=f"{version}:{kind}",
        size=size if supported else None,
        read=partial(_download, api, path, size),
    )
