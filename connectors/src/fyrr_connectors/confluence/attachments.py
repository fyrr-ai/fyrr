"""Versioned files belonging to a Confluence Cloud page."""

import re
from dataclasses import dataclass
from functools import partial

from .. import _http
from .._attachments import MEDIA_TYPE, download, supported
from .._snapshot import File
from ..local_files import _fit
from ..validate import MAX_METADATA_VALUE_BYTES


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(api, path, size, *, _retry):
    with api.response("GET", path, _retry) as response:
        if response.status_code == 302:
            api.count_request()
        return download(response, _retry, size, ValueError("confluence_attachment_invalid"))


@dataclass(frozen=True)
class _Attachment(File):
    space_id: str | None

    def stamp(self, readers, limits) -> str:
        stamp = super().stamp(readers, limits)
        return f"{stamp}-{self.space_id}" if self.space_id else stamp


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
            or not MEDIA_TYPE.fullmatch(media)
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ValueError("confluence_attachment_invalid") from None
    identity = "att" + identity.removeprefix("att")
    path = (
        f"/ex/confluence/{cloud}/wiki/rest/api/content/{page}"
        f"/child/attachment/{identity}/download?version={version}"
    )
    kind = media.partition(";")[0].lower()
    return _Attachment(
        f"confluence:{cloud}:attachment:{identity}",
        "confluence-attachment",
        parent.source_uri,
        f"{_fit(parent.title, MAX_METADATA_VALUE_BYTES // 2)} · {title}",
        space_id=parent.space_id,
        project=parent.space_name or parent.project,
        status="current",
        version=f"{version}:{kind}",
        size=size if supported(title, kind) else None,
        read=partial(_download, api, path, size),
    )
