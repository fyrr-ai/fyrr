"""SharePoint Online site pages and library files for fixed or delegated readers."""

import re
from collections.abc import Iterator
from datetime import datetime
from urllib.parse import unquote, urlsplit

from .._files import require_documents
from .._graph import pages
from .._graph_access import GraphSnapshot
from .._html import text
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
from ..onedrive.connector import _Document as VersionedDocument
from ..onedrive.connector import folder_files
from .config import GUID, Scope, Settings


def _published_version(page: dict) -> str | None:
    state = page.get("publishingState")
    if page.keys() & {"error", "partial", "truncated", "@odata.nextLink"} or not isinstance(
        state, dict
    ):
        raise ValueError("sharepoint_state_invalid")
    level = state.get("level")
    if level in ("draft", "checkout"):
        return None
    version = state.get("versionId")
    if (
        level != "published"
        or not isinstance(version, str)
        or not re.fullmatch(r"[0-9]+\.[0-9]+", version)
    ):
        raise ValueError("sharepoint_state_invalid")
    if state.get("checkedOutBy") is not None or not re.fullmatch(r"[1-9][0-9]*\.0", version):
        return None
    return version


def _canvas_text(canvas) -> str:
    error = ValueError("sharepoint_canvas_invalid")
    if not isinstance(canvas, dict):
        raise error

    def children(parent: dict, key: str):
        # Expanded collections must be complete before publishing the rendered text.
        if key + "@odata.nextLink" in parent:
            raise error
        return entries(parent.get(key), error)

    columns = [
        column
        for section in children(canvas, "horizontalSections")
        for column in children(section, "columns")
    ]
    vertical = canvas.get("verticalSection")
    if vertical is not None:
        if not isinstance(vertical, dict):
            raise error
        columns.append(vertical)
    blocks = []
    for column in columns:
        for part in children(column, "webparts" if "webparts" in column else "webParts"):
            if part.get("@odata.type") in ("#microsoft.graph.textWebPart", "#oneDrive.textWebPart"):
                html = part.get("innerHtml")
                if not isinstance(html, str):
                    raise error
                blocks.append(text(html))
    return "\n\n".join(filter(None, blocks))


def _path(url: str, site: str) -> str:
    link = urlsplit(url)
    path = unquote(link.path, errors="strict")
    if (
        link.scheme != "https"
        or link.netloc.lower() != site.partition(",")[0]
        or "\\" in path
        or ".." in path.split("/")
    ):
        raise ValueError("sharepoint_url_invalid")
    return path


def _document(page, site: str, prefix: str, identity: str, version: str) -> Document:
    if (
        not isinstance(page, dict)
        or page.get("id") != identity
        or _published_version(page) != version
    ):
        raise ValueError("sharepoint_page_changed")
    try:
        title = page["title"]
        url = page["webUrl"]
        updated = datetime.fromisoformat(page["lastModifiedDateTime"])
        _, collection, web = site.split(",")
        # Graph may omit parentReference or return a single GUID for siteId.
        parent = page.get("parentReference", {}).get("siteId", site)
        if (
            not isinstance(parent, str)
            or parent.lower() not in (site, collection, web)
            or not isinstance(url, str)
            or not _path(url, site).startswith(prefix)
            or not isinstance(title, str)
            or not title.strip()
            or updated.tzinfo is None
        ):
            raise ValueError
    except (AttributeError, KeyError, TypeError, ValueError):
        raise ValueError("sharepoint_page_invalid") from None
    return VersionedDocument(
        etag=version,
        root_id=f"sharepoint:{site}:page:{identity.lower()}",
        source_type="sharepoint-page",
        source_uri=url,
        title=title,
        text=_canvas_text(page.get("canvasLayout")),
        project=site,
        status="published",
        updated_at=updated,
    )


class SharePoint(GraphSnapshot[Scope]):
    Settings = Settings
    Scope = Scope

    def _of_files(self, root: str) -> bool:
        return ":file:" in root

    def documents(self) -> Iterator[Document]:
        site = self.context.scope.site_id.lower()
        library = self.context.scope.library
        if library and library.include_documents:
            require_documents()
        settings = self.context.settings
        base = f"/v1.0/sites/{site}"
        with client(settings.api_endpoint, settings.headers()) as api:
            info = api.get(base, params={"$select": "id,webUrl"})
            if (
                not isinstance(info, dict)
                or "error" in info
                or not isinstance(info.get("id"), str)
                or info["id"].lower() != site
                or not isinstance(info.get("webUrl"), str)
            ):
                raise ValueError("sharepoint_site_invalid")
            prefix = _path(info["webUrl"], site).rstrip("/") + "/"
            seen = set()
            for item in pages(
                api,
                f"{base}/pages/microsoft.graph.sitePage",
                params={"$select": "id,publishingState"},
            ):
                identity = item.get("id")
                if (
                    not isinstance(identity, str)
                    or not re.fullmatch(GUID, identity)
                    or identity.lower() in seen
                ):
                    raise ValueError("sharepoint_id_invalid")
                seen.add(identity.lower())
                version = _published_version(item)
                if version is not None:
                    page = api.get(
                        f"{base}/pages/{identity}/microsoft.graph.sitePage",
                        params={"$expand": "canvasLayout"},
                    )
                    yield _document(page, site, prefix, identity, version)

            if library is None:
                return
            # A drive ID is globally addressable. Verify site membership before using it.
            drives = pages(api, f"{base}/drives", params={"$select": "id,driveType"})
            matches = [d for d in drives if d.get("id") == library.drive_id]
            if (
                len(matches) != 1
                or "error" in matches[0]
                or matches[0].get("driveType") != "documentLibrary"
            ):
                raise ValueError("sharepoint_library_invalid")
            limit = self.context.limits.document_max_bytes
            for file, body in folder_files(api, library, limit, self._listed):
                if not _path(file.url, site).startswith(prefix):
                    raise ValueError("sharepoint_file_invalid")
                yield VersionedDocument(
                    etag=file.etag,
                    root_id=f"sharepoint:{site}:file:{library.drive_id}:{file.identity}",
                    source_type="sharepoint-file",
                    source_uri=file.url,
                    title=file.name,
                    text=body,
                    project=site,
                    updated_at=file.updated,
                )
