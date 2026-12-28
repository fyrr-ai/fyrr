"""SharePoint Online site pages and library files for fixed or delegated readers."""

import hashlib
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import datetime
from urllib.parse import unquote, urlsplit

from .._file_scan import BlockedFile
from .._files import require_documents
from .._graph import pages
from .._html import text
from .._http import entries
from .._item_scan import ItemError
from .._snapshot import Document, File
from ..arrow import Upsert
from ..onedrive.connector import GraphFiles
from .config import GUID, Scope, Settings


def _published_version(page: dict) -> str | None:
    state = page.get("publishingState")
    if page.keys() & {"error", "partial", "truncated", "@odata.nextLink"}:
        raise ValueError("sharepoint_state_invalid")
    if not isinstance(state, dict):
        raise ItemError("sharepoint_state_invalid")
    level = state.get("level")
    if level in ("draft", "checkout"):
        return None
    version = state.get("versionId")
    if (
        level != "published"
        or not isinstance(version, str)
        or not re.fullmatch(r"[0-9]+\.[0-9]+", version)
    ):
        raise ItemError("sharepoint_state_invalid")
    if state.get("checkedOutBy") is not None or not re.fullmatch(r"[1-9][0-9]*\.0", version):
        return None
    return version


def _canvas_text(canvas) -> str:
    error = ItemError("sharepoint_canvas_invalid")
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


@dataclass(frozen=True)
class _Page(Document):
    etag: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        row = super().upsert(readers, limit)
        # A new eTag needs fresh proof even if the extracted text hasn't changed.
        revision = hashlib.sha256((row.source_revision + self.etag).encode()).hexdigest()
        return replace(row, source_revision=revision)


def _document(page, site: str, prefix: str, identity: str, version: str) -> Document:
    if (
        not isinstance(page, dict)
        or page.get("id") != identity
        or _published_version(page) != version
    ):
        raise ValueError("sharepoint_page_changed")
    try:
        title = page.get("title")
        if title is None:
            title = identity
        url = page.get("webUrl")
        updated = None
        if "lastModifiedDateTime" in page:
            updated = datetime.fromisoformat(page["lastModifiedDateTime"])
        _, collection, web = site.split(",")
        # Graph can return the full site ID or a single GUID. Never fill
        # in a missing site ID from the configured scope.
        parent = page["parentReference"]["siteId"]
        if (
            not isinstance(parent, str)
            or parent.lower() not in (site, collection, web)
            or not isinstance(url, str)
            or not _path(url, site).startswith(prefix)
            or not isinstance(title, str)
            or not title.strip()
            or (updated is not None and updated.tzinfo is None)
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ItemError("sharepoint_page_invalid") from None
    return _Page(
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


class SharePoint(GraphFiles[Scope]):
    Settings = Settings
    Scope = Scope

    def _of_files(self, root: str) -> bool:
        return ":file:" in root

    def documents(self) -> Iterator[Document | File]:
        site = self.context.scope.site_id.lower()
        library = self.context.scope.library
        if library and library.include_documents:
            require_documents()
        base = f"/v1.0/sites/{site}"
        with self._session(self._client()) as api:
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
                entry_limit_error=ValueError("document_limit"),
            ):
                identity = item.get("id")
                if (
                    not isinstance(identity, str)
                    or not re.fullmatch(GUID, identity)
                    or identity.lower() in seen
                ):
                    raise ValueError("sharepoint_id_invalid")
                seen.add(identity.lower())
                try:
                    version = _published_version(item)
                    if version is not None:
                        page = api.get(
                            f"{base}/pages/{identity}/microsoft.graph.sitePage",
                            params={"$expand": "canvasLayout"},
                        )
                        yield _document(page, site, prefix, identity, version)
                except ItemError as error:
                    yield BlockedFile(
                        f"sharepoint:{site}:page:{identity.lower()}", "sharepoint-page", error
                    )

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
            for file in self._folder_files(api, library, site):
                try:
                    if not isinstance(file, BlockedFile) and not _path(
                        file.source_uri, site
                    ).startswith(prefix):
                        raise ValueError
                except ValueError:
                    file = BlockedFile(
                        file.root_id, file.source_type, ItemError("sharepoint_file_invalid")
                    )
                yield file
