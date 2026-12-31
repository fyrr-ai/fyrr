"""SharePoint Online site pages and library files for fixed or delegated readers."""

import hashlib
import re
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, replace
from datetime import datetime
from fnmatch import fnmatchcase
from urllib.parse import quote, unquote, urlsplit

from .._file_scan import BlockedFile
from .._files import require_documents
from .._graph import pages
from .._html import text
from .._http import entries, source_check_budget
from .._item_scan import ItemError
from .._snapshot import MAX_KNOWN, Document, File
from ..arrow import Upsert
from ..config import ConfigError
from ..connector import ContentBatch, ListingBatch
from ..onedrive.connector import GraphFiles, delta_items
from .config import GUID, HOST, Library, Scope, Settings, valid_site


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


def _invalid_metadata(info: dict) -> bool:
    return "error" in info or (
        source_check_budget() is not None
        and bool(info.keys() & {"partial", "truncated", "@odata.nextLink", "@odata.deltaLink"})
    )


def _site_id(info) -> str:
    if (
        not isinstance(info, dict)
        or _invalid_metadata(info)
        or not isinstance(info.get("id"), str)
        or not valid_site(info["id"])
    ):
        raise ValueError("sharepoint_site_invalid")
    return info["id"].lower()


def _site_path(info: dict, site: str) -> str:
    if not isinstance(info.get("webUrl"), str):
        raise ValueError("sharepoint_site_invalid")
    return _path(info["webUrl"], site).rstrip("/") or "/"


def _group_root(api, key: str) -> str | None:
    try:
        root = api.get(f"/v1.0/groups/{key}/sites/root", params={"$select": "id"})
    except ValueError as error:
        if getattr(error, "status", 0) == 404:
            return None  # The group has no SharePoint site.
        raise
    return _site_id(root)


def _personal(path: str) -> bool:
    return path == "/personal" or path.startswith("/personal/")


def _drives(api, site: str) -> Iterator[dict]:
    return pages(api, f"/v1.0/sites/{site}/drives", params={"$select": "id,driveType"})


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

    def __init__(self, context):
        super().__init__(context)
        if context.scope.sites and context.permissions != "fixed":
            raise ConfigError("scope.sites", 'requires permissions = "fixed"')
        self._uncertain: set[str] = set()
        self._named_sites: dict[str, str | None] = {}
        self._failed_paths: set[str] = set()

    def _check(self) -> Iterator[int]:
        with self._client() as api:
            self._sites(api)
            if not api.pages:  # Every named path was excluded before contacting Graph.
                raise ValueError("sharepoint_site_invalid")
        # No site is a confirmed skip until the last public group has been checked.
        yield sum(key.startswith("skipped:") for key in self._unread_parts)

    def _unread_counts(self) -> dict[str, int]:
        counts = super()._unread_counts()
        # An empty library protects old files but is not a skipped site.
        counts.pop("empty", None)
        return counts

    def _unread_reason(self, root: str) -> str | None:
        site = root.removeprefix("sharepoint:").partition(":")[0]
        if self._failed_paths and site not in self._named_sites and valid_site(site):
            # Indexed roots carry an ID, not a path. Check each missing site once
            # without requiring tenant-wide discovery for a named scope.
            self._named_sites[site] = None
            with self._part(site):
                info = self._api.get(
                    f"/v1.0/sites/{site}", params={"$select": "id,webUrl,isPersonalSite"}
                )
                if _site_id(info) != site:
                    raise ValueError("sharepoint_site_invalid")
                if info.get("isPersonalSite") is False:
                    self._named_sites[site] = (
                        site.partition(",")[0] + _site_path(info, site).lower()
                    )
        if site in self._uncertain or self._named_sites.get(site) in self._failed_paths:
            return "transient_failure"
        return (
            self._unread_parts.get("sites")
            or self._unread_parts.get(site)
            or self._unread_parts.get(root.rsplit(":", 1)[0])
            or (self._unread_parts.get(f"drives:{site}") if self._of_files(root) else None)
        )

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        if not self.context.scope.sites:
            yield from super().content(cursor)
            return
        # Both walks, retries and lookups of missing roots spend one request budget.
        with self._client() as self._api:
            yield from super().content(cursor)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        if not self.context.scope.sites:
            yield from super().listing(cursor)
            return
        known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        indexed_only = self.context.next_revisions is not None and not self.context.full
        walked = known if indexed_only else {}
        self._listing_blanks = set()

        def walk() -> set[str]:
            return self._walk(lambda: walked, indexed_only=indexed_only)

        with self._client() as self._api:
            roots = walk() | walk()
            if self.context.next_revisions is None:
                complete = all(key.startswith("skipped:") for key in self._unread_parts)
            else:
                held_empty = False
                confirmed = False
                for root in known.keys() - roots:
                    if reason := self._unread_reason(root):
                        roots.add(root)
                        held_empty |= reason == "empty"
                    else:
                        confirmed = True
                # Only reconcile through an empty part to apply verified removals
                # elsewhere, with all uncertain roots restored from the index.
                complete = confirmed or not held_empty
        self._listing_blanks.difference_update(roots)
        yield from self.listing_batches(cursor, sorted(roots), lambda: complete)

    @contextmanager
    def _part(self, key: str) -> Iterator[None]:
        try:
            yield
        except ValueError as error:
            if source_check_budget() is not None:
                raise  # Only sync can continue with an unread part.
            status = getattr(error, "status", 0)
            if status == 403 and not getattr(error, "transient", False):
                self._unread_parts[key] = "forbidden"
            elif status == 404:
                self._unread_parts[key] = "not_found"
            elif status == 423:
                self._unread_parts[key] = "unreadable"
            elif 500 <= status < 600:
                self._unread_parts[key] = "transient_failure"
            else:
                raise

    def _public(self, api, candidates: set[str]) -> set[str]:
        public = set()
        other = []
        failed = False
        groups = pages(
            api,
            "/v1.0/groups",
            params={"$filter": "groupTypes/any(c:c eq 'Unified')", "$select": "id,visibility"},
        )
        seen = set()
        for group in groups:
            key = group.get("id")
            if (
                not isinstance(key, str)
                or not re.fullmatch(GUID, key)
                or key.lower() in seen
                or _invalid_metadata(group)
            ):
                raise ValueError("graph_response_invalid")
            seen.add(key.lower())
            visibility = group.get("visibility")
            if not isinstance(visibility, str) or visibility.lower() != "public":
                other.append(key)
                continue
            with self._part("group:" + key):
                if site := _group_root(api, key):
                    public.add(site)
                continue
            failed = True

        if not seen:
            for site in candidates:
                self._unread_parts.setdefault(site, "empty")

        # A failed public lookup could own any otherwise eligible site, except
        # one whose non-public owner we can establish on this walk.
        if failed:
            unknown = candidates - public
            for key in other:
                if not unknown:
                    break
                with self._part("group:" + key):
                    if site := _group_root(api, key):
                        unknown.discard(site)
            self._uncertain.update(unknown)
        return public

    def _named(self, api, paths: set[str]) -> Iterator[dict]:
        # Graph's by-path address requires the tenant host, even with Sites.Selected.
        root = api.get("/v1.0/sites/root", params={"$select": "webUrl"})
        if (
            not isinstance(root, dict)
            or _invalid_metadata(root)
            or not isinstance(root.get("webUrl"), str)
        ):
            raise ValueError("sharepoint_site_invalid")
        host = urlsplit(root["webUrl"]).netloc.lower()
        if not re.fullmatch(HOST, host):
            raise ValueError("sharepoint_site_invalid")
        for path in sorted(paths):
            with self._part("path:" + path):
                info = api.get(
                    f"/v1.0/sites/{host}:{quote(path)}",
                    params={"$select": "id,webUrl,isPersonalSite"},
                )
                site = _site_id(info)
                if site.partition(",")[0] != host or _site_path(info, site).lower() != path:
                    raise ValueError("sharepoint_site_invalid")
                self._named_sites[site] = host + path
                yield info
                continue
            self._failed_paths.add(host + path)

    def _sites(self, api) -> dict[str, str]:
        scope = self.context.scope
        patterns = {p.lower() for p in scope.sites or ()}
        exact = {p for p in patterns if not any(c in p for c in "*?[")}
        excluded = [p.lower() for p in scope.exclude or ()]
        discover = patterns != exact
        if discover:
            candidates = pages(api, "/v1.0/sites/getAllSites")
        else:
            paths = {
                p
                for p in exact
                if not _personal(p) and not any(fnmatchcase(p, e) for e in excluded)
            }
            candidates = self._named(api, paths) if paths else iter(())
        matched = set()
        selected = {}
        seen = set()
        named = set()
        for info in candidates:
            site = _site_id(info)
            if site in seen:
                raise ValueError("invalid_snapshot")
            seen.add(site)
            path = _site_path(info, site)
            key = path.lower()
            matches = {p for p in patterns if fnmatchcase(key, p)}
            matched.update(matches)
            if not matches or any(fnmatchcase(key, p) for p in excluded):
                continue
            if info.get("isPersonalSite") is not False or _personal(key):
                continue
            if key in exact:
                # The same path on two tenant hosts is not an unambiguous opt-in.
                if key in named:
                    raise ValueError("invalid_snapshot")
                named.add(key)
            selected[site] = path

        if discover:
            if not seen and patterns == {"*"}:
                self._unread_parts["sites"] = "empty"
                return selected
            if patterns - matched:
                raise ValueError("sharepoint_site_invalid")
            eligible = {site for site, path in selected.items() if path.lower() not in exact}
            for site in eligible - self._public(api, eligible):
                del selected[site]
                self._unread_parts["skipped:" + site] = "unreadable"
        return selected

    def documents(self) -> Iterator[Document | File]:
        scope = self.context.scope
        library = scope.library
        if scope.include_documents or (library and library.include_documents):
            require_documents()
        with nullcontext(self._api) if scope.sites else self._session(self._client()) as api:
            if scope.site_id:
                site = scope.site_id.lower()
                base = f"/v1.0/sites/{site}"
                info = api.get(base, params={"$select": "id,webUrl"})
                if _site_id(info) != site:
                    raise ValueError("sharepoint_site_invalid")
                prefix = _site_path(info, site).rstrip("/") + "/"
                yield from self._pages(api, site, prefix)
                if library is None:
                    return
                # A drive ID is globally addressable. Verify membership before using it.
                matches = [d for d in _drives(api, site) if d.get("id") == library.drive_id]
                if (
                    len(matches) != 1
                    or "error" in matches[0]
                    or matches[0].get("driveType") != "documentLibrary"
                ):
                    raise ValueError("sharepoint_library_invalid")
                yield from self._library(api, site, prefix, library)
                return

            for site, path in self._sites(api).items():
                prefix = path.rstrip("/") + "/"
                with self._part(site):
                    yield from self._pages(api, site, prefix)
                    yield from self._libraries(api, site, prefix)

    def _libraries(self, api, site: str, prefix: str) -> Iterator[File]:
        seen = set()
        empty = True
        for drive in _drives(api, site):
            empty = False
            if "error" in drive or not isinstance(drive.get("driveType"), str):
                raise ValueError("sharepoint_library_invalid")
            if drive["driveType"] != "documentLibrary":
                continue
            library = Library.parse(
                dict(
                    drive_id=drive.get("id"),
                    include_subfolders=True,
                    include_documents=bool(self.context.scope.include_documents),
                )
            )
            if library.drive_id in seen:
                raise ValueError("invalid_snapshot")
            seen.add(library.drive_id)
            key = f"sharepoint:{site}:file:{library.drive_id}"
            with self._part(key):
                items = delta_items(api, library)
                if not items:
                    self._unread_parts.setdefault(key, "empty")
                yield from self._library(api, site, prefix, library, items)
        if empty:
            self._unread_parts.setdefault("drives:" + site, "empty")

    def _pages(self, api, site: str, prefix: str) -> Iterator[Document | File]:
        base = f"/v1.0/sites/{site}"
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

    def _library(self, api, site: str, prefix: str, library: Library, items=None) -> Iterator[File]:
        for file in self._folder_files(api, library, site, items=items):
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
