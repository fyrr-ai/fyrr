"""Reported YouTrack issues with unrestricted visibility."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from urllib.parse import quote

from .._delegated import FILE_SCAN_FAILURES, DelegatedSnapshot
from .._http import MAX_ENTRIES, entries
from .._profiles import Principal
from .._snapshot import Document, Grant
from .._snapshot_http import client
from .config import DATABASE_ID, Scope, Settings, short_name

_FIELDS = "id,idReadable,summary,description,updated,project(id,name),isDraft,visibility"
_TOP = 100


def _items(api, path: str, fields: str, **filters: str) -> Iterator[dict]:
    seen: set[str] = set()
    while True:
        params = {"fields": fields, "$top": _TOP, "$skip": len(seen), **filters}
        page = entries(api.get(path, params=params), ValueError("youtrack_page_invalid"))
        if not page:
            return
        if len(page) > _TOP:
            raise ValueError("youtrack_page_invalid")
        if len(seen) + len(page) > MAX_ENTRIES:
            raise ValueError("document_limit")
        # Count even restricted issues. A short page can have a successor.
        for item in page:
            key = item.get("id")
            if not isinstance(key, str) or not re.fullmatch(DATABASE_ID, key):
                if path == "/api/admin/projects":
                    raise ValueError("youtrack_page_invalid")
                raise ValueError("youtrack_issue_invalid")
            if key in seen:
                raise ValueError("youtrack_page_invalid")
            seen.add(key)
            yield item


def _issue(item, origin: str, projects: str | dict[str, str]) -> Document | None:
    project = item.get("project")
    project_id = project.get("id") if isinstance(project, dict) else None
    if isinstance(projects, str):
        if project_id != projects:
            raise ValueError("youtrack_project_mismatch")
    elif not isinstance(project_id, str) or not re.fullmatch(DATABASE_ID, project_id):
        raise ValueError("youtrack_project_mismatch")
    elif project_id not in projects:
        return None
    visibility = item.get("visibility")
    if item.get("isDraft") is True or (
        isinstance(visibility, dict) and visibility.get("$type") == "LimitedVisibility"
    ):
        return None
    if item.get("isDraft") is not False or visibility != {"$type": "UnlimitedVisibility"}:
        raise ValueError("youtrack_visibility_invalid")

    match item:
        case {
            "idReadable": str(key),
            "summary": (str() | None) as summary,
            "description": (str() | None) as description,
            "updated": updated,
            "project": {"name": str(name)},
        }:
            if not re.fullmatch(r"[\w.-]+-[0-9]+", key) or not name.strip():
                raise ValueError("youtrack_issue_invalid")
        case _:
            raise ValueError("youtrack_issue_invalid")
    if type(updated) is not int or updated < 0:
        raise ValueError("youtrack_timestamp_invalid")
    try:
        stamp = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=updated)
    except OverflowError:
        raise ValueError("youtrack_timestamp_invalid") from None
    return Document(
        root_id=f"youtrack:issue:{item['id']}",
        source_type="youtrack-issue",
        source_uri=f"{origin}/issue/{quote(key)}",
        title=f"{key} {summary}" if summary else key,
        text=description or "",
        project=name,
        updated_at=stamp,
    )


class YouTrack(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _client(self):
        settings = self.context.settings
        headers = {
            "Authorization": f"Bearer {settings.token.reveal()}",
            "Accept": "application/json",
        }
        return client(settings.api_endpoint, headers)

    def _projects(self, api) -> dict[str, str]:
        scope = self.context.scope
        wanted = set(scope.projects or ())
        excluded = set(scope.exclude or ())
        names: set[str] = set()
        active = {}
        for project in _items(api, "/api/admin/projects", "id,shortName,archived"):
            name, archived = project.get("shortName"), project.get("archived")
            if (
                not isinstance(name, str)
                or not name.strip()
                or name in names
                or not isinstance(archived, bool)
            ):
                raise ValueError("youtrack_page_invalid")
            names.add(name)
            if not archived:
                active[name] = project["id"]
        if "*" in wanted:
            wanted = set(active)
        selected = wanted - excluded
        if not selected or not wanted <= active.keys() or not excluded <= names:
            raise ValueError("youtrack_project_mismatch")
        if not all(map(short_name, selected)):
            raise ValueError("youtrack_page_invalid")
        return {project: name for name, project in active.items() if name in selected}

    def access(self) -> dict[str, Grant]:
        if self.context.scope.projects:
            self._scan_failures = FILE_SCAN_FAILURES
            # Even with no profiles, clearing all grants requires a valid selection.
            if not self.context.settings.profiles:
                with self._client() as api:
                    self._projects(api)
        return super().access()

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if self.context.scope.project_id is not None:
            return super()._visible(profile, current)
        # A reader need not see all named projects and may see many unrelated issues.
        reader = self._delegate(profile)
        visible: set[str] = set()
        scanned = 0
        with reader._client() as api:
            for project, name in self._selected.items():
                # Search can match another project's display name or a moved issue.
                selected = {project: name}
                query = f"project: {{{name}}} sort by: created asc"
                matches = set()
                try:
                    for item in _items(api, "/api/issues", _FIELDS, query=query):
                        scanned += 1
                        if scanned > MAX_ENTRIES:
                            raise ValueError("document_limit")
                        doc = _issue(item, api.origin, selected)
                        if doc is None or doc.root_id not in current:
                            continue
                        if reader._document_change(doc).source_revision == current[doc.root_id]:
                            matches.add(doc.root_id)
                except ValueError as error:
                    # An invisible project can also be an unknown search term.
                    # Discard any earlier pages of this project alone.
                    if getattr(error, "status", None) in (400, 403, 404):
                        continue
                    raise
                visible.update(matches)
        return visible

    def documents(self) -> Iterator[Document]:
        project = self.context.scope.project_id
        with self._client() as api:
            if project is None:
                self._selected = self._projects(api)
                issues = _items(api, "/api/issues", _FIELDS, query="sort by: created asc")
            else:
                issues = _items(api, f"/api/admin/projects/{project}/issues", _FIELDS)
            for item in issues:
                if doc := _issue(item, api.origin, project or self._selected):
                    yield doc
