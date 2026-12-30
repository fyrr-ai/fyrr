"""Asana project tasks."""

import re
from collections.abc import Iterator
from dataclasses import replace
from datetime import datetime

from .. import _snapshot
from .._delegated import DelegatedSnapshot
from .._http import entries
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document, Grant
from .._snapshot_http import client
from ..connector import ContentBatcher, ListingBatch
from ..validate import MAX_ID_BYTES, MAX_URI_BYTES, check_text
from .config import GID, Scope, Settings

_LIMIT = 100


def _task(item, project: str, workspace: str | None) -> Document:
    projects = entries(item.get("projects"), ValueError("asana_projects_invalid"))
    if not any(p.get("gid") == project for p in projects):
        raise ValueError("asana_project_mismatch")

    match item:
        case {
            "gid": str(gid),
            "name": str(name),
            "notes": str(notes),
            "completed": bool(completed),
            "modified_at": str(modified),
            "permalink_url": str(url),
        } if gid.isascii() and gid.isdecimal() and url.startswith("https://app.asana.com/"):
            pass
        case _:
            raise ValueError("asana_task_invalid")
    try:
        updated = datetime.fromisoformat(modified)
    except ValueError:
        raise ValueError("asana_timestamp_invalid") from None
    if updated.tzinfo is None:
        raise ValueError("asana_timestamp_invalid")
    return Document(
        root_id=f"asana:task:{gid}",
        source_type="asana-task",
        source_uri=url,
        title=name if name.strip() else f"Task {gid}",
        text=notes,
        project=workspace or project,
        status="completed" if completed else "incomplete",
        updated_at=updated,
    )


def _items(api, path: str, fields: str) -> Iterator[dict]:
    params = {"limit": str(_LIMIT), "opt_fields": fields}
    seen: set[str] = set()
    while True:
        page = api.get(path, params=params)
        if not isinstance(page, dict) or "next_page" not in page or "errors" in page:
            raise ValueError("asana_page_invalid")
        items = entries(page.get("data"), ValueError("asana_page_invalid"))
        if len(items) > _LIMIT or (not items and (seen or page["next_page"] is not None)):
            raise ValueError("asana_page_invalid")
        # Only reuse the opaque offset. Never follow a server-supplied URI.
        following = page["next_page"]
        if following is not None:
            offset = following.get("offset") if isinstance(following, dict) else None
            if (
                not isinstance(offset, str)
                or not offset.strip()
                or len(offset) > 4096
                or offset in seen
            ):
                raise ValueError("asana_offset_invalid")
            seen.add(offset)
            params["offset"] = offset
        yield from items
        if following is None:
            return


def _public(item: dict) -> bool:
    archived = item.get("archived")
    public = item.get("public", True)
    privacy = item.get("privacy_setting", "public_to_workspace")
    if (
        not isinstance(archived, bool)
        or ("public" not in item and "privacy_setting" not in item)
        or not isinstance(public, bool)
        or privacy not in ("private", "private_to_team", "public_to_workspace")
    ):
        raise ValueError("asana_projects_invalid")
    return not archived and public and privacy == "public_to_workspace"


class Asana(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _workspace_failures = frozenset(
        {
            "document_limit",
            "request_limit",
            "transient_failure",
            "rate_limited",
            "rate_header_invalid",
            "transport_failure",
        }
    )
    _unverified: set[str] | None = None

    def _client(self):
        settings = self.context.settings
        return client(settings.api_endpoint, {"Authorization": f"Bearer {settings.token.reveal()}"})

    def _projects(self, api) -> list[str]:
        scope = self.context.scope
        path = f"/api/1.0/workspaces/{scope.workspace_gid}/projects"
        wanted = set(scope.projects or ())
        excluded = set(scope.exclude or ())
        seen = set()
        selected = []
        for item in _items(api, path, "gid,archived,public,privacy_setting,offset"):
            gid = item.get("gid")
            if not isinstance(gid, str) or not re.fullmatch(GID, gid) or gid in seen:
                raise ValueError("asana_projects_invalid")
            seen.add(gid)
            if gid not in excluded and (_public(item) if "*" in wanted else gid in wanted):
                selected.append(gid)
        if not selected or (wanted - {"*"}) - seen or excluded - seen:
            raise ValueError("asana_projects_invalid")
        return selected

    def access(self) -> dict[str, Grant]:
        if self.context.scope.project_gid:
            return super().access()
        self._scan_failures = self._workspace_failures
        # Clearing the last profile still requires a valid primary selection.
        if not self.context.settings.profiles:
            with self._client() as api:
                self._projects(api)
        return super().access()

    def _confirmed_access(self) -> tuple[set[str], dict[str, Grant]]:
        if self.context.scope.project_gid:
            return super()._confirmed_access()
        self._unverified = set()
        self._first_grants: dict[str, Grant] | None = None
        self._reader_projects: dict[str, set[str]] = {}
        try:
            return super()._confirmed_access()
        finally:
            self._first_grants = self._unverified = None
            self._reader_projects.clear()

    def _checked_access(self) -> dict[str, Grant]:
        grants = super()._checked_access()
        if self._unverified is None:
            return grants
        if self._first_grants is None:
            self._first_grants = grants
        elif self._unread_parts:
            # Compare readers on the same projects. A project can fail only
            # on pass two, after proving a reader's access to a shared task.
            lost = {
                reader
                for reader, projects in self._reader_projects.items()
                if projects <= self._unread_parts.keys()
            }
            if lost:
                for root, grant in self._first_grants.items():
                    readers = tuple(r for r in grant.readers if r not in lost)
                    self._first_grants[root] = replace(grant, readers=readers)
        return grants

    def _unread_reason(self, root: str) -> str | None:
        if self._unverified and root in self._unverified:
            return "transient_failure"
        return None

    def _access_revisions(self) -> dict[str, str]:
        if self.context.scope.project_gid:
            return super()._access_revisions()
        # Keep revisions until the last page confirms the whole project.
        # A healthy project can still prove a shared task from a failed one.
        batcher = ContentBatcher(self.context.limits)
        seen: set[str] = set()
        healthy: dict[str, str | None] = {}
        with self._client() as api:
            self._selected = self._projects(api)
            for project in self._selected:
                pending: dict[str, str | None] = {}
                for doc in self._tasks(api, project, access_roots=seen):
                    if doc.root_id in healthy:
                        continue
                    # A returned but unpublishable task must lose its grants.
                    pending[doc.root_id] = None
                    check_text("root_id", doc.root_id, MAX_ID_BYTES)
                    if len(doc.source_uri.encode()) > MAX_URI_BYTES:
                        continue
                    change = self._document_change(doc)
                    if change.sections[0].text != "\0" and not batcher.oversized(
                        batcher.encode(change)
                    ):
                        pending[doc.root_id] = change.source_revision
                if project not in self._unread_parts:
                    healthy.update(pending)
        if self._unverified is not None:
            if "transient_failure" in self._unread_parts.values():
                self._unverified.update(self._known.keys() - healthy)
            else:
                # An explicit denial on the second pass supersedes a 500.
                self._unverified.clear()
        return {root: revision for root, revision in healthy.items() if revision is not None}

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if self.context.scope.project_gid:
            return super()._visible(profile, current)
        # A reader need not see the entire workspace. Only a complete personal
        # project read can prove access, including for a task shared elsewhere.
        reader = self._delegate(profile)
        visible = set()
        seen: set[str] = set()
        with reader._client() as api:
            for project in self._selected:
                if project in self._unread_parts:
                    continue
                matches = set()
                for doc in reader._tasks(api, project, access_roots=seen, personal=True):
                    if (
                        doc.root_id in current
                        and reader._document_change(doc).source_revision == current[doc.root_id]
                    ):
                        matches.add(doc.root_id)
                if matches and project not in reader._unread_parts:
                    visible.update(matches)
                    if self._unverified is not None and self._first_grants is None:
                        self._reader_projects.setdefault(self._reader(profile), set()).add(project)
        return visible

    def documents(self) -> Iterator[Document]:
        with self._client() as api:
            if project := self.context.scope.project_gid:
                yield from self._tasks(api, project)
                return
            emitted: set[str] = set()
            for project in self._projects(api):
                for doc in self._tasks(api, project):
                    if doc.root_id not in emitted:
                        emitted.add(doc.root_id)
                        yield doc

    def _tasks(
        self, api, project: str, *, access_roots: set[str] | None = None, personal: bool = False
    ) -> Iterator[Document]:
        path = f"/api/1.0/projects/{project}/tasks"
        fields = "name,notes,completed,modified_at,permalink_url,projects,offset"
        workspace = self.context.scope.workspace_gid
        seen: set[str] = set()
        try:
            for item in _items(api, path, fields):
                doc = _task(item, project, workspace)
                if workspace:
                    if doc.root_id in seen:
                        raise ValueError("invalid_snapshot")
                    seen.add(doc.root_id)
                if access_roots is not None:
                    access_roots.add(doc.root_id)
                    if len(access_roots) > _snapshot.MAX_ENTRIES:
                        raise ValueError("document_limit")
                yield doc
        except ValueError as error:
            status = getattr(error, "status", None)
            if not workspace or status not in (403, 404, 500):
                raise
            # A lost continuation cannot confirm deletions. A personal
            # outage cannot prove that the reader lost access.
            if (access_roots is None and seen) or (personal and status == 500):
                raise
            if status == 500:
                self._unread_parts.setdefault(project, "transient_failure")
            else:
                self._unread_parts[project] = "forbidden" if status == 403 else "not_found"

    def _retain(self, missing: set[str]) -> Iterator[str]:
        # Task IDs carry no project. Check membership only for deletion
        # candidates after a partial walk. A hidden task may still exist.
        if not self._unread_parts or not missing:
            return
        with self._client() as api:
            for root in missing:
                gid = root.removeprefix("asana:task:")
                if not re.fullmatch(GID, gid):
                    raise ValueError("asana_task_invalid")
                try:
                    page = api.get(f"/api/1.0/tasks/{gid}", params={"opt_fields": "projects"})
                except ValueError as error:
                    if getattr(error, "status", None) not in (403, 404, 500):
                        raise
                    yield root
                    continue
                if not isinstance(page, dict) or "errors" in page:
                    raise ValueError("asana_page_invalid")
                task = page.get("data")
                if not isinstance(task, dict) or task.get("gid") != gid:
                    raise ValueError("asana_task_invalid")
                projects = entries(task.get("projects"), ValueError("asana_projects_invalid"))
                for item in projects:
                    project = item.get("gid")
                    if not isinstance(project, str) or not re.fullmatch(GID, project):
                        raise ValueError("asana_projects_invalid")
                    if project in self._unread_parts:
                        yield root
                        break

    def _confirm_roots(self, known: dict[str, str], missing: set[str]) -> set[str]:
        roots = super()._confirm_roots(known, missing)
        roots.update(self._retain(missing - roots))
        return roots

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        if self.context.scope.project_gid:
            yield from super().listing(cursor)
            return
        roots = self._roots({}) | self._roots({})
        if self._unread_parts:
            known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
            roots.update(self._retain(known.keys() - roots))
        complete = not self._unread_parts or self.context.next_revisions is not None
        yield from self.listing_batches(cursor, sorted(roots), lambda: complete)
