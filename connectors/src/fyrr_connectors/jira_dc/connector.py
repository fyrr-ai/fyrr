"""Jira Data Center issue search by project."""

import re
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime

from .._delegated import DelegatedSnapshot
from .._http import MAX_ENTRIES, entries
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document, Grant
from .._snapshot_http import client
from ..arrow import Upsert
from ..connector import ListingBatch
from .config import PROJECT_KEY, Scope, Settings

_PAGE_FIELDS = {
    "expand",
    "names",
    "schema",
    "startAt",
    "maxResults",
    "total",
    "issues",
    "warningMessages",
    "errorMessages",
    "errors",
}


def _valid_id(value) -> bool:
    return (
        isinstance(value, str)
        and re.fullmatch(r"[1-9][0-9]{0,18}", value) is not None
        and int(value) < 2**63
    )


def _created_after(item, began: str) -> bool:
    try:
        created = datetime.fromisoformat(item["fields"]["created"])
        # The header has whole seconds: the first total can count an issue
        # created later in that second.
        return created >= parsedate_to_datetime(began) + timedelta(seconds=1)
    except (TypeError, KeyError, ValueError, OverflowError):
        return False


class _ProjectIssue(Document):
    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # The issue ID survives moves. Keep the last indexed project in the
        # revision so a failed project search protects just its own issues.
        change = super().upsert(readers, limit)
        return replace(change, source_revision=f"{self.project}-{change.source_revision}")


def _document(item, site: str, project: str, kind: type[Document]) -> Document | None:
    try:
        fields = item["fields"]
        if fields["project"]["id"] != project:
            raise ValueError
        # Never index an issue that shows a level, even if the query let it through.
        security = fields.get("security")
        if security is not None:
            if not isinstance(security, dict) or not _valid_id(security.get("id")):
                raise ValueError
            return None
        # A project can hide the description, and Jira then leaves the field out.
        title, body = fields["summary"], fields.get("description")
        key, status = item["key"], fields["status"]["name"]
        updated = datetime.fromisoformat(fields["updated"])
        if (
            not re.fullmatch(r"[A-Z][A-Z0-9_]*-[1-9][0-9]*", key)
            or not isinstance(title, str)
            or not title.strip()
            or not isinstance(body, str | None)
            or not isinstance(status, str)
            or not status.strip()
            or updated.tzinfo is None
        ):
            raise ValueError
        # A profile's UTC offset must not change the document revision.
        updated = updated.astimezone(UTC)
    except (TypeError, KeyError, ValueError, OverflowError):
        raise ValueError("jira_dc_issue_invalid") from None
    return kind(
        f"jira-dc:issue:{item['id']}",
        "jira-dc-issue",
        f"{site}/browse/{key}",
        f"{key} {title}",
        body or "",
        project=project,
        status=status,
        updated_at=updated,
    )


class JiraDC(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    skipped_projects = 0

    def _client(self):
        settings = self.context.settings
        headers = {
            "Authorization": f"Bearer {settings.api_token.reveal()}",
            "Accept": "application/json",
        }
        return client(settings.api_endpoint, headers)

    def _projects(self, api) -> list[str]:
        scope = self.context.scope
        data, headers = api.get_with_headers(
            self.context.settings.context_path + "/rest/api/2/project", params={}
        )
        error = ValueError("jira_project_invalid")
        # This endpoint returns one unpaged array. Never follow a partial response.
        projects = entries(data, error)
        if (
            "Content-Range" in headers
            or "Link" in headers
            or headers.get("X-Next-Page")
            or any(
                headers.get(name, str(len(projects))) != str(len(projects))
                for name in ("X-Total", "X-Total-Count")
            )
        ):
            raise error
        keys, ids, live = set(), set(), set()
        wanted = set(scope.project_keys or ())
        excluded = set(scope.exclude or ())
        selected = []
        self.skipped_projects = 0
        for item in projects:
            project, key = item.get("id"), item.get("key")
            archived = item.get("archived", False)
            if (
                not _valid_id(project)
                or project in ids
                or not isinstance(key, str)
                or not PROJECT_KEY.fullmatch(key)
                or key in keys
                or not isinstance(archived, bool)
            ):
                raise error
            keys.add(key)
            ids.add(project)
            if archived:
                continue
            live.add(key)
            if key in excluded or ("*" not in wanted and key not in wanted):
                continue
            kind = item.get("projectTypeKey")
            if kind not in ("software", "business", "service_desk"):
                raise error
            if kind == "service_desk" and (self.context.permissions == "sync" or "*" in wanted):
                self.skipped_projects += 1
                continue
            selected.append(project)
        if not selected or (wanted - {"*"}) - live or excluded - live:
            raise error
        return selected

    def access(self) -> dict[str, Grant]:
        # Even with no profiles, clearing all grants requires a valid selection.
        if self.context.scope.project_keys and not self.context.settings.profiles:
            with self._client() as api:
                self._projects(api)
        return super().access()

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if self.context.scope.project_id is not None:
            return super()._visible(profile, current)
        # Readers need not see the excluded projects. Check the same numeric
        # IDs as the primary, discarding any incomplete personal search.
        reader = self._delegate(profile)
        visible = set()
        with reader._client() as api:
            for project in self._selected:
                matches = {
                    doc.root_id
                    for doc in reader._issues(api, project)
                    if doc.root_id in current
                    and reader._document_change(doc).source_revision == current[doc.root_id]
                }
                if project not in reader._unread_parts:
                    visible.update(matches)
        return visible

    def _unread_reason(self, root: str) -> str | None:
        if root not in self._known:
            return None
        project, sep, _ = self._known[root].partition("-")
        if sep and _valid_id(project):
            return self._unread_parts.get(project)
        # A revision from a numeric source has no project prefix. Keep its
        # text until a complete scan, but honor a definite refusal.
        return next(
            (v for v in self._unread_parts.values() if v != "transient_failure"),
            "transient_failure",
        )

    def _confirm_roots(self, known: dict[str, str], missing: set[str]) -> set[str]:
        self._known = known
        return super()._confirm_roots(known, missing)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        if self.context.scope.project_id is not None:
            yield from super().listing(cursor)
            return
        roots = self._roots({}) | self._roots({})
        if self._unread_parts:
            self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
            roots.update(root for root in self._known if self._unread_reason(root))
        complete = not self._unread_parts or self.context.next_revisions is not None
        yield from self.listing_batches(cursor, sorted(roots), lambda: complete)

    def documents(self) -> Iterator[Document]:
        with self._client() as api:
            if self.context.scope.project_id is not None:
                yield from self._search(api, str(self.context.scope.project_id), Document)
                return
            self._selected = self._projects(api)
            emitted: set[str] = set()
            for project in self._selected:
                for doc in self._issues(api, project):
                    # A move can place the same issue in two valid walks.
                    if doc.root_id not in emitted:
                        emitted.add(doc.root_id)
                        yield doc

    def _issues(self, api, project: str) -> Iterator[Document]:
        try:
            yield from self._search(api, project, _ProjectIssue)
        except ValueError as error:
            status = getattr(error, "status", None)
            if status in (403, 404):
                self._unread_parts[project] = "forbidden" if status == 403 else "not_found"
            elif status in (400, 500) or str(error) in (
                "jira_dc_search_invalid",
                "jira_dc_issue_invalid",
            ):
                self._unread_parts.setdefault(project, "transient_failure")
            else:
                raise

    def _search(self, api, project: str, kind: type[Document]) -> Iterator[Document]:
        settings = self.context.settings
        params = {
            # Jira omits "security" both without a level and when the field is hidden.
            # The order is by creation, since a new project key changes the issue keys.
            "jql": f"project = {project} AND level is EMPTY ORDER BY created ASC, key ASC",
            "fields": "summary,description,project,status,created,updated,security",
            # 50 new issues and the last one of the page before.
            "maxResults": 51,
        }
        seen: set[str] = set()
        first = total = 0
        began, last = "", None
        error = ValueError("jira_dc_search_invalid")
        site = api.origin + settings.context_path
        while True:
            start = max(0, len(seen) - 1)
            data, response_headers = api.get_with_headers(
                settings.context_path + "/rest/api/2/search",
                params={**params, "startAt": start},
            )
            if not isinstance(data, dict) or data.keys() - _PAGE_FIELDS:
                raise error
            issues = entries(data.get("issues"), error)
            size, limit = data.get("total"), data.get("maxResults")
            if (
                not isinstance(data.get("names"), dict | None)
                or not isinstance(data.get("schema"), dict | None)
                or type(data.get("startAt")) is not int
                or data["startAt"] != start
                or type(limit) is not int
                or not 1 <= limit <= 51
                or type(size) is not int
                or size < 0
                or size < total
                or len(issues) != min(limit, size - start)
                or data.get("warningMessages") not in (None, [])
                or data.get("errorMessages", []) != []
                or data.get("errors", {}) != {}
            ):
                raise error
            if size > MAX_ENTRIES:
                raise ValueError("document_limit")
            if last is None:
                first, began = size, response_headers.get("Date", "")
            total = size
            # One issue that leaves the result and one that joins it keep the total, but
            # can hide a third one. They also move the last issue read, unless the third
            # one gets in front of it at the same time.
            if last and (issues.pop(0) != last or not issues):
                raise error
            for item in issues:
                identity = item.get("id")
                if not _valid_id(identity) or identity in seen:
                    raise error
                # New issues join at the end. Older ones that make the total grow come from
                # an index that Jira is still filling, and more can be missing.
                if len(seen) >= first and not _created_after(item, began):
                    raise error
                seen.add(identity)
                if doc := _document(item, site, project, kind):
                    yield doc
            if len(seen) == total:
                return
            last = issues[-1]
