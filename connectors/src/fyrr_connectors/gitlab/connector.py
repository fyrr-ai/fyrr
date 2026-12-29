"""GitLab project issues, merge requests and files for fixed or project readers."""

import re
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from urllib.parse import parse_qs, urlsplit

from .. import _http
from .._filters import attributes, numeric_account
from .._filters import name as field_name
from .._snapshot import Document, Grant, SyncedSnapshot
from .._snapshot_http import client
from ..arrow import Delete, Upsert
from ..connector import EmailVerification, SourceUser, corporate_email
from ..validate import MAX_METADATA_VALUE_BYTES, check_text
from .config import Scope, Settings
from .tree import File, files, tree_path

PER_PAGE = 100
FEEDS: tuple[str, ...] = ("issues", "merge_requests")
FEATURES = ("issues_access_level", "repository_access_level", "merge_requests_access_level")


def _project(client, project: int) -> dict:
    info = client.get(f"/api/v4/projects/{project}", params={})
    if not isinstance(info, dict) or type(info.get("id")) is not int or info["id"] != project:
        raise ValueError("gitlab_project_mismatch")
    return info


def _supported(info: dict) -> bool:
    return info.get("visibility") == "private" and all(
        info.get(key) in ("private", "enabled") for key in FEATURES
    )


def _excluded(info: dict) -> bool:
    return info.get("visibility") in ("public", "internal") or any(
        info.get(key) == "disabled" for key in FEATURES
    )


def _syncable(info: dict) -> bool:
    if _excluded(info):
        return False
    if not _supported(info):
        # An incomplete response cannot prove that a project left the index.
        raise ValueError("gitlab_visibility_invalid")
    return True


class GitLab(SyncedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    skipped_projects = 0

    def _unread_reason(self, root: str) -> str | None:
        return (
            self._unread_parts.get(root.split(":", 3)[2])
            if root.startswith("gitlab:project:")
            else None
        )

    @contextmanager
    def _part(self, project: int) -> Iterator[None]:
        try:
            yield
        except ValueError as error:
            status = getattr(error, "status", None)
            if self.context.scope.group_id is None or status not in (403, 404, 500):
                raise
            key = str(project)
            if status == 500:
                self._unread_parts.setdefault(key, "transient_failure")
            else:
                self._unread_parts[key] = "forbidden" if status == 403 else "not_found"

    def _client(self):
        settings = self.context.settings
        return client(settings.api_endpoint, {"PRIVATE-TOKEN": settings.token.reveal()})

    def _readers(self, client, project: int) -> tuple[str, ...]:
        members = self._items(client, f"/api/v4/projects/{project}/members/all", state="active")
        host = urlsplit(client.origin).netloc.lower()
        return tuple(
            sorted(f"usr:gitlab:{host}:{member['id']}" for member in members if _eligible(member))
        )

    def _member_users(self, ids: list[str]) -> Iterator[SourceUser]:
        settings = self.context.settings
        users = super()._member_users(ids)
        if (
            not settings.corporate_domains
            or urlsplit(settings.api_endpoint).hostname == "gitlab.com"
        ):
            yield from users
            return

        # Only look up distinct readers from the two access scans, never the whole instance.
        with self._client() as client:
            for user in users:
                identity = user.id.rsplit(":", 1)[1]
                profile = client.get(f"/api/v4/users/{identity}", params={})
                if not isinstance(profile, dict) or str(_id(profile.get("id"))) != identity:
                    raise ValueError("gitlab_identity_invalid")
                if _confirmed(profile, settings.corporate_domains):
                    user = replace(
                        user,
                        email=profile["email"],
                        email_verification=EmailVerification.VERIFIED_CORPORATE,
                    )
                yield user

    def access(self) -> dict[str, Grant]:
        project = self.context.scope.project_id
        with self._client() as client:
            if project is not None:
                if not _supported(_project(client, project)):
                    return {}
                readers = self._readers(client, project)
                if not readers:
                    return {}
                return {
                    root: Grant(revision, readers)
                    for root, revision in self._access_revisions().items()
                }

            # The group scan checks each project's features before reading its documents.
            by_project: dict[int, tuple[str, ...]] = {}
            grants = {}
            for root, revision in self._access_revisions().items():
                project = int(root.split(":", 3)[2])
                if project not in by_project:
                    by_project[project] = ()
                    with self._part(project):
                        by_project[project] = self._readers(client, project)
                if readers := by_project[project]:
                    grants[root] = Grant(revision, readers)
            return grants

    def _projects(self, client) -> Iterator[tuple[dict, str, tuple[str, ...]]]:
        scope = self.context.scope
        if scope.project_id is not None:
            info = {"id": scope.project_id}
            if scope.prose or scope.code:
                info = _project(client, scope.project_id)
            yield info, str(scope.project_id), FEEDS
            return

        self.skipped_projects = 0
        projects = self._items(
            client,
            f"/api/v4/groups/{scope.group_id}/projects",
            include_subgroups="true",
            with_shared="false",
            order_by="id",
            sort="asc",
        )
        sync = self.context.permissions == "sync"
        for info in projects:
            project = info["id"]
            name = info.get("path_with_namespace")
            if not isinstance(name, str) or "/" not in name or not all(name.split("/")):
                raise ValueError("gitlab_project_path_invalid")
            check_text("path_with_namespace", name, MAX_METADATA_VALUE_BYTES)
            # Some group listings omit project details. Check all needed fields in one call.
            if sync:
                need_access = "visibility" not in info or (
                    info["visibility"] == "private" and not all(key in info for key in FEATURES)
                )
            else:
                need_access = any(f"{feed}_access_level" not in info for feed in FEEDS)
            need_branch = (
                (scope.prose or scope.code)
                and not (scope.branch or info.get("default_branch"))
                and info.get("repository_access_level") != "disabled"
                and info.get("empty_repo") is not True
            )
            if need_access or (need_branch and not (sync and _excluded(info))):
                details = None
                with self._part(project):
                    details = _project(client, project)
                if details is None:
                    continue
                info = details
            if sync and not _syncable(info):
                self.skipped_projects += 1
                continue
            feeds = FEEDS
            if not sync:
                # GitLab can return 403 for a disabled feed. Only skip it on explicit evidence.
                feeds = tuple(
                    feed for feed in FEEDS if info.get(f"{feed}_access_level") != "disabled"
                )
            yield info, name, feeds

    def documents(self) -> Iterator[Document]:
        with self._client() as client:
            scope = self.context.scope
            for info, name, feeds in self._projects(client):
                project = info["id"]
                labels = attributes(
                    project_id=str(project) if scope.group_id is not None else None,
                    project_name=field_name(info, "name"),
                )
                if scope.project_id is not None and (
                    path := field_name(info, "path_with_namespace")
                ):
                    labels += attributes(project_name=path)
                with self._part(project):
                    for feed in feeds:
                        path = f"/api/v4/projects/{project}/{feed}"
                        params = {"scope": "all", "order_by": "created_at", "sort": "asc"}
                        if feed == "issues":
                            params["confidential"] = "false"
                        for item in self._items(client, path, **params):
                            if doc := self._document(client, item, feed, project, name, labels):
                                yield doc
                    if (scope.prose or scope.code) and (
                        self.context.permissions == "fixed" or _syncable(info)
                    ):
                        yield from files(client, info, name, scope, self._items, labels)

    def _upserts(self, known: dict[str, str], seen: set[str]) -> Iterator[Upsert]:
        self._blank: set[str] = set()
        for doc in self._scan(seen):
            if self._unread_reason(doc.root_id):
                continue
            change = self._document_change(doc)
            # Comments are read while rendering, after the feed yielded this document.
            if self._unread_reason(doc.root_id) or known.get(doc.root_id) == change.source_revision:
                continue
            if isinstance(doc, File):
                with self._part(int(doc.root_id.split(":", 3)[2])):
                    rendered = doc.materialize(change, self.context.limits.document_max_bytes)
                    if rendered is None:
                        if doc.root_id in known:
                            self._blank.add(doc.root_id)
                    else:
                        yield rendered
            else:
                yield change

    def _deletes(self, known: dict[str, str], seen: set[str]) -> Iterator[Delete]:
        # A verified blank blob is a replacement, not a missing path. Wait for a complete scan.
        for root in self._deletable(self._blank):
            yield Delete(root_id=root)
        yield from super()._deletes(known, seen)

    def _items(self, client, path: str, **params: str) -> Iterator[dict]:
        params["per_page"] = str(PER_PAGE)
        page = 1
        seen: set[int | str] = set()
        tree = path.endswith("/repository/tree")
        branches = path.endswith("/repository/branches")
        discussions = path.endswith("/discussions")
        totals: dict[str, int] = {}
        # New issues and merge requests join at the end. Members have no such order.
        grows = params.get("order_by") == "created_at"
        while True:
            data, headers = client.get_with_headers(path, params={**params, "page": page})
            items = _http.entries(data, ValueError("gitlab_response_invalid"))
            more = _has_next(headers, self.context.settings.api_endpoint, path, page, len(items))
            # Large feeds omit the totals. Check any supplied counts before completion.
            for key in ("X-Total", "X-Total-Pages"):
                if key not in headers:
                    continue
                value = headers[key]
                if not re.fullmatch(r"[0-9]{1,6}", value):
                    raise ValueError("gitlab_paging_invalid")
                total = int(value)
                before = totals.setdefault(key, total)
                if total < before or (total > before and not grows):
                    raise ValueError("gitlab_paging_invalid")
                totals[key] = total
            # Reject overlaps even when one copy was filtered out as confidential.
            for item in items:
                identity: str | int
                # Paths are unique in a tree. Two paths can have the same blob ID.
                if tree:
                    identity = tree_path(item)
                elif discussions:
                    identity = item.get("id")
                    if not isinstance(identity, str) or not identity.strip():
                        raise ValueError("gitlab_identity_invalid")
                elif branches:
                    identity = item.get("name")
                    if not isinstance(identity, str) or not identity.strip():
                        raise ValueError("gitlab_branch_invalid")
                else:
                    identity = _id(item.get("id"))
                if identity in seen:
                    raise ValueError("gitlab_identity_invalid")
                if len(seen) >= _http.MAX_ENTRIES:
                    if tree or grows:
                        raise ValueError("document_limit")
                    raise ValueError("gitlab_identity_invalid")
                seen.add(identity)
                yield item
            if not more:
                break
            page += 1
        count = len(seen)
        # GitLab paginates discussion IDs before filtering unreadable threads.
        # A short page still covers all its slots, including the hidden ones.
        if discussions and "X-Total" in totals:
            offset = (page - 1) * PER_PAGE
            minimum = offset + max(len(items), int(page > 1))
            if not minimum <= totals["X-Total"] <= offset + PER_PAGE:
                raise ValueError("gitlab_paging_invalid")
            count = totals["X-Total"]
        pages = (page,) if count or page > 1 else (0, 1)
        if totals.get("X-Total", count) != count or totals.get("X-Total-Pages", page) not in pages:
            raise ValueError("gitlab_paging_invalid")

    def _document(
        self, client, item, feed: str, project: int, name: str, labels: tuple[str, ...]
    ) -> Document | None:
        issue = feed == "issues"
        for key in ("project_id",) if issue else ("project_id", "target_project_id"):
            if type(item.get(key)) is not int or item[key] != project:
                raise ValueError("gitlab_project_mismatch")

        # Issues must explicitly be non-confidential. GitLab has no such field on MRs.
        confidential = item.get("confidential", None if issue else False)
        internal = item.get("internal", False)
        if not isinstance(confidential, bool) or not isinstance(internal, bool):
            raise ValueError("gitlab_visibility_invalid")
        if confidential or internal:
            return None

        identity, url = item.get("id"), item.get("web_url")
        title, description, state = item.get("title"), item.get("description"), item.get("state")
        if (
            not isinstance(url, str)
            or not url.startswith(self.context.settings.api_endpoint + "/")
            or not isinstance(title, str)
            or not title.strip()
            or "description" not in item
            or not isinstance(description, str | None)
            or not isinstance(state, str)
            or not state
        ):
            raise ValueError("gitlab_response_invalid")
        kind = "issue" if issue else "merge-request"
        # Issue-only walks have no project detail request.
        if not labels:
            path, separator, _ = urlsplit(url).path.strip("/").partition("/-/")
            if separator:
                labels = attributes(project_name=path)
        return _Conversation(
            f"gitlab:project:{project}:{kind}:{identity}",
            f"gitlab-{kind}",
            url,
            title,
            description or "",
            project=name,
            author_account=numeric_account(
                f"gitlab:{urlsplit(client.origin).netloc.lower()}", item.get("author")
            )
            if self.context.permissions == "sync"
            else None,
            author=field_name(item.get("author"), "username")
            or field_name(item.get("author"), "name"),
            attributes=labels,
            status=state,
            updated_at=_timestamp(item.get("updated_at")),
            comments=(lambda: self._comments(client, item, feed))
            if self.context.scope.comments
            else None,
        )

    def _comments(self, client, item: dict, feed: str) -> Iterator[str]:
        with self._part(item["project_id"]):
            yield from self._discussion_text(client, item, feed)

    def _discussion_text(self, client, item: dict, feed: str) -> Iterator[str]:
        # Only an explicit zero rules out comments. Edits need not change the
        # count or the parent's updated_at. /notes alone misses thread replies.
        count = item.get("user_notes_count")
        if type(count) is int and count == 0:
            return
        iid = _id(item.get("iid"))
        project = item["project_id"]
        path = f"/api/v4/projects/{project}/{feed}/{iid}/discussions"
        kind = "Issue" if feed == "issues" else "MergeRequest"
        seen: set[int] = set()
        for thread in self._items(client, path):
            notes = _http.entries(thread.get("notes"), ValueError("gitlab_response_invalid"))
            if not notes:
                raise ValueError("gitlab_response_invalid")
            # Replies inherit the opening note's visibility.
            if not _public(notes[0]):
                continue
            for note in notes:
                if not _public(note):
                    continue
                identity = _id(note.get("id"))
                if identity in seen or len(seen) >= _http.MAX_ENTRIES:
                    raise ValueError("gitlab_identity_invalid")
                seen.add(identity)
                if (
                    _id(note.get("project_id")) != project
                    or note.get("noteable_type") != kind
                    or _id(note.get("noteable_id")) != item["id"]
                    or (note.get("noteable_iid") is not None and _id(note["noteable_iid"]) != iid)
                ):
                    raise ValueError("gitlab_project_mismatch")
                match note:
                    case {"author": None}:
                        name = "unknown"
                    case {"author": {"name": str(name)}} if name.strip():
                        name = " ".join(name.split())
                    case _:
                        raise ValueError("gitlab_response_invalid")
                body = note.get("body")
                if not isinstance(body, str):
                    raise ValueError("gitlab_response_invalid")
                created = _timestamp(note.get("created_at")).date()
                url = f"{item['web_url']}#note_{identity}"
                yield f"{name} ({created}): <{url}>\n{body}"


def _id(value) -> int:
    if type(value) is not int or not 0 < value < 1 << 63:
        raise ValueError("gitlab_identity_invalid")
    return value


def _timestamp(value) -> datetime:
    try:
        stamp = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        raise ValueError("gitlab_timestamp_invalid") from None
    if stamp.tzinfo is None:
        raise ValueError("gitlab_timestamp_invalid")
    return stamp


def _public(note: dict) -> bool:
    # GitLab renamed confidential to internal. Require an explicit false
    # and reject conflicting or malformed flags, even on a privileged token.
    return (
        note.get("system") is False
        and note.get("internal", note.get("confidential")) is False
        and note.get("confidential", False) is False
    )


@dataclass(frozen=True)
class _Conversation(Document):
    comments: Callable[[], Iterator[str]] | None

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # Content and permission proofs hash the same text. Reconciliation
        # and the second walk for deletes need only the parent IDs.
        if self.comments is None:
            return super().upsert(readers, limit)
        parts = [self.text] if self.text else []
        size = len(self.title.encode("utf-8", "replace"))
        if self.text:
            size += 2 + len(self.text.encode("utf-8", "replace"))
        for comment in self.comments():
            size += 2 + len(comment.encode("utf-8", "replace"))
            if size > limit:
                break
            parts.append(comment)
        return Document.upsert(replace(self, text="\n\n".join(parts)), readers, limit)


def _confirmed(profile: dict, domains: list[str]) -> bool:
    # Only the administrator response pairs the primary email with confirmed_at.
    if (
        profile.get("state") != "active"
        or profile.get("locked") is not False
        or profile.get("bot") is not False
        or not corporate_email(profile.get("email"), domains)
    ):
        return False
    try:
        _timestamp(profile.get("confirmed_at"))
    except ValueError:
        return False
    return True


def _eligible(member: dict) -> bool:
    # Planner and Security Manager are specialized roles, not cumulative levels.
    level = member.get("access_level")
    if (
        member.get("state") != "active"
        or member.get("locked") is not False
        or member.get("membership_state", "active") != "active"
        or type(level) is not int
        or level not in (20, 30, 40, 50)
        or "expires_at" not in member
    ):
        return False
    expires = member["expires_at"]
    if expires is None:
        return True
    try:
        until = date.fromisoformat(expires)
    except (TypeError, ValueError):
        return False
    return until.isoformat() == expires and until > datetime.now(UTC).date()


def _has_next(headers, origin: str, path: str, page: int, count: int) -> bool:
    # Rebuild requests locally. Never send the token to an API-provided URL.
    error = ValueError("gitlab_paging_invalid")
    following = headers.get("X-Next-Page")
    link = _http.next_link(headers, origin, path, error)
    if (
        headers.get("X-Page") != str(page)
        or headers.get("X-Per-Page", str(PER_PAGE)) != str(PER_PAGE)
        or following not in ("", str(page + 1))
        or count > PER_PAGE
        or (
            not path.endswith("/discussions")
            and ((following and count != PER_PAGE) or (page > 1 and not count))
        )
        or (link and parse_qs(link.query, keep_blank_values=True).get("page") != [following])
        or ("Link" in headers and bool(link) != bool(following))
    ):
        raise error
    return bool(following)
