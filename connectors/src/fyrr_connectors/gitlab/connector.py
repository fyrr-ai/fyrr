"""GitLab project issues and merge requests for fixed or project readers."""

import re
from collections.abc import Iterator
from datetime import UTC, date, datetime
from urllib.parse import parse_qs, urlsplit

from .. import _http
from .._snapshot import Document, Grant, SyncedSnapshot
from .._snapshot_http import client
from .config import Scope, Settings

PER_PAGE = 100


class GitLab(SyncedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _client(self):
        settings = self.context.settings
        return client(settings.api_endpoint, {"PRIVATE-TOKEN": settings.token.reveal()})

    def access(self) -> dict[str, Grant]:
        project = self.context.scope.project_id
        path = f"/api/v4/projects/{project}"
        with self._client() as client:
            info = client.get(path, params={})
            if (
                not isinstance(info, dict)
                or type(info.get("id")) is not int
                or info["id"] != project
            ):
                raise ValueError("gitlab_project_mismatch")
            features = (
                "issues_access_level",
                "repository_access_level",
                "merge_requests_access_level",
            )
            if info.get("visibility") != "private" or any(
                info.get(key) not in ("private", "enabled") for key in features
            ):
                return {}
            members = self._items(client, path + "/members/all", state="active")
            host = urlsplit(client.origin).netloc.lower()
            readers = tuple(
                sorted(
                    f"usr:gitlab:{host}:{member['id']}" for member in members if _eligible(member)
                )
            )
        if not readers:
            return {}
        return {
            root: Grant(revision, readers) for root, revision in self._access_revisions().items()
        }

    def documents(self) -> Iterator[Document]:
        project = self.context.scope.project_id
        with self._client() as client:
            for feed in ("issues", "merge_requests"):
                path = f"/api/v4/projects/{project}/{feed}"
                params = {"scope": "all", "order_by": "created_at", "sort": "asc"}
                if feed == "issues":
                    params["confidential"] = "false"
                for item in self._items(client, path, **params):
                    if doc := self._document(item, feed):
                        yield doc

    def _items(self, client, path: str, **params: str) -> Iterator[dict]:
        params["per_page"] = str(PER_PAGE)
        page = 1
        seen: set[int] = set()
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
                identity = item.get("id")
                if (
                    type(identity) is not int
                    or not 0 < identity < 1 << 63
                    or identity in seen
                    or len(seen) >= _http.MAX_ENTRIES
                ):
                    raise ValueError("gitlab_identity_invalid")
                seen.add(identity)
                yield item
            if not more:
                break
            page += 1
        count = len(seen)
        pages = (page,) if count else (0, 1)
        if totals.get("X-Total", count) != count or totals.get("X-Total-Pages", page) not in pages:
            raise ValueError("gitlab_paging_invalid")

    def _document(self, item, feed: str) -> Document | None:
        project = self.context.scope.project_id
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
        try:
            updated = datetime.fromisoformat(item.get("updated_at"))
        except (TypeError, ValueError):
            raise ValueError("gitlab_timestamp_invalid") from None
        if updated.tzinfo is None:
            raise ValueError("gitlab_timestamp_invalid")
        kind = "issue" if issue else "merge-request"
        return Document(
            f"gitlab:project:{project}:{kind}:{identity}",
            f"gitlab-{kind}",
            url,
            title,
            description or "",
            project=str(project),
            status=state,
            updated_at=updated,
        )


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
        or (following and count != PER_PAGE)
        or (page > 1 and not count)
        or (link and parse_qs(link.query, keep_blank_values=True).get("page") != [following])
        or ("Link" in headers and bool(link) != bool(following))
    ):
        raise error
    return bool(following)
