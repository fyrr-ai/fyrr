"""Bitbucket Cloud pull requests and their published comments."""

import re
from collections.abc import Iterator
from datetime import datetime
from fnmatch import fnmatchcase
from urllib.parse import parse_qs

from .._delegated import FILE_SCAN_FAILURES, DelegatedSnapshot
from .._http import MAX_ENTRIES, entries
from .._profiles import Principal
from .._snapshot import Document, Grant
from .._snapshot_http import client
from ..connector import ListingBatch
from .config import INVALID_SEGMENT, SLUG, Scope, Settings

_STATES = ["OPEN", "MERGED", "DECLINED", "SUPERSEDED"]


def _items(api, path: str, *, repositories: bool = False, **filters: list[str]) -> Iterator[dict]:
    error = ValueError("bitbucket_pagination_invalid")
    params = {**filters, "pagelen": ["50"]}
    page = 1
    total = None
    seen: set[int | str] = set()
    while True:
        data = api.get(path, params=params)
        if not isinstance(data, dict) or "error" in data:
            raise error
        values = entries(data.get("values"), error)
        size = data.get("size")
        if (
            type(data.get("page")) is not int
            or data["page"] != page
            or type(data.get("pagelen")) is not int
            or data["pagelen"] != 50
            or type(size) is not int
            or size < 0
            or (total is not None and size != total)
            or len(values) != min(50, size - len(seen))
        ):
            raise error
        if size > MAX_ENTRIES:
            raise ValueError("document_limit")
        total = size
        for item in values:
            if repositories:
                identity = item.get("uuid")
                if not isinstance(identity, str) or not re.fullmatch(
                    r"\{[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}\}", identity
                ):
                    raise error
            else:
                identity = item.get("id")
                if type(identity) is not int or not 0 < identity < 1 << 63:
                    raise error
            if identity in seen:
                raise error
            seen.add(identity)
        link = data.get("next")
        if len(seen) == size:
            if link is not None:
                raise error
            yield from values
            return
        # Verify the next page, then send the token only to our configured path.
        page += 1
        params["page"] = [str(page)]
        if not isinstance(link, str):
            raise error
        base, _, query = link.partition("?")
        if base != api.origin + path or parse_qs(query, keep_blank_values=True) != params:
            raise error
        yield from values


def _raw(item, key: str) -> str:
    field = item.get(key)
    if not isinstance(field, dict) or not isinstance(field.get("raw"), str):
        raise ValueError("bitbucket_text_invalid")
    return field["raw"]


def _updated(item) -> datetime:
    try:
        updated = datetime.fromisoformat(item.get("updated_on"))
    except (TypeError, ValueError):
        raise ValueError("bitbucket_timestamp_invalid") from None
    if updated.tzinfo is None:
        raise ValueError("bitbucket_timestamp_invalid")
    return updated


class Bitbucket(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    _strict = True

    def _client(self):
        settings = self.context.settings
        token = settings.access_token.reveal()
        return client(settings.api_endpoint, {"Authorization": f"Bearer {token}"})

    def _repositories(self, api) -> dict[str, str]:
        scope = self.context.scope
        wanted, excluded = scope.repositories or (), scope.exclude or ()
        unmatched = set(wanted + excluded)
        seen = set()
        selected = {}
        for repo in _items(api, f"/2.0/repositories/{scope.workspace}", repositories=True):
            slug = repo.get("slug")
            if (
                not isinstance(slug, str)
                or INVALID_SEGMENT.search(slug)
                or not re.fullmatch(SLUG, slug)
                or repo.get("full_name") != f"{scope.workspace}/{slug}"
                or slug in seen
            ):
                raise ValueError("bitbucket_repository_mismatch")
            seen.add(slug)
            matches = {pattern for pattern in wanted + excluded if fnmatchcase(slug, pattern)}
            unmatched -= matches
            if matches and matches.isdisjoint(excluded):
                selected[repo["uuid"]] = repo["full_name"]
        if self._strict and (not selected or unmatched):
            raise ValueError("bitbucket_selection_invalid")
        return selected

    def access(self) -> dict[str, Grant]:
        if self.context.scope.repositories:
            self._scan_failures = FILE_SCAN_FAILURES | {
                "bitbucket_draft_invalid",
                "bitbucket_pagination_invalid",
                "bitbucket_parent_mismatch",
                "bitbucket_pull_request_invalid",
                "bitbucket_repository_mismatch",
                "bitbucket_selection_invalid",
                "bitbucket_text_invalid",
                "bitbucket_timestamp_invalid",
                "bitbucket_visibility_invalid",
                "response_invalid",
            }
            # DelegatedSnapshot otherwise clears all grants without reading the workspace.
            if not self.context.settings.profiles:
                with self._client() as api:
                    self._repositories(api)
        return super().access()

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if self.context.scope.repository:
            return super()._visible(profile, current)
        reader = self._delegate(profile)
        reader._strict = False
        personal = reader._access_revisions()
        # A denial on a later page also invalidates the first page for this reader.
        return {
            root
            for root, revision in personal.items()
            if current.get(root) == revision and not reader._unread_reason(root)
        }

    def _unread_reason(self, root: str) -> str | None:
        return (
            self._unread_parts.get(root.split(":", 2)[1]) if root.startswith("bitbucket:") else None
        )

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        if self.context.next_revisions is None and self.context.scope.repositories:
            # Without indexed roots we cannot fill in the unread repositories.
            roots = self._roots({}) | self._roots({})
            yield from self.listing_batches(cursor, sorted(roots), lambda: not self._unread_parts)
            return
        yield from super().listing(cursor)

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        with self._client() as api:
            if scope.repository:
                yield from self._pull_requests(api, f"{scope.workspace}/{scope.repository}", None)
                return
            for uuid, slug in self._repositories(api).items():
                try:
                    yield from self._pull_requests(api, slug, uuid)
                except ValueError as error:
                    status = getattr(error, "status", None)
                    if status in (403, 404):
                        self._unread_parts[uuid] = "forbidden" if status == 403 else "not_found"
                    elif status == 500 and self._strict:
                        self._unread_parts.setdefault(uuid, "transient_failure")
                    else:
                        raise

    def _pull_requests(self, api, slug: str, uuid: str | None) -> Iterator[Document]:
        path = f"/2.0/repositories/{slug}/pullrequests"
        comments = uuid is None or self.context.scope.comments
        for pr in _items(api, path, state=_STATES):
            dest = pr.get("destination")
            repo = dest.get("repository") if isinstance(dest, dict) else None
            if (
                not isinstance(repo, dict)
                or repo.get("full_name") != slug
                or (uuid is not None and repo.get("uuid") != uuid)
            ):
                raise ValueError("bitbucket_repository_mismatch")
            if type(pr.get("draft")) is not bool:
                raise ValueError("bitbucket_draft_invalid")
            if pr["draft"]:
                continue
            title, state, number = pr.get("title"), pr.get("state"), pr["id"]
            if not isinstance(title, str) or not title.strip() or state not in _STATES:
                raise ValueError("bitbucket_pull_request_invalid")
            root = f"bitbucket:{uuid or slug}:pr:{number}"
            uri = f"https://bitbucket.org/{slug}/pull-requests/{number}"
            yield Document(
                root,
                "bitbucket-pull-request",
                uri,
                title,
                _raw(pr, "summary"),
                project=slug,
                status=state,
                updated_at=_updated(pr),
            )
            # Only an explicit integer zero proves there are no comments.
            count = pr.get("comment_count")
            if not comments or (type(count) is int and count == 0):
                continue
            for comment in _items(api, f"{path}/{number}/comments"):
                parent = comment.get("pullrequest")
                if (
                    not isinstance(parent, dict)
                    or type(parent.get("id")) is not int
                    or parent["id"] != number
                ):
                    raise ValueError("bitbucket_parent_mismatch")
                if comment.get("deleted") is True or comment.get("pending") is True:
                    continue
                if comment.get("deleted") is not False or comment.get("pending") is not False:
                    raise ValueError("bitbucket_visibility_invalid")
                identity = comment["id"]
                suffix = "/_/diff" if comment.get("inline") else ""
                yield Document(
                    f"{root}:comment:{identity}",
                    "bitbucket-comment",
                    f"{uri}{suffix}#comment-{identity}",
                    title,
                    _raw(comment, "content"),
                    project=slug,
                    status=state,
                    updated_at=_updated(comment),
                )
