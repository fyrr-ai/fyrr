"""Read each selected team's active issues through Linear's GraphQL API."""

import hashlib
import json
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import datetime
from itertools import chain
from typing import Self

from .. import _http
from .._delegated import DelegatedSnapshot
from .._filters import attributes, name
from .._http import entries
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document
from .._snapshot_http import client
from ..arrow import Upsert, document_changes
from ..connector import ContentBatch, ListingBatch, PermissionBatch, PrincipalBatch
from .config import KEY, UUID, Profile, Scope, Settings

# Linear charges for the requested comment count on every issue, even empty ones.
_PREVIEW = 2
_WINDOW = 30
_QUERY = """
query TeamIssues($team: String!, $after: String, $first: Int!, $filter: IssueFilter) {
  team(id: $team) {
    id%s
    issues(
      first: $first, after: $after, includeArchived: false, includeSubTeams: false
      filter: $filter
    ) {
      nodes {
        id identifier title description url updatedAt
        creator { id displayName }
        assignee { id displayName }
        priority priorityLabel
        team { id }
        project { name }
        state { name }
        comments(first: %d, orderBy: createdAt, includeArchived: false) {
          nodes {
            issueId url createdAt body
            user { displayName }
            externalUser { displayName }
            botActor { name }
          }
          pageInfo { hasNextPage }
        }
      }
      pageInfo { hasNextPage endCursor }
    }
  }
}
"""

_TEAMS = """
query Teams($keys: [String!]!, $after: String) {
  teams(filter: {key: {in: $keys}}, first: 50, after: $after) {
    nodes { id key }
    pageInfo { hasNextPage endCursor }
  }
}
"""


def _field(node, key: str) -> str:
    value = node.get(key) if isinstance(node, dict) else None
    if not isinstance(value, str) or not value.strip():
        raise ValueError("linear_issue_invalid")
    return value


def _timestamp(node, key: str) -> datetime:
    try:
        stamp = datetime.fromisoformat(_field(node, key))
    except ValueError:
        raise ValueError("linear_issue_invalid") from None
    if stamp.tzinfo is None:
        raise ValueError("linear_issue_invalid")
    return stamp


def _author(comment) -> str:
    match comment:
        case {"externalUser": external, "user": user, "botActor": bot}:
            author = external if external is not None else user
            if author is not None:
                name = author.get("displayName") if isinstance(author, dict) else None
            elif bot is None or bot == {"name": None}:
                return "unknown"
            else:
                name = bot.get("name") if isinstance(bot, dict) else None
            if not isinstance(name, str):
                raise ValueError("linear_issue_invalid")
            return " ".join(name.split()) or "unknown"
        case _:
            raise ValueError("linear_issue_invalid")


def _comments(connection, issue: str, limit: int) -> Iterator[str]:
    match connection:
        case {"nodes": raw, "pageInfo": {"hasNextPage": bool(more)}}:
            nodes = entries(raw, ValueError("linear_issue_invalid"))
        case _:
            raise ValueError("linear_issue_invalid")
    if len(nodes) > limit or (more and len(nodes) != limit):
        raise ValueError("linear_pagination_invalid")
    seen = set()
    for comment in reversed(nodes):
        url = _field(comment, "url")
        if (
            # Inline comments belong to the issue's description and have a null issueId.
            "issueId" not in comment
            or comment["issueId"] not in (None, issue)
            or not re.fullmatch(r"https://linear[.]app/[^#<>\s]+#comment-[a-zA-Z0-9-]+", url)
            or url in seen
            or not isinstance(comment.get("body"), str)
        ):
            raise ValueError("linear_issue_invalid")
        seen.add(url)
        date = _timestamp(comment, "createdAt").date()
        yield f"{_author(comment)} ({date}): <{url}>\n{comment['body']}"


@dataclass(frozen=True)
class _Issue(Document):
    binding: str
    known: str | None
    proof: tuple[str | None, str | None, float | None]

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        change = super().upsert(readers, limit)
        revision = self.binding + change.source_revision
        # Prove identities and priority, never mutable display names. Older
        # issues acquire these fields on their next edit.
        if self.known != revision:
            data = json.dumps([change.source_revision, self.proof])
            revision = self.binding + hashlib.sha256(data.encode()).hexdigest()
        return replace(change, source_revision=revision)


def _issue(node, team: str, binding: str, known: dict[str, str], limit: int) -> _Issue:
    if _field(node.get("team"), "id") != team:
        raise ValueError("linear_issue_team_mismatch")
    identity, url = _field(node, "id"), _field(node, "url")
    if (
        not UUID.fullmatch(identity)
        or not url.startswith("https://linear.app/")
        or "project" not in node
        or "description" not in node
        or not isinstance(node["description"], str | None)
    ):
        raise ValueError("linear_issue_invalid")
    # The snapshot hashes the complete text for both content and reader
    # proofs. Comment changes need not advance the issue's updatedAt.
    parts = [node["description"]] if node["description"] else []
    parts.extend(_comments(node.get("comments"), identity, limit))
    return _Issue(
        binding=binding,
        known=known.get(f"linear:issue:{identity}"),
        proof=(
            _field(node["creator"], "id") if node.get("creator") is not None else None,
            _field(node["assignee"], "id") if node.get("assignee") is not None else None,
            node.get("priority"),
        ),
        author=name(node.get("creator"), "displayName"),
        attributes=attributes(
            type="issue",
            priority=name(node, "priorityLabel"),
            assignee=name(node.get("assignee"), "displayName"),
        ),
        root_id=f"linear:issue:{identity}",
        source_type="linear-issue",
        source_uri=url,
        title=f"{_field(node, 'identifier')} {_field(node, 'title')}",
        text="\n\n".join(parts),
        project=_field(node["project"], "name") if node["project"] is not None else None,
        status=_field(node.get("state"), "name"),
        updated_at=_timestamp(node, "updatedAt"),
    )


def _data(response, *, check=False):
    # A 200 can contain both partial data and GraphQL errors.
    if check:
        match response:
            case {"errors": [{"extensions": {"code": "UNAUTHENTICATED"}}, *_]}:
                raise _http.ApiError("http_failure", status=401)
            case {"errors": [{"extensions": {"code": "FORBIDDEN"}}, *_]}:
                raise _http.ApiError("http_failure", status=403)
    if not isinstance(response, dict) or response.get("errors", []) != []:
        raise ValueError("linear_graphql_error")
    return response.get("data")


def _page(connection, seen: set[str], first: int):
    match connection:
        case {"nodes": raw, "pageInfo": info}:
            nodes = entries(raw, ValueError("linear_page_invalid"))
        case _:
            raise ValueError("linear_page_invalid")
    match info:
        case {"hasNextPage": bool(more), "endCursor": cursor}:
            if cursor is not None and (
                not isinstance(cursor, str)
                or not cursor.strip()
                or len(cursor) > 4096
                or cursor in seen
            ):
                raise ValueError("linear_pagination_invalid")
            if len(nodes) > first or (not nodes and (more or seen)) or (more and cursor is None):
                raise ValueError("linear_pagination_invalid")
            return nodes, cursor if more else None
        case _:
            raise ValueError("linear_pagination_invalid")


def _issue_page(api, team, key, binding, known, first, after, seen):
    def read(ids=None):
        count = len(ids) if ids else first
        variables = {"team": team, "after": None if ids else after, "first": count}
        if ids:
            variables["filter"] = {"id": {"in": ids}}
        query = _QUERY % (" key" if binding else "", _WINDOW if ids else _PREVIEW)
        response = api.post_read("/graphql", json={"query": query, "variables": variables})
        match _data(response):
            case {"team": {"id": actual, "issues": issues} as result} if actual == team:
                if binding and result.get("key") != key:
                    raise ValueError("linear_team_ids_invalid")
                return _page(issues, set() if ids else seen, count)
            case _:
                raise ValueError("linear_page_invalid")

    nodes, following = read()
    page: dict[str, _Issue] = {}
    pending = []
    for node in nodes:
        issue = _issue(node, team, binding, known, _PREVIEW)
        if node["id"] in page:
            raise ValueError("invalid_snapshot")
        page[node["id"]] = issue
        if node["comments"]["pageInfo"]["hasNextPage"]:
            pending.append(node["id"])
    if pending:
        # Replace the whole issue so a concurrent edit cannot splice together
        # two versions. The filtered response may arrive in a different order.
        full, extra = read(pending)
        if extra is not None or len(full) != len(pending):
            raise ValueError("linear_page_invalid")
        missing = set(pending)
        for node in full:
            issue = _issue(node, team, binding, known, _WINDOW)
            if node["id"] not in missing:
                raise ValueError("linear_page_invalid")
            missing.remove(node["id"])
            page[node["id"]] = issue
    return page.values(), following


class Linear(DelegatedSnapshot[Settings, Scope]):
    _scan_failures = frozenset({"request_limit", "document_limit"})
    Settings = Settings
    Scope = Scope

    _resolved: dict[str, str] | None = None
    _personal = False
    _start: str | None = None
    _checkpoint: str | None = None

    def _teams(self, api, *, check=False) -> dict[str, str]:
        scope = self.context.scope.team_ids
        keys = [team for team in scope if KEY.fullmatch(team)]
        if not keys:
            return {}
        if self._personal:
            # Personal credentials may belong to another workspace with the same keys.
            assert self._resolved is not None
            return self._resolved
        found: dict[str, str] = {}
        seen: set[str] = set()
        after = None
        while True:
            variables = {"keys": keys, "after": after}
            response = api.post_read("/graphql", json={"query": _TEAMS, "variables": variables})
            match _data(response, check=check):
                case {"teams": connection}:
                    nodes, after = _page(connection, seen, 50)
                case _:
                    raise ValueError("linear_page_invalid")
            for node in nodes:
                key, team = node.get("key"), node.get("id")
                if key not in keys or not isinstance(team, str) or not UUID.fullmatch(team):
                    raise ValueError("linear_page_invalid")
                if key in found:
                    raise ValueError("linear_team_ids_invalid")
                found[key] = team
            if after is None:
                break
            seen.add(after)
        if (
            len(found) != len(keys)
            or len({found.get(t, t) for t in scope}) != len(scope)
            or (self._resolved is not None and self._resolved != found)
        ):
            raise ValueError("linear_team_ids_invalid")
        self._resolved = found
        return found

    def _delegate(self, profile: Principal) -> Self:
        assert isinstance(profile, Profile)
        delegate = super()._delegate(replace(profile, linear_user_id=None))  # type: ignore[type-var]
        delegate._resolved = self._resolved
        delegate._personal = True
        delegate._known = self._known
        return delegate

    def _upserts(self, known: dict[str, str], seen: set[str]) -> Iterator[Upsert]:
        self._known = known
        yield from super()._upserts(known, seen)

    def _binding_cursors(self) -> Iterator[str]:
        for cursor in (self._start, *self.context.related_cursors):
            if cursor and cursor.startswith("linear:"):
                yield cursor

    def _bind(self, pinned: dict[str, str]) -> None:
        # A first read may only have another kind's cursor. A full reset
        # discards all cursors and needs an indexed revision for each key.
        saved = []
        for cursor in self._binding_cursors():
            saved.extend(cursor.removeprefix("linear:").split(","))
        verified = set()
        for revision in chain(saved, getattr(self, "_known", {}).values()):
            stamp, _, rest = revision.partition(":")
            if stamp in pinned:
                if rest.partition(":")[0] != pinned[stamp]:
                    raise ValueError("linear_team_ids_invalid")
                verified.add(stamp)
        if self.context.full and verified != pinned.keys():
            raise ValueError("linear_team_ids_invalid")
        self._checkpoint = "linear:" + ",".join(
            f"{key}:{team}" for key, team in sorted(pinned.items())
        )

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        self._start = cursor
        for batch in super().content(cursor):
            if self._checkpoint:
                cursor = self._checkpoint
                batch = replace(batch, cursor=cursor)
            yield batch
        # An initially empty team has no document revision to remember it by.
        if self._checkpoint and self._checkpoint != cursor:
            yield ContentBatch(changes=document_changes([]), cursor=self._checkpoint)

    def permissions(self, cursor: str | None) -> Iterator[PermissionBatch]:
        self._start = cursor
        yield from super().permissions(cursor)

    def members(self, cursor: str | None) -> Iterator[PrincipalBatch]:
        self._start = cursor
        yield from super().members(cursor)

    def split_batches(self, kind, cursor, entries, make):
        # Removing the last profile revokes access without listing teams.
        # Keep the durable binding even though _bind did not run.
        checkpoint = self._checkpoint
        if not checkpoint and not self.context.settings.profiles:
            checkpoint = next(self._binding_cursors(), None)

        # Size non-content batches with the cursor that will actually be sent.
        def bound(rows, part, last):
            batch = make(rows, part, last)
            return replace(batch, cursor=checkpoint) if checkpoint else batch

        yield from super().split_batches(kind, cursor, entries, bound)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        self._start = cursor
        if any(KEY.fullmatch(team) for team in self.context.scope.team_ids):
            self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        yield from super().listing(cursor)

    def _check(self) -> Iterator[int]:
        settings = self.context.settings
        query = "query($team: String!) { team(id: $team) { id } }"
        with client(settings.api_endpoint, {"Authorization": settings.api_key.reveal()}) as api:
            resolved = self._teams(api, check=True)
            count = len(resolved)
            if count:
                yield count
            for team in self.context.scope.team_ids:
                if team in resolved:
                    continue
                response = api.post_read(
                    "/graphql", json={"query": query, "variables": {"team": team}}
                )
                match _data(response, check=True):
                    case {"team": {"id": actual}} if actual == team:
                        count += 1
                        yield count
                    case _:
                        raise ValueError("linear_graphql_error")

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        linked = {
            p.linear_user_id or p.user_id: self._reader(p).removeprefix("usr:")
            for p in settings.profiles
            if p.linear_user_id or UUID.fullmatch(p.user_id)
        }
        with client(settings.api_endpoint, {"Authorization": settings.api_key.reveal()}) as api:
            resolved = self._teams(api)
            stamps = {key: hashlib.sha256(key.encode()).hexdigest() for key in resolved}
            if stamps and not self._personal:
                self._bind({stamps[key]: team for key, team in resolved.items()})
            for selected in self.context.scope.team_ids:
                team = resolved.get(selected, selected)
                binding = f"{stamps[selected]}:{team}:" if selected in resolved else ""
                known = getattr(self, "_known", {})
                seen: set[str] = set()
                after = None
                first = 50
                while True:
                    try:
                        issues, after = _issue_page(
                            api, team, selected, binding, known, first, after, seen
                        )
                    except ValueError as exc:
                        if exc.args != ("response_limit",) or first == 1:
                            raise
                        first //= 2
                        continue
                    for issue in issues:
                        yield replace(
                            issue,
                            author_account=linked.get(issue.proof[0] or ""),
                            assignee_account=linked.get(issue.proof[1] or ""),
                        )
                    if after is None:
                        break
                    seen.add(after)
