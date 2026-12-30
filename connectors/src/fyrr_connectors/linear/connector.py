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
from .._delegated import FILE_SCAN_FAILURES, DelegatedSnapshot
from .._filters import attributes, name
from .._http import entries
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document, Grant
from .._snapshot_http import client
from ..arrow import Upsert, document_changes
from ..connector import ContentBatch, ListingBatch, PermissionBatch, PrincipalBatch
from .config import KEY, UUID, Profile, Scope, Settings

# Reader proofs and root ID scans do not use display fields. The source
# needs them for both indexing and the row size check before granting access.
_METADATA = "creator { id displayName } assignee { id displayName } priority priorityLabel"
_PROOF = "creator { id } assignee { id } priority"
_QUERY = """
query TeamIssues($team: String!, $after: String, $first: Int!) {
  team(id: $team) {
    id%s
    issues(first: $first, after: $after, includeArchived: false, includeSubTeams: false) {
      nodes {
        id identifier title description url updatedAt
        %s
        team { id }
        project { name }
        state { name }
        comments(first: 30, orderBy: createdAt, includeArchived: false) {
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

_WORKSPACE = """
query WorkspaceTeams($after: String) {
  organization { id }
  teams(first: 50, after: $after) {
    nodes { id key private visibility }
    pageInfo { hasNextPage endCursor }
  }
}
"""


def _public(team: dict) -> bool:
    visibility = team.get("visibility")
    if visibility not in ("private", "restricted", "public") or not isinstance(
        team.get("private"), bool
    ):
        raise ValueError("linear_page_invalid")
    # Restricted sub-teams can have private=false.
    return visibility == "public" and team["private"] is False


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


def _comments(connection, issue: str) -> Iterator[str]:
    match connection:
        case {"nodes": raw, "pageInfo": {"hasNextPage": bool(more)}}:
            nodes = entries(raw, ValueError("linear_issue_invalid"))
        case _:
            raise ValueError("linear_issue_invalid")
    if len(nodes) > 30 or (more and len(nodes) != 30):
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


def _issue(node, team: str, binding: str, known: dict[str, str]) -> _Issue:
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
    parts.extend(_comments(node.get("comments"), identity))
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
            case {"errors": [{"extensions": {"code": "UNAUTHENTICATED"}}]}:
                raise _http.ApiError("http_failure", status=401)
            case {"errors": [{"extensions": {"code": "FORBIDDEN"}}]}:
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


class Linear(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    _scan_failures = frozenset({"request_limit", "document_limit"})
    _workspace_failures = FILE_SCAN_FAILURES | {
        "http_failure",
        "response_invalid",
        "linear_graphql_error",
        "linear_page_invalid",
        "linear_pagination_invalid",
        "linear_issue_invalid",
        "linear_issue_team_mismatch",
        "linear_team_ids_invalid",
    }
    _workspace: str | None = None
    _resolved: dict[str, str] | None = None
    _reading_roots = False
    _personal = False
    _start: str | None = None
    _checkpoint: str | None = None

    def _client(self):
        settings = self.context.settings
        return client(settings.api_endpoint, {"Authorization": settings.api_key.reveal()})

    def _team_nodes(self, api, keys: list[str], check: bool) -> Iterator[dict]:
        seen: set[str] = set()
        after = None
        while True:
            variables = {"keys": keys, "after": after} if keys else {"after": after}
            request = {"query": _TEAMS if keys else _WORKSPACE, "variables": variables}
            response = api.post_read("/graphql", json=request)
            data = _data(response, check=check or self._personal)
            if not isinstance(data, dict):
                raise ValueError("linear_page_invalid")
            if not keys:
                organization = data.get("organization")
                org = organization.get("id") if isinstance(organization, dict) else None
                if not isinstance(org, str) or not UUID.fullmatch(org):
                    raise ValueError("linear_page_invalid")
                if self._workspace is not None and self._workspace != org:
                    if self._personal and seen:
                        raise ValueError("linear_page_invalid")
                    raise ValueError("linear_workspace_mismatch")
                self._workspace = org
            nodes, after = _page(data.get("teams"), seen, 50)
            yield from nodes
            if after is None:
                return
            seen.add(after)

    def _teams(self, api, *, check=False) -> dict[str, str]:
        scope = self.context.scope.team_ids
        if scope == ("*",):
            found = self._discover(api, check)
            if self._personal:
                # A reader may see fewer teams or teams outside the source selection.
                assert self._resolved is not None
                return {key: team for key, team in found.items() if self._resolved.get(key) == team}
        else:
            keys = [team for team in scope if KEY.fullmatch(team)]
            if not keys:
                return {}
            if self._personal:
                # Resolve explicit keys only with the source account.
                assert self._resolved is not None
                return self._resolved
            found = {}
            for node in self._team_nodes(api, keys, check):
                key, team = node.get("key"), node.get("id")
                if key not in keys or not isinstance(team, str) or not UUID.fullmatch(team):
                    raise ValueError("linear_page_invalid")
                if key in found:
                    raise ValueError("linear_team_ids_invalid")
                found[key] = team
            if len(found) != len(keys) or len({found.get(t, t) for t in scope}) != len(scope):
                raise ValueError("linear_team_ids_invalid")
        # A team lost between the two passes cannot prove a revocation.
        if self._resolved is not None and self._resolved != found:
            raise ValueError("linear_team_ids_invalid")
        self._resolved = found
        return found

    def _discover(self, api, check: bool) -> dict[str, str]:
        previous: set[str] = set()
        if self._workspace is None:
            for stamp, identity in self._bindings():
                if stamp == "workspace":
                    if self._workspace is not None and self._workspace != identity:
                        raise ValueError("linear_workspace_mismatch")
                    self._workspace = identity
                else:
                    previous.add(identity)
        upgrading = self._workspace is None
        excluded = set(self.context.scope.exclude or ())
        selected = {}
        ids: set[str] = set()
        keys: set[str] = set()
        for node in self._team_nodes(api, [], check):
            key, team = node.get("key"), node.get("id")
            if (
                not isinstance(key, str)
                or not KEY.fullmatch(key)
                or not isinstance(team, str)
                or not UUID.fullmatch(team)
            ):
                raise ValueError("linear_page_invalid")
            if key in keys or team in ids:
                raise ValueError("linear_team_ids_invalid")
            ids.add(team)
            keys.add(key)
            if _public(node) and key not in excluded and team not in excluded:
                selected[key] = team
        if self._personal:
            return selected
        if upgrading:
            if previous:
                # Include even private and excluded teams in the identity check.
                if not previous <= ids:
                    raise ValueError("linear_workspace_mismatch")
            elif getattr(self, "_known", None):
                self._verify_issue(api, ids)
            elif self.context.full:
                raise ValueError("linear_workspace_mismatch")
        if not selected or excluded - keys - ids:
            raise ValueError("linear_team_ids_invalid")
        self._checkpoint = f"linear:workspace:{self._workspace}"
        return selected

    def _verify_issue(self, api, ids: set[str]) -> None:
        # UUID-only scopes stored no team ID in either the cursor or the revision.
        issue = min(self._known).removeprefix("linear:issue:")
        query = "query($id: String!) { issue(id: $id) { id team { id } } }"
        try:
            response = api.post_read("/graphql", json={"query": query, "variables": {"id": issue}})
        except ValueError as error:
            if getattr(error, "status", None) not in (400, 403, 404):
                raise
            raise ValueError("linear_workspace_mismatch") from None
        match response:
            case {"data": {"issue": {"id": actual, "team": {"id": str(team)}}}} if (
                actual == issue and team in ids and response.get("errors", []) == []
            ):
                return
        raise ValueError("linear_workspace_mismatch")

    def _delegate(self, profile: Principal) -> Self:
        assert isinstance(profile, Profile)
        delegate = super()._delegate(replace(profile, linear_user_id=None))  # type: ignore[type-var]
        delegate._resolved = self._resolved
        delegate._workspace = self._workspace
        delegate._personal = True
        delegate._known = self._known
        return delegate

    def access(self) -> dict[str, Grant]:
        if self.context.scope.team_ids == ("*",):
            # A different reader workspace denies only that reader. A broken
            # discovery page must stop the entire pass.
            self._scan_failures = self._workspace_failures
            if not self.context.settings.profiles:
                with self._client() as api:
                    self._teams(api)
        return super().access()

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        try:
            return super()._visible(profile, current)
        except (ValueError, _http.ApiError) as error:
            if getattr(error, "status", None) in (401, 403):
                return set()
            raise

    def _upserts(self, known: dict[str, str], seen: set[str]) -> Iterator[Upsert]:
        self._known = known
        yield from super()._upserts(known, seen)

    def _roots(self, known: dict[str, str]) -> set[str]:
        self._reading_roots = True
        try:
            return super()._roots(known)
        finally:
            self._reading_roots = False

    def _binding_cursors(self) -> Iterator[str]:
        for cursor in (self._start, *self.context.related_cursors):
            if cursor and cursor.startswith("linear:"):
                yield cursor

    def _bindings(self) -> Iterator[tuple[str, str]]:
        # A first read may only have another kind's cursor. A full reset
        # can still recover bindings from indexed revisions.
        saved = []
        for cursor in self._binding_cursors():
            saved.extend(cursor.removeprefix("linear:").split(","))
        for revision in chain(saved, getattr(self, "_known", {}).values()):
            stamp, separator, rest = revision.partition(":")
            if separator:
                yield stamp, rest.partition(":")[0]

    def _bind(self, pinned: dict[str, str]) -> None:
        verified = set()
        for stamp, identity in self._bindings():
            if stamp in pinned:
                if identity != pinned[stamp]:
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
        # Explicit lists can revoke the last profile without a team lookup.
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
        if any(not UUID.fullmatch(team) for team in self.context.scope.team_ids):
            self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        yield from super().listing(cursor)

    def _check(self) -> Iterator[int]:
        query = "query($team: String!) { team(id: $team) { id } }"
        with self._client() as api:
            resolved = self._teams(api, check=True)
            count = len(resolved)
            if count:
                yield count
            if self._workspace:
                return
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
        fields = _PROOF if self._personal or self._reading_roots else _METADATA
        linked = {
            p.linear_user_id or p.user_id: self._reader(p).removeprefix("usr:")
            for p in settings.profiles
            if p.linear_user_id or UUID.fullmatch(p.user_id)
        }
        with self._client() as api:
            resolved = self._teams(api)
            if self._workspace:
                selection = sorted(resolved)
            else:
                selection = list(self.context.scope.team_ids)
                stamps = {key: hashlib.sha256(key.encode()).hexdigest() for key in resolved}
                if stamps and not self._personal:
                    self._bind({stamps[key]: team for key, team in resolved.items()})
            for selected in selection:
                team = resolved.get(selected, selected)
                if self._workspace:
                    binding = f"workspace:{self._workspace}:"
                    query = _QUERY % (" key private visibility", fields)
                else:
                    binding = f"{stamps[selected]}:{team}:" if selected in resolved else ""
                    query = _QUERY % (" key" if binding else "", fields)
                seen: set[str] = set()
                after = None
                first = 50
                while True:
                    variables = {"team": team, "after": after, "first": first}
                    try:
                        response = api.post_read(
                            "/graphql", json={"query": query, "variables": variables}
                        )
                        data = _data(response, check=self._personal and self._workspace is not None)
                    except (ValueError, _http.ApiError) as exc:
                        # A team can refuse access even after a successful listing.
                        # Never keep partial proofs from a failed later page.
                        if (
                            self._workspace
                            and self._personal
                            and after is None
                            and getattr(exc, "status", None) == 403
                        ):
                            break
                        if exc.args != ("response_limit",) or first == 1:
                            raise
                        first //= 2
                        continue
                    match data:
                        case {"team": {"id": actual, "issues": issues} as result} if actual == team:
                            if binding and result.get("key") != selected:
                                raise ValueError("linear_team_ids_invalid")
                            if self._workspace and not _public(result):
                                raise ValueError("linear_page_invalid")
                            nodes, after = _page(issues, seen, first)
                        case _:
                            raise ValueError("linear_page_invalid")
                    for node in nodes:
                        issue = _issue(node, team, binding, getattr(self, "_known", {}))
                        yield replace(
                            issue,
                            author_account=linked.get(issue.proof[0] or ""),
                            assignee_account=linked.get(issue.proof[1] or ""),
                        )
                    if after is None:
                        break
                    seen.add(after)
