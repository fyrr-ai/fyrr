"""Read each selected team's active issues through Linear's GraphQL API."""

import re
from collections.abc import Iterator
from datetime import datetime

from .. import _http
from .._delegated import DelegatedSnapshot
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import UUID, Scope, Settings

# Linear multiplies the cost of the nested connection by 50 issues. Keep
# the newest 30 comments (including replies) within one GraphQL request.
_QUERY = """
query TeamIssues($team: String!, $after: String, $first: Int!) {
  team(id: $team) {
    id
    issues(first: $first, after: $after, includeArchived: false, includeSubTeams: false) {
      nodes {
        id identifier title description url updatedAt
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


def _issue(node, team: str) -> Document:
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
    return Document(
        root_id=f"linear:issue:{identity}",
        source_type="linear-issue",
        source_uri=url,
        title=f"{_field(node, 'identifier')} {_field(node, 'title')}",
        text="\n\n".join(parts),
        project=_field(node["project"], "name") if node["project"] is not None else None,
        status=_field(node.get("state"), "name"),
        updated_at=_timestamp(node, "updatedAt"),
    )


def _page(response, team: str, seen: set[str], first: int):
    # A 200 can contain both partial data and GraphQL errors.
    if not isinstance(response, dict) or response.get("errors", []) != []:
        raise ValueError("linear_graphql_error")
    match response.get("data"):
        case {"team": {"id": actual, "issues": {"nodes": raw, "pageInfo": info}}} if actual == team:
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

    def _check(self) -> Iterator[int]:
        settings = self.context.settings
        query = "query($team: String!) { team(id: $team) { id } }"
        with client(settings.api_endpoint, {"Authorization": settings.api_key.reveal()}) as api:
            for count, team in enumerate(self.context.scope.team_ids, 1):
                response = api.post_read(
                    "/graphql", json={"query": query, "variables": {"team": team}}
                )
                match response:
                    case {"errors": [{"extensions": {"code": "UNAUTHENTICATED"}}, *_]}:
                        raise _http.ApiError("http_failure", status=401)
                    case {"errors": [{"extensions": {"code": "FORBIDDEN"}}, *_]}:
                        raise _http.ApiError("http_failure", status=403)
                    case {"data": {"team": {"id": actual}}} if (
                        actual == team and response.get("errors", []) == []
                    ):
                        yield count
                    case _:
                        raise ValueError("linear_graphql_error")

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        with client(settings.api_endpoint, {"Authorization": settings.api_key.reveal()}) as api:
            for team in self.context.scope.team_ids:
                seen: set[str] = set()
                after = None
                first = 50
                while True:
                    variables = {"team": team, "after": after, "first": first}
                    try:
                        response = api.post_read(
                            "/graphql", json={"query": _QUERY, "variables": variables}
                        )
                    except ValueError as exc:
                        if exc.args != ("response_limit",) or first == 1:
                            raise
                        first //= 2
                        continue
                    nodes, after = _page(response, team, seen, first)
                    for node in nodes:
                        yield _issue(node, team)
                    if after is None:
                        break
                    seen.add(after)
