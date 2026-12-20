"""Read each selected team's active issues through Linear's GraphQL API."""

from collections.abc import Iterator
from datetime import datetime

from .._delegated import DelegatedSnapshot
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import UUID, Scope, Settings

_QUERY = """
query TeamIssues($team: String!, $after: String) {
  team(id: $team) {
    id
    issues(first: 50, after: $after, includeArchived: false, includeSubTeams: false) {
      nodes {
        id identifier title description url updatedAt
        team { id }
        project { name }
        state { name }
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


def _issue(node, team: str) -> Document:
    if _field(node.get("team"), "id") != team:
        raise ValueError("linear_issue_team_mismatch")
    identity, url = _field(node, "id"), _field(node, "url")
    try:
        updated = datetime.fromisoformat(_field(node, "updatedAt"))
    except ValueError:
        raise ValueError("linear_issue_invalid") from None
    if (
        not UUID.fullmatch(identity)
        or not url.startswith("https://linear.app/")
        or updated.tzinfo is None
        or "project" not in node
        or "description" not in node
        or not isinstance(node["description"], str | None)
    ):
        raise ValueError("linear_issue_invalid")
    return Document(
        root_id=f"linear:issue:{identity}",
        source_type="linear-issue",
        source_uri=url,
        title=f"{_field(node, 'identifier')} {_field(node, 'title')}",
        text=node["description"] or "",
        project=_field(node["project"], "name") if node["project"] is not None else None,
        status=_field(node.get("state"), "name"),
        updated_at=updated,
    )


def _page(response, team: str, seen: set[str]):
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
            if len(nodes) > 50 or (not nodes and (more or seen)) or (more and cursor is None):
                raise ValueError("linear_pagination_invalid")
            return nodes, cursor if more else None
        case _:
            raise ValueError("linear_pagination_invalid")


class Linear(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        with client(settings.api_endpoint, {"Authorization": settings.api_key.reveal()}) as api:
            for team in self.context.scope.team_ids:
                seen: set[str] = set()
                after = None
                while True:
                    variables = {"team": team, "after": after}
                    response = api.post_read(
                        "/graphql", json={"query": _QUERY, "variables": variables}
                    )
                    nodes, after = _page(response, team, seen)
                    for node in nodes:
                        yield _issue(node, team)
                    if after is None:
                        break
                    seen.add(after)
