"""Active monday.com items with explicitly selected text fields."""

import re
from collections.abc import Iterator
from datetime import datetime

from .._delegated import DelegatedSnapshot
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings

_PAGE = """{
  cursor
  items {
    id name state updated_at url board { id }
    column_values(ids: $columns) { id type text }
  }
}"""
_FIRST = (
    """query Board($boards: [ID!]!, $columns: [String!]!) {
  boards(ids: $boards) {
    id state items_count
    items_page(limit: 100) """
    + _PAGE
    + " } }"
)
_NEXT = (
    """query Next($cursor: String!, $columns: [String!]!) {
  next_items_page(cursor: $cursor, limit: 100) """
    + _PAGE
    + " }"
)


def _query(api, query, variables) -> dict:
    response = api.post_read("/v2", json={"query": query, "variables": variables})
    if (
        not isinstance(response, dict)
        or response.get("errors", []) != []
        or "error_code" in response
        or "error_message" in response
        or not isinstance(response.get("data"), dict)
    ):
        raise ValueError("monday_graphql_invalid")
    return response["data"]


def _document(item, board: str, columns: list[str]) -> Document:
    try:
        identity, name, url = item["id"], item["name"], item["url"]
        updated = datetime.fromisoformat(item["updated_at"])
        if (
            item["board"]["id"] != board
            or item["state"] != "active"
            or not re.fullmatch(r"[1-9][0-9]{0,18}", identity)
            or not isinstance(name, str)
            or not name.strip()
            or updated.tzinfo is None
            or not re.fullmatch(
                rf"https://[a-zA-Z0-9-]+\.monday\.com/boards/{board}/pulses/{identity}", url
            )
        ):
            raise ValueError
    except (TypeError, KeyError, ValueError):
        raise ValueError("monday_item_invalid") from None
    error = ValueError("monday_columns_invalid")
    values: dict[str, str] = {}
    for value in entries(item.get("column_values"), error):
        key = value.get("id")
        if (
            key not in columns
            or key in values
            or value.get("type") not in ("text", "long_text")
            or "text" not in value
            or not isinstance(value["text"], str | None)
        ):
            raise error
        values[key] = value["text"] or ""
    if len(values) != len(columns):
        raise error
    return Document(
        f"monday:board:{board}:item:{identity}",
        "monday-item",
        url,
        name,
        "\n".join(values[key] for key in columns if values[key]),
        project=board,
        updated_at=updated,
    )


class Monday(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        board = str(self.context.scope.board_id)
        columns = self.context.scope.column_ids
        headers = {
            "Authorization": self.context.settings.api_token.reveal(),
            "API-Version": "2026-10",
        }
        with client(self.context.settings.api_endpoint, headers) as api:
            response = _query(api, _FIRST, {"boards": [board], "columns": columns})
            error = ValueError("monday_board_invalid")
            boards = entries(response.get("boards"), error)
            if (
                len(boards) != 1
                or boards[0].get("id") != board
                or boards[0].get("state") != "active"
            ):
                raise error
            total, page = boards[0].get("items_count"), boards[0].get("items_page")
            if type(total) is not int or total < 0:
                raise error
            if total > MAX_ENTRIES:
                raise ValueError("document_limit")
            error = ValueError("monday_pagination_invalid")
            seen: set[str] = set()
            count = 0
            while True:
                if not isinstance(page, dict) or "cursor" not in page:
                    raise error
                items = entries(page.get("items"), error)
                count += len(items)
                cursor = page["cursor"]
                if len(items) > 100 or count > total or (cursor is None) != (count == total):
                    raise error
                if cursor is not None and (
                    not items
                    or not isinstance(cursor, str)
                    or not cursor.strip()
                    or len(cursor) > 8192
                    or cursor in seen
                ):
                    raise error
                for item in items:
                    yield _document(item, board, columns)
                if cursor is None:
                    return
                seen.add(cursor)
                response = _query(api, _NEXT, {"cursor": cursor, "columns": columns})
                page = response.get("next_items_page")
