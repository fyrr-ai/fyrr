"""One item on a monday.com board, read with GraphQL.

https://developer.monday.com/api-reference/reference/boards
https://developer.monday.com/api-reference/reference/items-page
https://developer.monday.com/api-reference/reference/items
https://developer.monday.com/api-reference/reference/column-values-v2
https://developer.monday.com/api-reference/docs/api-versioning
https://developer.monday.com/api-reference/docs/error-handling

Without access the board answers InvalidBoardIdException, whose documented remedy is
"Verify that the board ID exists and that you have access to it".
"""

import json
from contextlib import contextmanager

from ._provider import ALICE, INDEXER, provider

BOARD, ITEM, COLUMN = 1800000042, "1800000007", "long_text_mkharbor"
# The answer below has exactly these fields. A different query is an error.
QUERY = """query Board($boards: [ID!]!, $columns: [String!]!) {
  boards(ids: $boards) {
    id state items_count
    items_page(limit: 100) {
      cursor
      items {
        id name state updated_at url board { id }
        column_values(ids: $columns) { id type text }
      }
    }
  }
}"""


@contextmanager
def fixture(work, marker):
    item = {
        "id": ITEM,
        "name": "Harbor notes",
        "state": "active",
        "updated_at": "2026-03-01T10:00:00Z",
        "url": f"https://example.monday.com/boards/{BOARD}/pulses/{ITEM}",
        "board": {"id": str(BOARD)},
        "column_values": [{"id": COLUMN, "type": "long_text", "text": marker}],
    }
    page = {"cursor": None, "items": [item]}
    board = {"id": str(BOARD), "state": "active", "items_count": 1, "items_page": page}
    extensions = {"request_id": "5e0c7a52-0000-4000-8000-000000000042"}

    def error(code):
        details = {"code": code, "error_data": {}, "status_code": 200}
        errors = [{"message": code, "path": ["boards"], "extensions": details}]
        return 200, {"data": [], "errors": errors, "extensions": extensions}

    def answer(request):
        if (request.method, request.path, request.query) != ("POST", "/v2", {}):
            return 404, {}
        if (
            request.headers.get("API-Version") != "2026-10"
            or request.headers.get("Content-Type") != "application/json"
        ):
            return 400, {}
        body = json.loads(request.body)
        if body["query"].split() != QUERY.split() or body["variables"] != {
            "boards": [str(BOARD)],
            "columns": [COLUMN],
        }:
            return error("InvalidArgumentException")
        if not request.allowed:
            return error("InvalidBoardIdException")
        return 200, {"data": {"boards": [board]}, "extensions": extensions}

    with provider(answer) as service:
        settings = {
            "api_endpoint": service.endpoint,
            "api_token": {"env": INDEXER},
            "profiles": [{"user_id": "alice", "api_token": {"env": ALICE}}],
        }
        scope, reader = {"board_id": BOARD, "column_ids": [COLUMN]}, "usr:profile:live:alice"
        yield settings, scope, service.env, reader, service.revoke, service.restore
