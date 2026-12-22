"""One private monday.com board shared with a second account member."""

import time
from contextlib import ExitStack, contextmanager

import requests

API = "https://api.monday.com"
READ = """query ($board: [ID!]!, $item: [ID!]!) {
  me { id }
  boards(ids: $board) { id board_kind }
  items(ids: $item) { id name state updated_at column_values { id text } }
}"""
REVOKE = """mutation ($board: ID!, $users: [ID!]!) {
  delete_subscribers_from_board(board_id: $board, user_ids: $users) { id }
}"""
RESTORE = """mutation ($board: ID!, $users: [ID!]!) {
  add_users_to_board(board_id: $board, user_ids: $users, kind: subscriber) { id }
}"""


@contextmanager
def account(case, credentials):
    board = str(case["scope"]["board_id"])
    prefix, item = case["expected"]["root_id"].rsplit(":", 1)
    if prefix != f"monday:board:{board}:item":
        raise ValueError
    with ExitStack() as cleanup:
        session = cleanup.enter_context(requests.Session())
        session.trust_env = False

        def api(key, query, **variables):
            response = session.post(
                f"{API}/v2",
                json={"query": query, "variables": variables},
                headers={"Authorization": credentials[key], "API-Version": "2026-10"},
                timeout=30,
                allow_redirects=False,
            )
            response.raise_for_status()
            result = response.json()
            # monday.com reports GraphQL errors with HTTP 200.
            if result.get("errors") or not result.get("data"):
                raise PermissionError
            return result["data"]

        def read(key):
            return api(key, READ, board=[board], item=[item])

        original, alice = read("token"), read("reader_token")["me"]["id"]
        if (
            original["me"]["id"] == alice
            or original["boards"] != [{"id": board, "board_kind": "private"}]
            or len(original["items"]) != 1
        ):
            raise ValueError

        def check_access(allowed):
            # The account stays valid, so an empty answer means the board is hidden.
            shown = {key: original[key] if allowed else [] for key in ("boards", "items")}
            expected = {"me": {"id": alice}, **shown}
            deadline = time.monotonic() + 30
            while read("reader_token") != expected:
                if time.monotonic() > deadline:
                    raise AssertionError("Unexpected monday.com item visibility")
                time.sleep(2)
            if read("token") != original:
                raise AssertionError("Indexed item changed")

        def revoke():
            api("token", REVOKE, board=board, users=[alice])
            check_access(False)

        def restore():
            api("token", RESTORE, board=board, users=[alice])
            check_access(True)

        cleanup.callback(restore)
        restore()
        yield (
            {
                "api_endpoint": API,
                "api_token": {"env": "FYRR_LIVE_TOKEN"},
                "profiles": [{"user_id": "alice", "api_token": {"env": "FYRR_LIVE_READER"}}],
            },
            case["scope"],
            {
                "FYRR_LIVE_TOKEN": credentials["token"],
                "FYRR_LIVE_READER": credentials["reader_token"],
            },
            "usr:profile:live:alice",
            revoke,
            restore,
        )
