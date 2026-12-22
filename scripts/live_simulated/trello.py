"""One card on a private board. The reader loses it when they leave the board.

https://developer.atlassian.com/cloud/trello/rest/api-group-boards/
https://developer.atlassian.com/cloud/trello/guides/rest-api/nested-resources/
https://developer.atlassian.com/cloud/trello/guides/rest-api/authorization/
https://developer.atlassian.com/cloud/trello/guides/rest-api/status-codes/
"""

import secrets
from contextlib import contextmanager
from urllib.parse import parse_qsl, urlsplit

from fake_http import JsonHandler, Serving

BOARD = {"id": "65e1a4c0f3b2d1908e7c6a51", "closed": False}


@contextmanager
def fixture(work, marker):
    card = {
        "id": "65e1a4d2f3b2d1908e7c6a7f",
        "idBoard": BOARD["id"],
        "closed": False,
        "name": marker,
        "desc": "Synthetic card",
        "dateLastActivity": "2026-03-01T10:00:00.123Z",
        "shortLink": "Qw3rTy8Z",
    }
    routes = {
        f"/1/boards/{BOARD['id']}": ({"fields"}, BOARD),
        f"/1/boards/{BOARD['id']}/cards": ({"filter", "limit", "fields"}, card),
    }
    env, accounts = {}, {}
    for user in ("INDEXER", "ALICE"):
        key, token = secrets.token_hex(16), "ATTA" + secrets.token_hex(36)
        env |= {f"FYRR_SIMULATED_{user}_KEY": key, f"FYRR_SIMULATED_{user}_TOKEN": token}
        accounts[f'OAuth oauth_consumer_key="{key}", oauth_token="{token}"'] = user
    members = {"INDEXER", "ALICE"}

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = dict(parse_qsl(url.query, keep_blank_values=True))
            user = accounts.get(self.headers.get("Authorization"))
            if user is None:
                return self.send_json(401, b"invalid token")
            if url.path not in routes:
                return self.send_json(404, b"")
            # Trello also answers 401 to a valid user without permission.
            if user not in members:
                return self.send_json(401, b"unauthorized permission requested")
            parameters, record = routes[url.path]
            fields = query.get("fields", "").split(",")
            limit = query.get("limit", "1000")
            if (
                query.keys() - parameters
                or set(fields) - record.keys()
                or query.get("filter", "visible") != "visible"
                or not (limit.isdecimal() and 1 <= int(limit) <= 1000)
            ):
                return self.send_json(400, b"invalid value")
            body = {field: record[field] for field in ("id", *fields)}
            self.send_json(200, [body] if record is card else body)

    def account(user):
        return {
            "api_key": {"env": f"FYRR_SIMULATED_{user}_KEY"},
            "token": {"env": f"FYRR_SIMULATED_{user}_TOKEN"},
        }

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            **account("INDEXER"),
            "profiles": [{"user_id": "alice", **account("ALICE")}],
        }
        yield (
            settings,
            {"board_id": BOARD["id"]},
            env,
            "usr:profile:live:alice",
            lambda: members.discard("ALICE"),
            lambda: members.add("ALICE"),
        )
