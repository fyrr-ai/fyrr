"""One Trello card on a private board whose second member is the reader."""

import time
from contextlib import ExitStack, contextmanager

import requests

API = "https://api.trello.com"


@contextmanager
def account(case, credentials):
    board = case["scope"]["board_id"]
    path = f"/1/boards/{board}"

    with ExitStack() as cleanup:
        session = cleanup.enter_context(requests.Session())
        session.trust_env = False

        def call(method, path, key, token, **params):
            auth = f'OAuth oauth_consumer_key="{credentials[key]}", '
            auth += f'oauth_token="{credentials[token]}"'
            return session.request(
                method,
                API + path,
                params=params,
                headers={"Authorization": auth},
                timeout=30,
                allow_redirects=False,
            )

        def read(path, key="api_key", token="token", **params):
            response = call("GET", path, key, token, **params)
            response.raise_for_status()
            return response.json()

        def cards(key="api_key", token="token"):
            fields = "idBoard,closed,name,desc,dateLastActivity,shortLink"
            return call("GET", path + "/cards", key, token, filter="visible", fields=fields)

        alice = ("reader_api_key", "reader_token")
        member = read("/1/members/me", *alice, fields="id")["id"]
        # Trello lets the last admin leave, which orphans the board for good.
        for token in ("token", "admin_token"):
            if read("/1/members/me", token=token, fields="id")["id"] == member:
                raise ValueError("The reader must not be the board owner")
        if read(path, fields="prefs")["prefs"]["permissionLevel"] != "private":
            raise AssertionError("Trello board is not private")
        response = cards()
        response.raise_for_status()
        original = response.json()

        def check_access(allowed):
            deadline = time.monotonic() + 60
            while (response := cards(*alice)).status_code != (200 if allowed else 401):
                if time.monotonic() > deadline:
                    raise AssertionError("Unexpected Trello board visibility")
                time.sleep(2)
            if allowed and response.json() != original:
                raise AssertionError("The reader sees different cards")
            # An invalid token also returns 401 and would not prove a lost membership.
            read("/1/members/me", *alice, fields="id")
            response = cards()
            response.raise_for_status()
            if response.json() != original:
                raise AssertionError("Indexed cards changed")

        def member_call(method, **params):
            target = f"{path}/members/{member}"
            response = call(method, target, "api_key", "admin_token", **params)
            response.raise_for_status()

        def revoke():
            member_call("DELETE")
            check_access(False)

        def restore():
            member_call("PUT", type="normal")
            check_access(True)

        cleanup.callback(restore)
        restore()
        env = {"FYRR_TRELLO_" + key.upper(): value for key, value in credentials.items()}
        # Only this module may use the token that can change membership.
        del env["FYRR_TRELLO_ADMIN_TOKEN"]
        settings = {
            "api_endpoint": API,
            "api_key": {"env": "FYRR_TRELLO_API_KEY"},
            "token": {"env": "FYRR_TRELLO_TOKEN"},
            "profiles": [
                {
                    "user_id": "alice",
                    "api_key": {"env": "FYRR_TRELLO_READER_API_KEY"},
                    "token": {"env": "FYRR_TRELLO_READER_TOKEN"},
                }
            ],
        }
        yield settings, case["scope"], env, "usr:profile:live:alice", revoke, restore
