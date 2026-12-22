"""One Notion record moved into and out of the only page tree the reader's token can open.

The reader token is an OAuth token limited to the shared parent. It names its user as
owner, so the connector accepts it, but the move changes what that token can open, not
what the person can open. A personal token of a second member needs no change here.
"""

import time
from contextlib import contextmanager

import requests


class Api:
    def __init__(self, token):
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.headers.update(
            {"Authorization": "Bearer " + token, "Notion-Version": "2025-09-03"}
        )

    def __call__(self, method, path, body=None, *, missing=False):
        for _ in range(5):
            response = self.session.request(
                method,
                "https://api.notion.com/v1/" + path,
                json=body,
                timeout=25,
                allow_redirects=False,
            )
            if response.status_code not in (409, 429):
                break
            time.sleep(min(float(response.headers.get("Retry-After", 2)), 30))
        if missing and response.status_code == 404:
            return None
        if response.status_code != 200:
            raise ValueError
        return response.json()


@contextmanager
def account(case, credentials):
    """`case["parents"]` holds the `shared` and `private` page IDs."""
    [record] = case["scope"]["root_pages"]
    primary = Api(credentials["token"])
    writer = Api(credentials["writer_token"])
    reader = Api(credentials["reader_token"])
    user = reader("GET", "users/me")["bot"]["owner"]["user"]["id"]

    def edited():
        return primary("GET", f"pages/{record}")["last_edited_time"]

    def move(parent, readable):
        before = edited()
        target = case["parents"][parent]
        if writer("GET", f"pages/{record}")["parent"].get("page_id") != target:
            writer(
                "POST",
                f"pages/{record}/move",
                {"parent": {"type": "page_id", "page_id": target}},
            )
        deadline = time.monotonic() + 60
        while (reader("GET", f"pages/{record}", missing=True) is not None) != readable:
            if time.monotonic() > deadline:
                raise AssertionError("source access unchanged")
            time.sleep(2)
        # An edit would change the indexed revision and hide the document by itself.
        if edited() != before:
            raise AssertionError("move edited the record")

    def revoke():
        move("private", False)

    def restore():
        move("shared", True)

    settings = {
        "token": {"env": "FYRR_LIVE_TOKEN"},
        "profiles": [{"user_id": user, "token": {"env": "FYRR_LIVE_READER_TOKEN"}}],
    }
    env = {
        "FYRR_LIVE_TOKEN": credentials["token"],
        "FYRR_LIVE_READER_TOKEN": credentials["reader_token"],
    }
    try:
        restore()
        yield settings, case["scope"], env, "usr:notion:" + user, revoke, restore
    finally:
        restore()
