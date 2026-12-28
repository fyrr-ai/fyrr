"""One event on a Google calendar shared with a second service account.

The first service account owns the calendar, so no person's account is involved.
"""

import json
import time
from contextlib import ExitStack, contextmanager
from urllib.parse import quote

import requests
from google.auth.transport.requests import Request
from google.oauth2 import service_account

API = "https://www.googleapis.com"
SCOPES = "https://www.googleapis.com/auth/"


@contextmanager
def account(case, credentials):
    calendar = case["scope"]["calendar_id"]
    event = case["expected"]["root_id"].removeprefix(f"google-calendar:{calendar}:")
    root = f"/calendar/v3/calendars/{quote(calendar, safe='')}"
    with ExitStack() as cleanup:
        session = cleanup.enter_context(requests.Session())
        session.trust_env = False

        def login(key, scope):
            # Each token lasts an hour, so sign in on every run.
            account = service_account.Credentials.from_service_account_info(
                json.loads(credentials[key]), scopes=[SCOPES + scope]
            )
            account.refresh(Request(session))
            return account.service_account_email, account.token

        _, owner = login("service_account", "calendar")
        reader, alice = login("reader_service_account", "calendar.events.readonly")

        def request(token, method, path, **options):
            return session.request(
                method,
                API + root + path,
                headers={"Authorization": f"Bearer {token}"},
                timeout=30,
                allow_redirects=False,
                **options,
            )

        def api(method, path, **options):
            response = request(owner, method, path, **options)
            response.raise_for_status()
            return response.json() if response.content else None

        def record(token):
            response = request(token, "GET", f"/events/{event}")
            if response.status_code == 404:
                return None
            response.raise_for_status()
            found = response.json()
            return {key: found.get(key) for key in ("id", "etag", "status", "summary", "updated")}

        original = record(owner)
        if original is None or original["status"] != "confirmed":
            raise AssertionError("Test event missing")

        def shared():
            # A public or domain rule would keep the event visible after the removal.
            rules = api("GET", "/acl", params={"maxResults": 250})["items"]
            if any(rule["scope"]["type"] != "user" for rule in rules):
                raise AssertionError("Another rule decides the reader's access")
            return any(rule["scope"]["value"] == reader for rule in rules)

        def check_access(allowed):
            deadline = time.monotonic() + 60
            while record(alice) != (original if allowed else None):
                if time.monotonic() > deadline:
                    raise AssertionError("Unexpected Google Calendar visibility")
                time.sleep(1)
            if record(owner) != original:
                raise AssertionError("Indexed event changed")

        def revoke():
            api("DELETE", "/acl/" + quote(f"user:{reader}", safe=""))
            check_access(False)

        def restore():
            if not shared():
                api(
                    "POST",
                    "/acl",
                    params={"sendNotifications": "false"},
                    json={"role": "reader", "scope": {"type": "user", "value": reader}},
                )
            check_access(True)

        cleanup.callback(restore)
        restore()
        settings = {
            "service_account": {"env": "FYRR_GOOGLE_CALENDAR_KEY"},
            "profiles": [{"user_id": "alice", "access_token": {"env": "FYRR_CALENDAR_ALICE"}}],
        }
        env = {
            "FYRR_GOOGLE_CALENDAR_KEY": credentials["service_account"],
            "FYRR_CALENDAR_ALICE": alice,
        }
        yield settings, case["scope"], env, "usr:profile:live:alice", revoke, restore
