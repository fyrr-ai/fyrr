"""Two private Confluence Data Center spaces, one shared with a reader."""

import re
import secrets
from contextlib import contextmanager
from pathlib import Path

import requests

from ._atlassian import poll, server

CONFLUENCE = (
    "atlassian/confluence:9.2.31@sha256:"
    "0aa87d40fcf59ee2ba9fc65420bc32f383237c43db772d8e6b8da6e5430a59db"
)
# The container environment answers the license and database steps.
WIZARD = (
    ("setupcluster", {"newCluster": "skipCluster"}),
    ("setupdata", {"contentChoice": "blank", "dbchoiceSelect": "Empty Site"}),
    (
        "setupusermanagementchoice",
        {
            "userManagementChoice": "internal",
            "internal": "Manage users and groups within Confluence",
        },
    ),
    (
        "setupadministrator",
        {
            "username": "admin",
            "fullName": "Admin",
            "email": "admin@example.org",
            "setup-next-button": "Next",
        },
    ),
)


@contextmanager
def fixture(work: Path, marker: str):
    database = {"ATL_DB_TYPE": "postgresql"}
    with (
        server(work, "Confluence", CONFLUENCE, 8090, **database) as (url, password, _),
        requests.Session() as session,
    ):
        session.trust_env = False

        def wizard():
            page = session.get(url, timeout=60)
            return page.ok and page.url.endswith("/setup/setupcluster-start.action") and page

        page = poll(wizard)
        steps = [f"{action}-start" for action, _ in WIZARD[1:]] + ["finishsetup"]
        for (action, form), following in zip(WIZARD, steps, strict=True):
            [token] = set(re.findall(r'name="atl_token" value="([^"]+)"', page.text))
            form = {**form, "atl_token": token}
            if action == "setupadministrator":
                form |= {"password": password, "confirm": password}
            page = session.post(f"{url}/setup/{action}.action", data=form, timeout=600)
            page.raise_for_status()
            if not page.url.endswith(f"/setup/{following}.action"):
                raise RuntimeError(f"Confluence setup stopped at {action}")
        session.cookies.clear()

        # A session cookie would outrank the token under test.
        def api(method, path, body=None, auth=None, token=None, status=None):
            response = session.request(
                method,
                url + path,
                json=body,
                auth=None if token else auth or ("admin", password),
                headers={"Authorization": f"Bearer {token}"} if token else None,
                timeout=60,
                allow_redirects=False,
            )
            session.cookies.clear()
            if status is None:
                response.raise_for_status()
            elif response.status_code != status:
                raise AssertionError(f"Unexpected Confluence status {response.status_code}")
            return response.json() if response.content else None

        def account(name):
            secret = secrets.token_hex(24)
            user = {"userName": name, "fullName": name, "email": f"{name}@example.org"}
            api("POST", "/rest/api/admin/user", {**user, "password": secret})
            body = {"name": "fixture", "expirationDuration": 1}
            # The token plugin starts after the setup wizard ends.
            token = poll(lambda: api("POST", "/rest/pat/latest/tokens", body, auth=(name, secret)))[
                "rawToken"
            ]
            return token, api("GET", "/rest/api/user/current", token=token)["userKey"]

        poll(lambda: api("GET", "/status")["state"] == "RUNNING")
        index_token, index = account("index")
        alice_token, alice = account("alice")

        def private_page(key, name):
            api("POST", "/rest/api/space/_private", {"key": key, "name": name})
            page = api(
                "POST",
                "/rest/api/content",
                {
                    "type": "page",
                    "title": "Sample page",
                    "space": {"key": key},
                    "body": {"storage": {"value": f"<p>{marker}</p>", "representation": "storage"}},
                },
            )["id"]
            return f"/rest/api/content/{page}?expand=version,body.view"

        def permission(key, user, change):
            grant = [{"targetType": "space", "operationKey": "read"}]
            api("PUT", f"/rest/api/space/{key}/permissions/user/{user}/{change}", grant)

        path = private_page("HB", "Handbook")
        other = private_page("OPS", "Operations")
        permission("OPS", index, "grant")
        api("GET", other, token=index_token)
        api("GET", other, token=alice_token, status=404)

        def revision(token):
            content = api("GET", path, token=token)
            return content["version"]["number"], content["body"]["view"]["value"]

        permission("HB", index, "grant")
        original = revision(index_token)
        if marker not in original[1]:
            raise AssertionError("Indexed page lacks the marker")

        def check_access(allowed):
            if revision(index_token) != original:
                raise AssertionError("Indexed page changed")
            if not allowed:
                # An invalid token would answer 401.
                api("GET", path, token=alice_token, status=404)
            elif revision(alice_token) != original:
                raise AssertionError("Reader sees another page revision")

        def revoke():
            permission("HB", alice, "revoke")
            check_access(False)

        def restore():
            permission("HB", alice, "grant")
            check_access(True)

        check_access(False)
        restore()
        settings = {
            "api_endpoint": url,
            "api_token": {"env": "FYRR_CONFLUENCE_DC_TOKEN"},
            "profiles": [{"user_id": "alice", "api_token": {"env": "FYRR_CONFLUENCE_DC_ALICE"}}],
        }
        env = {"FYRR_CONFLUENCE_DC_TOKEN": index_token, "FYRR_CONFLUENCE_DC_ALICE": alice_token}
        yield settings, {"space_keys": ["*"]}, env, "usr:profile:live:alice", revoke, restore
