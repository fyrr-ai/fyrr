"""One ClickUp task in a private List shared with a reader."""

import time
from contextlib import contextmanager

import requests

ORIGIN = "https://api.clickup.com"
FIELDS = ("id", "name", "description", "markdown_description", "date_updated", "archived")


@contextmanager
def account(case, credentials):
    list_id = case["scope"]["list_id"]
    task = case["expected"]["root_id"].removeprefix("clickup:task:")
    env = {
        "FYRR_CLICKUP_TOKEN": credentials["token"],
        "FYRR_CLICKUP_READER": credentials["reader_token"],
    }
    path = f"/api/v2/task/{task}?include_markdown_description=true"
    with requests.Session() as session:
        session.trust_env = False

        def api(variable, method, path, **data):
            return session.request(
                method,
                ORIGIN + path,
                headers={"Authorization": env[variable]},
                json=data or None,
                timeout=25,
                allow_redirects=False,
            )

        def read(variable, path):
            response = api(variable, "GET", path)
            response.raise_for_status()
            return response.json()

        def identity(variable):
            return read(variable, "/api/v2/user")["user"]["id"]

        def revision(data):
            return [data.get(field) for field in FIELDS] + [data["status"]["status"]]

        member = identity("FYRR_CLICKUP_READER")
        if member == identity("FYRR_CLICKUP_TOKEN"):
            raise ValueError("The reader must not own the List")
        (workspace,) = read("FYRR_CLICKUP_TOKEN", "/api/v2/team")["teams"]
        acls = f"/api/v3/workspaces/{workspace['id']}/list/{list_id}/acls"
        original = revision(read("FYRR_CLICKUP_TOKEN", path))

        def change(level):
            entry = {"kind": "user", "id": str(member), "permission_level": level}
            # Other members of the Space can open a List that is not private.
            api(
                "FYRR_CLICKUP_TOKEN", "PATCH", acls, private=True, entries=[entry]
            ).raise_for_status()
            for _ in range(15):
                one = api("FYRR_CLICKUP_READER", "GET", path)
                tasks = api("FYRR_CLICKUP_READER", "GET", f"/api/v2/list/{list_id}/task")
                listed = tasks.ok and any(item["id"] == task for item in tasks.json()["tasks"])
                if level:
                    done = one.ok and revision(one.json()) == original and listed
                else:
                    # ClickUp answers 401 for the task and lists nothing, although
                    # the token is valid.
                    done = one.status_code in {401, 403, 404} and not listed
                if done:
                    break
                time.sleep(2)
            else:
                raise AssertionError("Unexpected ClickUp task visibility")
            # An invalid reader token must not look like a revocation.
            if identity("FYRR_CLICKUP_READER") != member:
                raise AssertionError("Reader identity changed")
            if revision(read("FYRR_CLICKUP_TOKEN", path)) != original:
                raise AssertionError("Indexed task changed")

        def revoke():
            change(None)

        def restore():
            # Free Forever guests can only have full permissions.
            change(5)

        settings = {
            "token": {"env": "FYRR_CLICKUP_TOKEN"},
            "profiles": [{"user_id": "alice", "token": {"env": "FYRR_CLICKUP_READER"}}],
        }
        try:
            restore()
            yield settings, case["scope"], env, "usr:profile:live:alice", revoke, restore
        finally:
            restore()
