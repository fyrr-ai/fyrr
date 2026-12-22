"""One Asana task in a private project shared with the reader's team."""

import time
from contextlib import contextmanager

import requests

ORIGIN = "https://app.asana.com"
FIELDS = "name,notes,completed,modified_at,permalink_url,projects"


@contextmanager
def account(case, credentials):
    project = case["scope"]["project_gid"]
    team = case["reader"]["team_gid"]
    task = case["expected"]["root_id"].removeprefix("asana:task:")
    env = {
        "FYRR_ASANA_TOKEN": credentials["token"],
        "FYRR_ASANA_READER": credentials["reader_token"],
    }
    paths = (
        f"/tasks/{task}?opt_fields={FIELDS}",
        f"/projects/{project}/tasks?limit=100&opt_fields={FIELDS}",
    )
    with requests.Session() as session:
        session.trust_env = False

        def api(variable, method, path, **data):
            return session.request(
                method,
                ORIGIN + "/api/1.0" + path,
                headers={"Authorization": f"Bearer {env[variable]}"},
                json={"data": data} if data else None,
                timeout=25,
                allow_redirects=False,
            )

        def read(variable, path):
            response = api(variable, "GET", path)
            response.raise_for_status()
            return response.json()["data"]

        def identity(variable):
            return read(variable, "/users/me?opt_fields=gid")["gid"]

        member = identity("FYRR_ASANA_READER")
        if member == identity("FYRR_ASANA_TOKEN"):
            raise ValueError("The reader must be a separate account")
        original = [read("FYRR_ASANA_TOKEN", path) for path in paths]

        def change(allowed):
            # The free plan shares a project with a team, not with a single person.
            # Only the team leaves, because a project without members is lost for good.
            shares = read("FYRR_ASANA_TOKEN", f"/memberships?parent={project}&member={team}")
            if allowed and not shares:
                api(
                    "FYRR_ASANA_TOKEN", "POST", "/memberships", parent=project, member=team
                ).raise_for_status()
            for share in () if allowed else shares:
                api("FYRR_ASANA_TOKEN", "DELETE", f"/memberships/{share['gid']}").raise_for_status()
            for _ in range(15):
                seen = [api("FYRR_ASANA_READER", "GET", path) for path in paths]
                if allowed:
                    done = all(r.status_code == 200 for r in seen) and original == [
                        r.json()["data"] for r in seen
                    ]
                else:
                    done = all(r.status_code in (403, 404) for r in seen)
                if done:
                    break
                time.sleep(2)
            else:
                raise AssertionError("Unexpected Asana task visibility")
            # An expired reader token must not look like a revocation.
            if identity("FYRR_ASANA_READER") != member:
                raise AssertionError("Reader identity changed")
            if [read("FYRR_ASANA_TOKEN", path) for path in paths] != original:
                raise AssertionError("Indexed task changed")

        def revoke():
            change(False)

        def restore():
            change(True)

        settings = {
            "token": {"env": "FYRR_ASANA_TOKEN"},
            "profiles": [{"user_id": "alice", "token": {"env": "FYRR_ASANA_READER"}}],
        }
        try:
            restore()
            yield settings, case["scope"], env, "usr:profile:live:alice", revoke, restore
        finally:
            restore()
