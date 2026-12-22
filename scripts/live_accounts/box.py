"""One Box folder shared with an app user of the same Client Credentials Grant app."""

import time
from contextlib import contextmanager

import requests

API = "https://api.box.com"
FILE_FIELDS = "id,name,etag,sha1,size,modified_at,file_version,parent"


@contextmanager
def account(case, credentials):
    folder = case["scope"]["folder_id"]
    file = case["expected"]["root_id"].removeprefix(f"box:{folder}:")
    reader = case["reader"]["user_id"]
    if not all(value.isdecimal() for value in (folder, file, reader)):
        raise ValueError("Invalid Box ID")

    with requests.Session() as session:
        session.trust_env = False

        def token(kind, subject):
            # Each token lasts an hour, so exchange the client secret on every run.
            response = session.post(
                API + "/oauth2/token",
                data={
                    "grant_type": "client_credentials",
                    "client_id": credentials["client_id"],
                    "client_secret": credentials["client_secret"],
                    "box_subject_type": kind,
                    "box_subject_id": subject,
                },
                timeout=30,
                allow_redirects=False,
            )
            response.raise_for_status()
            return response.json()["access_token"]

        env = {
            "FYRR_BOX_TOKEN": token("enterprise", case["enterprise_id"]),
            "FYRR_BOX_ALICE": token("user", reader),
        }

        def request(variable, method, path, **options):
            return session.request(
                method,
                API + "/2.0" + path,
                headers={"Authorization": f"Bearer {env[variable]}"},
                timeout=30,
                allow_redirects=False,
                **options,
            )

        def api(method, path, **options):
            response = request("FYRR_BOX_TOKEN", method, path, **options)
            response.raise_for_status()
            return response.json() if response.content else None

        def revision():
            return api("GET", f"/files/{file}", params={"fields": FILE_FIELDS})

        original = revision()
        if original["parent"]["id"] != folder:
            raise ValueError("Test file is outside the test folder")

        def grants():
            page = api("GET", f"/folders/{folder}/collaborations", params={"limit": 1000})
            return [
                entry["id"]
                for entry in page["entries"]
                if (entry["accessible_by"] or {}).get("id") == reader
            ]

        def wait_for_access(allowed):
            deadline = time.monotonic() + 30
            while True:
                # Read as the app user. Box hides inaccessible files behind a 404.
                response = request(
                    "FYRR_BOX_ALICE", "GET", f"/files/{file}", params={"fields": FILE_FIELDS}
                )
                if response.status_code not in (200, 404):
                    response.raise_for_status()
                    raise AssertionError("Unexpected Box response")
                if (response.status_code == 200) == allowed:
                    break
                if time.monotonic() > deadline:
                    raise AssertionError("Unexpected Box file visibility")
                time.sleep(1)
            if revision() != original or (allowed and response.json() != original):
                raise AssertionError("Indexed file changed")

        def revoke():
            for grant in grants():
                api("DELETE", f"/collaborations/{grant}")
            wait_for_access(False)

        def restore():
            if not grants():
                api(
                    "POST",
                    "/collaborations",
                    params={"notify": "false"},
                    json={
                        "item": {"type": "folder", "id": folder},
                        "accessible_by": {"type": "user", "id": reader},
                        "role": "viewer",
                    },
                )
            wait_for_access(True)

        settings = {
            "access_token": {"env": "FYRR_BOX_TOKEN"},
            "profiles": [{"user_id": "alice", "access_token": {"env": "FYRR_BOX_ALICE"}}],
        }
        try:
            restore()
            yield settings, case["scope"], env, "usr:profile:live:alice", revoke, restore
        finally:
            restore()
