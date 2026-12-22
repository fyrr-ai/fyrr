"""One Coda document shared with a reader who has a separate account."""

import time
from contextlib import ExitStack, contextmanager

import requests

API = "https://coda.io/apis/v1"


@contextmanager
def account(case, credentials):
    doc = case["scope"]["doc_id"]
    page = case["expected"]["root_id"].removeprefix(f"coda:{doc}:")
    with ExitStack() as cleanup:
        session = cleanup.enter_context(requests.Session())
        session.trust_env = False

        def call(key, method, path, denied=(), **data):
            response = session.request(
                method,
                API + path,
                headers={"Authorization": f"Bearer {credentials[key]}"},
                json=data or None,
                timeout=25,
                allow_redirects=False,
            )
            if response.status_code in denied:
                return None
            response.raise_for_status()
            return response.json()

        def view(key, denied=()):
            path = f"/docs/{doc}/pages/{page}"
            found = call(key, "GET", path, denied)
            if found is None:
                return None
            # The fields and lines that make up the indexed revision.
            fields = ("name", "subtitle", "browserLink", "updatedAt", "isEffectivelyHidden")
            lines = call(key, "GET", path + "/content")["items"]
            return [found.get(field) for field in fields], lines

        email = call("reader_token", "GET", "/whoami")["loginId"].lower()
        if email == call("sharing_token", "GET", "/whoami")["loginId"].lower():
            raise ValueError("The reader needs a separate account")
        original = view("token")
        permissions = f"/docs/{doc}/acl/permissions"

        def grants():
            found = call("sharing_token", "GET", permissions)
            if "nextPageToken" in found:
                raise ValueError("Unexpected number of permissions")
            return [p["id"] for p in found["items"] if p["principal"].get("email") == email]

        def wait(expected):
            for _ in range(30):
                # An expired token also fails to read. Only a working one proves a denial.
                call("reader_token", "GET", "/whoami")
                seen = view("reader_token", denied=(403, 404))
                if view("token") != original:
                    raise AssertionError("Indexed page changed")
                if seen == expected:
                    return
                time.sleep(1)
            raise AssertionError("Unexpected Coda document visibility")

        def revoke():
            for permission in grants():
                call("sharing_token", "DELETE", f"{permissions}/{permission}")
            wait(None)

        def restore():
            if not grants():
                call(
                    "sharing_token",
                    "POST",
                    permissions,
                    access="readonly",
                    principal={"type": "email", "email": email},
                    suppressEmail=True,
                )
            wait(original)

        cleanup.callback(restore)
        restore()
        settings = {
            "api_token": {"env": "FYRR_CODA_TOKEN"},
            "profiles": [{"user_id": "alice", "api_token": {"env": "FYRR_CODA_ALICE"}}],
        }
        env = {
            "FYRR_CODA_TOKEN": credentials["token"],
            "FYRR_CODA_ALICE": credentials["reader_token"],
        }
        yield settings, case["scope"], env, "usr:profile:live:alice", revoke, restore
