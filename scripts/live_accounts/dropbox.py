"""One file in a Dropbox folder shared with a second account.

https://docs.dropboxapi.com/dropbox-api/api-reference/user-endpoints/sharing/add-folder-member
https://docs.dropboxapi.com/dropbox-api/api-reference/user-endpoints/sharing/remove-folder-member
"""

import time
from contextlib import ExitStack, contextmanager

import requests

API = "https://api.dropboxapi.com"


@contextmanager
def account(case, credentials):
    path = case["scope"]["folder_path"]
    file = case["expected"]["root_id"].removeprefix("dropbox:")
    with ExitStack() as cleanup:
        session = cleanup.enter_context(requests.Session())
        session.trust_env = False

        def login(key, scope):
            # Each token lasts four hours, so sign in on every run.
            response = session.post(
                API + "/oauth2/token",
                data={
                    "grant_type": "refresh_token",
                    "refresh_token": credentials[key],
                    "client_id": credentials["app_key"],
                    "client_secret": credentials["app_secret"],
                    "scope": scope,
                },
                timeout=30,
                allow_redirects=False,
            )
            response.raise_for_status()
            return response.json()["access_token"]

        owner = login("sharing_refresh_token", "files.metadata.read sharing.write")
        reader = login("reader_refresh_token", "account_info.read sharing.write")
        alice = login("reader_refresh_token", "files.metadata.read files.content.read")

        def request(token, method, data):
            return session.post(
                f"{API}/2/{method}",
                headers={"Authorization": f"Bearer {token}"},
                json=data,
                timeout=30,
                allow_redirects=False,
            )

        def api(token, method, **data):
            response = request(token, method, data or None)
            response.raise_for_status()
            return response.json()

        def record(token):
            # The connector lists the same path as the reader.
            response = request(token, "files/list_folder", {"path": path, "recursive": False})
            if response.status_code == 409:
                if response.json()["error"].get("path", {}).get(".tag") != "not_found":
                    raise AssertionError("Unexpected Dropbox answer")
                return None
            response.raise_for_status()
            found = [entry for entry in response.json()["entries"] if entry.get("id") == file]
            return [found[0][key] for key in ("id", "rev", "name", "size")] if found else None

        folder = api(owner, "files/get_metadata", path=path)["sharing_info"]["shared_folder_id"]
        person = api(reader, "users/get_current_account")["account_id"]
        member = {".tag": "dropbox_id", "dropbox_id": person}
        original = record(owner)
        if original is None:
            raise AssertionError("Test file missing")

        def check_access(allowed):
            deadline = time.monotonic() + 60
            while record(alice) != (original if allowed else None):
                if time.monotonic() > deadline:
                    raise AssertionError("Unexpected Dropbox visibility")
                time.sleep(1)
            if record(owner) != original:
                raise AssertionError("Indexed file changed")

        def revoke():
            api(
                owner,
                "sharing/remove_folder_member",
                shared_folder_id=folder,
                member=member,
                leave_a_copy=False,
            )
            check_access(False)

        def restore():
            if record(alice) is None:
                api(
                    owner,
                    "sharing/add_folder_member",
                    shared_folder_id=folder,
                    members=[{"member": member, "access_level": {".tag": "viewer"}}],
                    quiet=True,
                )
                # A new member finds the folder only after adding it to their own Dropbox.
                api(reader, "sharing/mount_folder", shared_folder_id=folder)
            check_access(True)

        cleanup.callback(restore)
        restore()
        settings = {
            "app": {
                "client_id": credentials["app_key"],
                "client_secret": {"env": "FYRR_DROPBOX_SECRET"},
                "refresh_token": {"env": "FYRR_DROPBOX_REFRESH"},
            },
            "profiles": [{"user_id": "alice", "access_token": {"env": "FYRR_DROPBOX_ALICE"}}],
        }
        env = {
            "FYRR_DROPBOX_SECRET": credentials["app_secret"],
            "FYRR_DROPBOX_REFRESH": credentials["refresh_token"],
            "FYRR_DROPBOX_ALICE": alice,
        }
        yield settings, case["scope"], env, "usr:profile:live:alice", revoke, restore
