"""One document in the owner's My Drive, shared with a reader.

The connector tests' own Drive serves it, with its Directory and delegated sign-in.

https://developers.google.com/workspace/drive/api/reference/rest/v3/permissions
https://developers.google.com/workspace/admin/directory/reference/rest/v1/users/list
"""

from contextlib import contextmanager

from google_drive.fake_drive import ADMIN, FakeDrive, FakeServer

OWNER, ALICE = "owner@example.com", "alice@example.com"
FILE = "1AbCdEfGhIjKlMnOpQrStUvWxYz0123456789abcdefg"


@contextmanager
def fixture(work, marker):
    world = FakeDrive()
    for user in (ADMIN, OWNER, ALICE):
        world.user(user)
    world.put(FILE, marker.encode(), owner=OWNER, name="Notes", shared_with=(ALICE,))
    with FakeServer(world) as server:
        yield (
            {
                "service_account": {"env": "FYRR_SIMULATED_INDEXER"},
                "admin_email": ADMIN,
                "api_endpoint": server.endpoint,
            },
            {"owners": [OWNER]},
            {"FYRR_SIMULATED_INDEXER": server.service_account},
            f"usr:{ALICE}",
            lambda: server.control("unshare", {"file_id": FILE, "permission_id": f"p-{ALICE}"}),
            lambda: server.control(
                "share", {"file_id": FILE, "type": "user", "emailAddress": ALICE}
            ),
        )
