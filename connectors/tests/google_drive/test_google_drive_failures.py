"""Reads per user and per group: a shared drive is read as the first user,
in address order, who lists it, and one failed read fails the pass."""

import pytest
from conftest import ALICE, BOB, Index
from fake_drive import FakeDrive

from fyrr_connectors.google_drive.client import ApiError


def test_a_shared_drive_is_read_as_the_first_user_who_lists_it(
    drive: FakeDrive, index: Index
) -> None:
    drive.drive("drive-eng", "Engineering", [ALICE, BOB])
    drive.put("doc", b"Team notes.", drive="drive-eng")
    index.sync()
    reads = {who for who, path, _ in drive.requests if path.endswith("/files/doc/export")}
    assert reads == {ALICE}


@pytest.mark.parametrize("kind", ["content", "listing"])
def test_one_users_failed_drive_list_fails_the_pass(
    drive: FakeDrive, index: Index, kind: str
) -> None:
    drive.put("mine", b"Alice writes.", owner=ALICE)
    real = drive.handle

    def handle(subject, path, params):
        if subject == BOB and path.endswith("/drive/v3/drives"):
            return 403, {"error": {"errors": [{"reason": "forbidden"}]}}, None
        return real(subject, path, params)

    drive.handle = handle
    parts = []
    with pytest.raises(ApiError, match="drive_api_403_forbidden"):
        if kind == "content":
            index.sync()
        else:
            for part in index.run("reconcile"):
                parts.append(part)
    assert index.cursor is None
    assert not any(part.complete for part in parts), "no part completes reconciliation"


def test_one_groups_failed_member_list_fails_the_snapshot(drive: FakeDrive, index: Index) -> None:
    for number in range(5):
        drive.group(f"g{number}@example.com", (ALICE, "USER"))
    drive.fail(lambda path, params: path.endswith("/groups/g3@example.com/members"), 404)
    with pytest.raises(ApiError):
        list(index.run("members", "sync"))
