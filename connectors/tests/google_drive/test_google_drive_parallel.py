"""Per-user and per-group reads run in parallel (#765): what they hand over
does not depend on which read finishes first, one failed read fails the
pass, and nothing is read more often than before."""

import threading

import pytest
from conftest import ALICE, BOB, Index
from fake_drive import ADMIN, FOLDER, FakeDrive

from fyrr_connectors.google_drive.client import ApiError

CAROL = "carol@example.com"


def _slow_for(drive: FakeDrive, subject: str, seconds: float = 0.05) -> None:
    """Answer `subject`'s requests late, so other users' reads finish first."""
    real = drive.answer_request

    def answer(who, request):
        if who == subject:
            threading.Event().wait(seconds)
        return real(who, request)

    drive.answer_request = answer


def test_a_shared_drive_is_read_as_the_first_user_who_lists_it_whatever_finishes_first(
    drive: FakeDrive, index: Index
) -> None:
    drive.drive("drive-eng", "Engineering", [ALICE, BOB])
    drive.put("doc", b"Team notes.", drive="drive-eng")
    _slow_for(drive, ALICE)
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
    with pytest.raises(ApiError, match="drive_api_403_forbidden"):
        if kind == "content":
            index.sync()
        else:
            list(index.run("reconcile"))
    assert index.cursor is None


def test_one_groups_failed_member_list_fails_the_snapshot(drive: FakeDrive, index: Index) -> None:
    for number in range(5):
        drive.group(f"g{number}@example.com", (ALICE, "USER"))
    drive.fail(lambda path, params: path.endswith("/groups/g3@example.com/members"), 404)
    with pytest.raises(ApiError):
        list(index.run("members", "sync"))


def test_named_drives_stop_discovery_once_each_is_found(drive: FakeDrive, index: Index) -> None:
    users = [f"user{number:02}@example.com" for number in range(20)]
    for user in users:
        drive.user(user)
    drive.drive("drive-eng", "Engineering", users[:1])
    drive.put("doc", b"Team notes.", drive="drive-eng")
    index.sync(owners=users, shared_drives=["drive-eng"], my_drive=False)
    listed = [who for who, path, _ in drive.requests if path.endswith("/drive/v3/drives")]
    assert len(listed) == 8, "one wave of users lists the drive"


def test_a_drives_members_are_read_again_at_most_once(drive: FakeDrive, index: Index) -> None:
    """Under limited-access folders the files do not show the drive's reader
    member as inherited: the drive's members are read once more, not per file."""
    drive.drive("drive-eng", "Engineering", [ALICE])
    drive.user(CAROL)
    drive.join("drive-eng", type="user", emailAddress=CAROL)
    for number in range(3):
        drive.put(f"vault{number}", drive="drive-eng", mime=FOLDER)
        drive.files[f"vault{number}"]["limited"] = True
        drive.put(f"doc{number}", b"Secret.", drive="drive-eng", parent=f"vault{number}")
    documents, _ = index.permissions(owners=[])
    assert all(not document.containers for document in documents.values())
    reads = [p for who, p, _ in drive.requests if p.endswith("/files/drive-eng/permissions")]
    assert len(reads) == 2, "the read before the files, and one more"


def test_a_folder_is_read_once_with_its_parent_and_its_flag(drive: FakeDrive, index: Index) -> None:
    drive.drive("drive-eng", "Engineering", [ALICE])
    drive.put("top", drive="drive-eng", mime=FOLDER)
    drive.put("sub", drive="drive-eng", mime=FOLDER, parent="top")
    for number in range(6):
        drive.put(f"doc{number}", b"Text.", drive="drive-eng", parent="sub")
    index.permissions(owners=[], folders=["top"])
    reads = [
        params["fields"]
        for _, path, params in drive.requests
        if path.endswith("/files/sub") or path.endswith("/files/top")
    ]
    assert len(reads) <= 2 and all("inheritedPermissionsDisabled" in f for f in reads)
    assert all(who != ADMIN for who, path, _ in drive.requests if path.endswith("/files/sub"))
