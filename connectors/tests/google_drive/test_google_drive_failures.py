"""Reads per user and per group: a shared drive is read as the first user,
in address order, who lists it. Only content can skip a refused user."""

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


@pytest.mark.parametrize("permissions", ["fixed", "sync"])
@pytest.mark.parametrize("path", ["/drives", "/changes", "/files", "/changes/startPageToken"])
def test_a_refused_user_never_completes_a_partial_listing(
    drive: FakeDrive, index: Index, permissions: str, path: str
) -> None:
    drive.drive("shared", "Private drive name", [ALICE])
    drive.put("mine", b"Original.", owner=ALICE)
    drive.put("shared-file", b"Shared.", drive="shared")
    index.sync(permissions)
    prior = dict(index.revisions)
    drive.put("mine", b"Edited.")
    drive.put("shared-file", b"Edited.")
    drive.put("later", b"Keep reading.", owner=BOB)
    if path in ("/files", "/changes/startPageToken"):
        index.cursor = None
    real = drive.handle

    def handle(subject, resource, params):
        if subject == ALICE and resource.endswith(path) and "driveId" not in params:
            return 403, {"error": {"errors": [{"reason": "forbidden"}]}}, None
        return real(subject, resource, params)

    drive.handle = handle
    changes = index.sync(permissions)
    assert "later" in changes
    markers = [row for row in changes.values() if row["sections"] == [{"text": "\0"}]]
    assert len(markers) == 1 and ALICE not in str(markers)
    missed = "shared-file" if path == "/drives" else "mine"
    assert index.revisions[missed] == prior[missed]
    for kind in ("reconcile", "permissions"):
        with pytest.raises(ApiError, match="drive_api_403_forbidden"):
            for part in index.run(kind, "sync"):
                assert not getattr(part, "complete", False)
    drive.handle = real
    assert missed in index.sync(permissions)
    drive.fail(lambda path, _: path.endswith("/changes"), 403, "forbidden", times=99)
    with pytest.raises(ValueError, match="google_drive_no_readable_items"):
        index.sync(permissions)


def test_one_groups_failed_member_list_fails_the_snapshot(drive: FakeDrive, index: Index) -> None:
    for number in range(5):
        drive.group(f"g{number}@example.com", (ALICE, "USER"))
    drive.fail(lambda path, params: path.endswith("/groups/g3@example.com/members"), 404)
    with pytest.raises(ApiError):
        list(index.run("members", "sync"))


@pytest.mark.parametrize(
    ("path", "page"),
    [
        ("/users", {}),
        ("/users", {"users": []}),
        ("/users", {"users": {}}),
        ("/groups", {"groups": None}),
        ("/members", {"members": {}}),
    ],
)
def test_directory_list_validation(drive, index, path, page):
    drive.group("team@example.com")
    real = drive._answer

    def answer(subject, resource, params):
        if resource.endswith(path):
            return 200, page
        return real(subject, resource, params)

    drive._answer = answer
    with pytest.raises(ValueError, match="google_drive_listing_invalid"):
        list(index.run("reconcile" if path == "/users" else "members", "sync"))


@pytest.mark.parametrize("kind", ["content", "reconcile", "permissions"])
@pytest.mark.parametrize(
    "fault",
    [
        "incomplete",
        "tokens",
        "second_page",
        pytest.param({"fileId": "a", "file": {"id": "b"}}, id="identity"),
        pytest.param({"fileId": "a", "removed": "false", "file": {"id": "a"}}, id="removed"),
        pytest.param({"fileId": "a", "removed": True, "file": {"id": "a"}}, id="removed_with_file"),
        pytest.param({"changeType": None}, id="null_type"),
        pytest.param({"changeType": []}, id="list_type"),
        pytest.param({"changeType": "other"}, id="unknown_type"),
        pytest.param({"changeType": "drive", "fileId": "a"}, id="drive_with_file_id"),
        pytest.param({"changeType": "drive", "file": {"id": "a"}}, id="drive_with_file"),
    ],
)
def test_partial_or_contradictory_pages_are_not_user_refusals(drive, index, kind, fault):
    drive.page_size = 1
    drive.put("a", b"First.", owner=ALICE)
    drive.put("b", b"Last.", owner=ALICE)
    real = drive.handle

    def handle(subject, path, params):
        if fault == "second_page" and path.endswith("/files") and "pageToken" in params:
            return 403, {}, None
        status, body, after = real(subject, path, params)
        if path.endswith("/files") and fault == "incomplete":
            body["incompleteSearch"] = True
        if path.endswith("/changes"):
            if fault == "tokens":
                body["nextPageToken"] = "next"
            if isinstance(fault, dict):
                body["changes"] = [fault]
        return status, body, after

    drive.handle = handle
    error = ApiError if fault == "second_page" else ValueError
    with pytest.raises(
        error, match="drive_api_403" if error is ApiError else "google_drive_listing_invalid"
    ):
        for part in index.run(kind, "sync"):
            assert not getattr(part, "complete", False)


@pytest.mark.parametrize(
    ("source", "field"),
    [
        ("get", "mimeType"),
        ("get", "ownedByMe"),
        ("get", "trashed"),
        ("get", "driveId"),
        ("files", "mimeType"),
        ("changes", "mimeType"),
    ],
)
def test_incomplete_retry_metadata_keeps_the_file_for_the_next_sync(drive, index, source, field):
    drive.drive("shared", "Team", [ALICE])
    place = {"drive": "shared"} if field == "driveId" else {"owner": ALICE}
    drive.put("bad", b"Original.", **place)
    index.sync()
    prior = index.revisions["bad"]
    drive.put("bad", b"Recover.")
    drive.fail(lambda path, _: path.endswith("/files/bad/export"), 403)
    index.sync()
    if source == "files":
        drive.fail(lambda path, _: path.endswith("/changes"), 410)
    elif source == "changes":
        drive.touch("bad", name="Renamed")
    real = drive.handle

    def handle(subject, path, params):
        status, body, after = real(subject, path, params)
        if source == "get" and path.endswith("/files/bad"):
            if field == "driveId":
                del body["ownedByMe"]  # Neither shared drive nor ownership evidence.
            del body[field]
        elif source == "files" and path.endswith("/files"):
            for file in body["files"]:
                del file[field]
        elif source == "changes" and path.endswith("/changes"):
            for change in body["changes"]:
                del change["file"][field]
        return status, body, after

    drive.handle = handle
    with pytest.raises(ValueError, match="google_drive_listing_invalid"):
        index.sync()
    assert index.revisions["bad"] == prior
    drive.handle = real
    assert "bad" in index.listing()
    assert index.sync()["bad"]["sections"][0]["text"].endswith("Recover.")


@pytest.mark.parametrize("moved", [False, True], ids=["unorganized", "moved-to-my-drive"])
def test_a_retry_can_leave_the_folder_or_shared_drive(drive, index, moved):
    drive.drive("shared", "Team", [ALICE])
    place = {"drive": "shared"} if moved else {"owner": ALICE}
    scope = dict(owners=[ALICE], my_drive=not moved, folders=["box"])
    for root in ("bad", "good"):
        drive.put(root, b"Document.", parent="box", **place)
    drive.fail(lambda path, _: path.endswith("/files/bad/export"), 403)
    index.sync(**scope)
    if moved:
        drive.move("bad", drive=None, owner=ALICE, parent="home")
        drive.fail(lambda path, _: path.endswith("/changes"), 410)
    else:
        real = drive.handle

        def handle(subject, path, params):
            status, body, after = real(subject, path, params)
            if path.endswith("/files/bad"):
                del body["parents"]
            return status, body, after

        drive.handle = handle
    drive.put("later", b"Later.", parent="box", **place)
    assert set(index.sync(**scope)) == {"later"}
    assert "/drive/v3/files/bad" in drive.paths()
    drive.requests.clear()
    assert not index.sync(**scope)
    assert "/drive/v3/files/bad" not in drive.paths()
