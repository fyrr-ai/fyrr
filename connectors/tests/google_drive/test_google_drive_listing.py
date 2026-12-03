"""The full-ID listing while Drive changes under it: a file that is in scope
the whole time must be listed, whichever feed it is in when that feed is read."""

import pytest
from conftest import ALICE, BOB, Index
from fake_drive import FOLDER, FakeDrive

from fyrr_connectors.google_drive.client import ApiError


def _user_feed_listed(path: str, params: dict[str, str]) -> bool:
    """The listing of the first user feed (Alice's) was answered."""
    return path.endswith("/files") and params.get("corpora") == "user"


def _world(drive: FakeDrive) -> None:
    drive.drive("drive-eng", "Engineering", [ALICE])
    drive.put("mine", b"Alice writes.", owner=ALICE)
    drive.put("bobs", b"Bob writes.", owner=BOB)
    drive.put("moving", b"On the move.", drive="drive-eng")
    drive.put("handed", b"Handed over.", owner=BOB)
    drive.put("stays", b"Team notes.", drive="drive-eng")


@pytest.mark.parametrize(
    ("file_id", "arrival"),
    [
        # Out of the shared drive, which is listed last, into Alice's Drive.
        ("moving", {"owner": ALICE, "drive": None, "parent": f"root-{ALICE}"}),
        # From Bob, whose feed is listed after Alice's, to Alice.
        ("handed", {"owner": ALICE}),
    ],
)
def test_a_file_that_changes_feed_during_the_listing_stays_listed(
    drive: FakeDrive, index: Index, file_id: str, arrival: dict
) -> None:
    _world(drive)
    drive.after(_user_feed_listed, lambda: drive.move(file_id, **arrival))
    assert index.listing() == ["bobs", "handed", "mine", "moving", "stays"]


def test_an_invalid_token_during_listing_catch_up_never_completes(
    drive: FakeDrive, index: Index
) -> None:
    _world(drive)
    drive.fail(lambda path, _: path.endswith("/changes"), 400, "invalid", "pageToken")
    parts = []
    try:
        parts.extend(index.run("reconcile"))
    except ApiError as error:
        assert error.status == 400
    assert not any(part.last and part.complete for part in parts)
    assert "/drive/v3/changes" in drive.paths()


OTHER = "external@elsewhere.example"
SHARED = {"owners": [ALICE], "shared_with_me": True}
BOTH = {"owners": [ALICE, BOB], "shared_with_me": True}


@pytest.mark.parametrize(
    "change",
    [
        lambda drive: drive.unshare("doc-249", f"p-{ALICE}"),
        lambda drive: drive.touch("doc-249", trashed=True),
    ],
    ids=["access-removed", "trashed"],
)
def test_a_file_lost_after_the_first_list_page_is_not_listed(
    drive: FakeDrive, index: Index, change
):
    """250 files of another owner are shared with Alice. Right after the
    first list page she loses the last one, which a later page would list."""
    drive.page_size = 1000
    for number in range(250):
        drive.put(f"doc-{number:03}", b"Shared.", owner=OTHER, shared_with=(ALICE,))
    drive.after(lambda path, _params: path.endswith("/files"), lambda: change(drive))
    listed = index.listing(**SHARED)
    assert len(listed) == 249 and "doc-249" not in listed


@pytest.mark.parametrize("position", [0, 249])
def test_a_file_seen_through_a_revoked_folder_leaves_by_the_next_listing(
    drive: FakeDrive, index: Index, position: int
) -> None:
    """Alice sees `child` only through a shared folder, which is unshared
    right after the first list page. Drive reports only the folder's change:
    a file listed before it stays one listing longer, one listed after it is
    left out at once."""
    drive.page_size = 1000
    drive.put("folder", owner=OTHER, mime=FOLDER, shared_with=(ALICE,))
    for number in range(250):
        if number == position:
            drive.put("child", b"Inherited.", owner=OTHER, parent="folder")
        else:
            drive.put(f"d-{number:03}", owner=ALICE)
    assert "child" in index.sync(**SHARED)
    drive.after(
        lambda path, _params: path.endswith("/files"),
        lambda: drive.unshare("folder", f"p-{ALICE}"),
    )
    first = index.listing(**SHARED)
    assert ("child" in first) == (position == 0)
    assert "child" not in index.listing(**SHARED)


@pytest.mark.parametrize("handoff", ["owner", "share", "shared-drive"])
def test_a_file_handed_to_alice_after_her_changes_were_read_stays_listed(
    drive: FakeDrive, index: Index, handoff: str
) -> None:
    if handoff == "owner":
        drive.put("doc", b"Body.", owner=BOB)

        def move() -> None:
            drive.move("doc", owner=ALICE)
    elif handoff == "share":
        drive.put("doc", b"Body.", owner=OTHER, shared_with=(BOB,))

        def move() -> None:
            drive.share("doc", type="user", emailAddress=ALICE)
            drive.unshare("doc", f"p-{BOB}")
    else:
        drive.drive("drive", "Team", [ALICE])
        drive.put("doc", b"Body.", drive="drive")

        def move() -> None:
            drive.move("doc", owner=ALICE, drive=None, parent=f"root-{ALICE}")

    assert "doc" in index.sync(**BOTH)
    drive.after(
        lambda path, params: (
            path.endswith("/changes")
            and drive.requests[-1][0] == ALICE
            and not params.get("driveId")
        ),
        move,
    )
    assert index.listing(**BOTH) == ["doc"]
    assert index.listing(**BOTH) == ["doc"]
