"""The full-ID listing while Drive changes under it: a file that is in scope
the whole time must be listed, whichever feed it is in when that feed is read."""

import pytest
from conftest import ALICE, BOB, Index
from fake_drive import FakeDrive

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


def test_the_listing_asks_for_drives_largest_page(drive: FakeDrive, index: Index) -> None:
    _world(drive)
    index.listing()
    sizes = {params["pageSize"] for path, params in _listings(drive)}
    assert sizes == {"1000"}


def _listings(drive: FakeDrive):
    return [
        (path, params)
        for _, path, params in drive.requests
        if (path.endswith("/files") and "'me' in owners" in params.get("q", ""))
        or (path.endswith("/files") and params.get("corpora") == "drive")
    ]


@pytest.mark.parametrize(("files", "complete"), [(5, True), (6, False)])
def test_a_listing_takes_files_up_to_its_bound(
    drive: FakeDrive, index: Index, monkeypatch: pytest.MonkeyPatch, files: int, complete: bool
) -> None:
    """At most `bounds.MAX_ENTRIES` file IDs per source listing (200,000);
    one more fails the listing, which then deletes nothing."""
    from fyrr_connectors.google_drive import bounds

    monkeypatch.setattr(bounds, "MAX_ENTRIES", 5)
    for number in range(files):
        drive.put(f"doc-{number}", b"Text.", owner=ALICE)
    if complete:
        assert len(index.listing()) == files
    else:
        with pytest.raises(ValueError, match="google_drive_aggregate_limit"):
            list(index.run("reconcile"))


CAROL = "carol@elsewhere.example"
SHARED = {"shared_with_me": True}


@pytest.mark.parametrize(
    "change",
    [
        lambda drive: drive.unshare("doc-250", f"p-{ALICE}"),
        lambda drive: drive.touch("doc-250", trashed=True),
    ],
    ids=["access-removed", "trashed"],
)
def test_a_file_alice_loses_while_the_listing_runs_is_not_listed(
    drive: FakeDrive, index: Index, change
) -> None:
    """250 files of another owner are shared with Alice. Right after the
    first list page is read she loses the last one: a removed change seen
    during the listing drops the file from that listing."""
    drive.page_size = 1000
    for number in range(1, 251):
        drive.put(f"doc-{number:03}", b"Shared.", owner=CAROL, shared_with=(ALICE,))
    drive.after(lambda path, _params: path.endswith("/files"), lambda: change(drive))
    listed = index.listing(owners=[ALICE], **SHARED)
    assert len(listed) == 249 and "doc-250" not in listed


def test_a_file_one_user_loses_stays_listed_for_another(drive: FakeDrive, index: Index) -> None:
    """Alice loses a file Bob still has, after her feed was listed. Only her
    feed reports the change here: Bob's listing keeps the file listed."""
    drive.put("shared", b"Shared.", owner=CAROL, shared_with=(ALICE, BOB))

    def lose() -> None:
        file = drive.files["shared"]
        file["grants"] = [grant for grant in file["grants"] if grant["id"] != f"p-{ALICE}"]
        file["version"] += 1
        drive.logs[ALICE].append("shared")

    drive.after(_user_feed_listed, lose)
    assert index.listing(owners=[ALICE, BOB], **SHARED) == ["shared"]
