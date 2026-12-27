"""The connector end to end on the fake Drive, fixed permissions (block A)."""

from pathlib import Path

import pytest
from conftest import ALICE, BOB, LIMITS, SETTINGS, Index, pptx, xlsx
from documents import pdf, word
from fake_drive import FOLDER, SHEET, SLIDES, FakeDrive

from fyrr_connectors import testkit
from fyrr_connectors._http import RetryPolicy
from fyrr_connectors.arrow import rows_to_json
from fyrr_connectors.google_drive.client import ApiError

GOLDEN = Path(__file__).parent / "golden"
PLAN = b"Draft.\n\n# Plan\n\nShip the connector.\n\n## Risks\n\nFew.\n"


def _world(drive: FakeDrive) -> None:
    drive.drive("drive-eng", "Engineering", [ALICE])
    drive.put("doc-plan", PLAN, owner=ALICE, name="Plan 2026")
    budget = xlsx(
        {"Costs": [["item", "eur"], ["rent", 1200], ["tea", 7.5]], "Team": [["name"], ["Ada"]]}
    )
    drive.put("sheet-budget", budget, owner=ALICE, mime=SHEET, name="Budget")
    deck = pptx([["Roadmap", "2026"], ["Q1", "Drive connector"]])
    drive.put("deck-roadmap", deck, drive="drive-eng", mime=SLIDES, name="Roadmap")


def _exports(drive: FakeDrive, file_id: str) -> int:
    return drive.paths().count(f"/drive/v3/files/{file_id}/export")


def test_docs_sheets_and_slides_match_the_golden_output(drive: FakeDrive) -> None:
    _world(drive)
    result = testkit.run_sync(
        "google-drive",
        "content",
        settings=SETTINGS,
        scope={"owners": [ALICE]},
        permissions="fixed",
        readers=("grp:staff",),
    )
    testkit.assert_golden(result, GOLDEN / "content.json")
    listing = testkit.run_sync(
        "google-drive",
        "reconcile",
        settings=SETTINGS,
        scope={"owners": [ALICE]},
        permissions="fixed",
    )
    assert listing.documents[-1]["body"]["complete"]
    assert sorted(root for part in listing.documents for root in part["body"]["root_ids"]) == [
        "deck-roadmap",
        "doc-plan",
        "sheet-budget",
    ]


def test_a_bare_removed_entry_deletes_nothing_and_the_listing_repairs_it(
    drive: FakeDrive, index: Index
) -> None:
    _world(drive)
    index.sync()
    drive.remove("doc-plan")
    assert index.sync() == {}
    assert index.listing() == ["deck-roadmap", "sheet-budget"]


@pytest.mark.parametrize(("rescan", "page_size"), [(False, 2), (False, 1), (True, 2)])
def test_a_trash_after_a_failed_listing_reaches_the_index(
    drive: FakeDrive, index: Index, rescan: bool, page_size: int
) -> None:
    drive.page_size = page_size
    if rescan:
        drive.put("old", b"Published.", owner=ALICE)
        index.sync()
        index.cursor = None
        drive.put("old", b"")
    drive.put("first", b"First.", owner=ALICE)
    drive.put("second", b"Second.", owner=ALICE)
    drive.fail(_exported("second"), 429, times=RetryPolicy.attempts)
    with pytest.raises(ApiError):
        index.sync()
    assert set(index.revisions) == ({"old", "first"} if rescan else {"first"})
    drive.touch("first", trashed=True)
    assert index.sync()["first"]["op"] == "delete"
    assert set(index.revisions) == {"second"}


@pytest.mark.parametrize(
    ("permissions", "expired"), [("fixed", False), ("sync", False), ("sync", True)]
)
def test_another_listing_cannot_replace_the_unfinished_drives_start_token(
    drive: FakeDrive, index: Index, permissions: str, expired: bool
) -> None:
    drive.drive("Z", "Reports", [BOB])
    drive.put("first", b"First.", drive="Z")
    drive.put("keep", "Příliš žluťoučký kůň".encode(), drive="Z")
    drive.put("late", b"Late.", drive="Z")
    drive.fail(_exported("late"), 429, times=RetryPolicy.attempts)
    with pytest.raises(ApiError):
        index.sync(permissions)
    assert set(index.revisions) == {"first", "keep"}
    readers = index.readers if permissions == "fixed" else []
    assert all(row["readers"] == readers for row in index.batches[-1].values())

    drive.touch("first", trashed=True)
    drive.drive("A", "New", [ALICE])
    if expired:
        # Even an existing user can need a new listing before Z is reached.
        drive.fail(lambda path, _: path.endswith("/changes"), 400, "invalid", "pageToken")
    changes = index.sync(permissions)
    assert {key: row["op"] for key, row in changes.items()} == {"first": "delete", "late": "upsert"}
    assert set(index.revisions) == {"keep", "late"}
    assert index.sync(permissions) == {}
    assert _exports(drive, "keep") == 1
    if permissions == "sync":
        _, grants = index.permissions()
        assert grants["Z"].readers == [f"usr:{BOB}"]
        assert grants["A"].readers == [f"usr:{ALICE}"]


def test_a_stuck_export_does_not_block_an_earlier_new_drive(drive: FakeDrive, index: Index) -> None:
    drive.drive("Z", "Reports", [BOB])
    drive.put("z1", b"First.", drive="Z")
    drive.put("z2", b"Stuck.", drive="Z")
    drive.fail(_exported("z2"), 503, times=2 * RetryPolicy.attempts)
    assert index.sync()["z2"]["sections"] == [{"text": "\0"}]

    drive.drive("A", "New", [ALICE])
    for number in range(250):
        drive.put(f"a{number}", b"New.", drive="A")
    assert index.sync()["z2"]["sections"] == [{"text": "\0"}]
    assert sum(root.startswith("a") for root in index.revisions) == 250

    drive.touch("z1", trashed=True)
    index.sync()
    assert set(index.revisions) == {"z2"} | {f"a{number}" for number in range(250)}


@pytest.mark.parametrize(
    ("status", "reason"),
    [
        (401, "authError"),
        (403, "userRateLimitExceeded"),
        (403, "dailyLimitExceeded"),
        (403, "quotaExceeded"),
        (429, ""),
    ],
)
def test_a_rate_limit_or_bad_credential_fails_the_sync_instead_of_skipping(
    drive: FakeDrive, index: Index, status: int, reason: str
) -> None:
    drive.put("old", b"Keep until the feed resumes.", owner=ALICE)
    drive.put("doc-plan", PLAN, owner=BOB)
    index.sync("sync")
    drive.touch("old", trashed=True)
    drive.put("first", b"First.", owner=ALICE)
    drive.put("doc-plan", b"Updated.")
    drive.fail(
        _exported("doc-plan"),
        status,
        reason,
        times=RetryPolicy.attempts if status == 429 or reason == "userRateLimitExceeded" else 1,
    )
    with pytest.raises(ApiError) as caught:
        index.sync("sync")
    assert caught.value.status == status
    assert set(index.revisions) == {"old", "first", "doc-plan"}
    assert index.batches[-1]["first"]["readers"] == []
    assert set(index.sync("sync")) == {"old", "doc-plan"}
    assert set(index.revisions) == {"first", "doc-plan"}
    assert _exports(drive, "first") == 1


def test_the_scope_is_honored_and_narrowing_shows_in_the_listing(
    drive: FakeDrive, index: Index
) -> None:
    _world(drive)
    drive.drive("drive-ops", "Operations", [BOB])
    drive.put("doc-ops", b"Runbook.", drive="drive-ops")
    drive.put("doc-bob", b"Bob's notes.", owner=BOB)
    everything = ["deck-roadmap", "doc-bob", "doc-ops", "doc-plan", "sheet-budget"]
    cases = [
        ({}, everything),
        ({"extensions": ["gdoc"]}, ["doc-bob", "doc-ops", "doc-plan"]),
        ({"shared_drives": []}, ["doc-bob", "doc-plan", "sheet-budget"]),
        ({"shared_drives": ["drive-ops"]}, ["doc-bob", "doc-ops", "doc-plan", "sheet-budget"]),
        ({"my_drive": False}, ["deck-roadmap", "doc-ops"]),
        ({"owners": [BOB]}, ["doc-bob", "doc-ops"]),
    ]
    for scope, expected in cases:
        assert sorted(Index().sync(**scope)) == expected, scope
        assert Index().listing(**scope) == expected, scope
    assert sorted(index.sync()) == everything
    assert index.sync(owners=[BOB]) == {}, "leaving the scope is not a change"
    assert index.listing(owners=[BOB]) == ["doc-bob", "doc-ops"]


def test_the_folder_scope_follows_folders_moved_into_it(drive: FakeDrive, index: Index) -> None:
    drive.put("in", owner=ALICE, mime=FOLDER)
    drive.put("in-deep", owner=ALICE, mime=FOLDER, parent="in")
    drive.put("out", owner=ALICE, mime=FOLDER)
    drive.put("doc-in", b"Inside.", owner=ALICE, parent="in-deep")
    drive.put("doc-out", b"Outside.", owner=ALICE, parent="out")
    drive.put("doc-root", b"At the root.", owner=ALICE)
    assert sorted(index.sync(folders=["in"])) == ["doc-in"]
    assert index.listing(folders=["in"]) == ["doc-in"]
    drive.touch("out", parent="in")
    assert sorted(index.sync(folders=["in"])) == ["doc-out"], "no change entry of its own"
    assert index.listing(folders=["in"]) == ["doc-in", "doc-out"]
    drive.touch("out", parent=f"root-{ALICE}")
    assert index.sync(folders=["in"]) == {}
    assert index.listing(folders=["in"]) == ["doc-in"]


def test_a_failed_listing_page_never_yields_a_complete_listing(drive: FakeDrive) -> None:
    drive.page_size = 50
    drive.drive("drive-eng", "Engineering", [ALICE])
    for number in range(130):
        drive.put(f"doc-{number}", owner=ALICE)
        drive.put(f"deck-{number}", drive="drive-eng", mime=SLIDES)
    assert len(Index().listing(owners=[ALICE])) == 260
    requests = len(drive.requests)
    assert requests >= 7
    for status, reason in ((500, ""), (403, "insufficientFilePermissions"), (404, "notFound")):
        for failing in range(requests):
            seen: list[int] = []

            def nth(
                _path: str, _params: dict, seen: list[int] = seen, failing: int = failing
            ) -> bool:
                seen.append(1)
                return len(seen) > failing

            drive.fail(nth, status, reason, times=99)
            parts = []
            with pytest.raises(ApiError):
                for part in Index().run("reconcile", owners=[ALICE]):
                    parts.append(part)
            assert not any(part.complete or part.last for part in parts), (status, failing)
            drive._faults.clear()


def test_a_fixed_connection_makes_no_permission_or_directory_request(
    drive: FakeDrive, index: Index
) -> None:
    _world(drive)
    drive.put("folder", owner=ALICE, mime=FOLDER)
    drive.put("doc-in", b"Inside.", owner=ALICE, parent="folder")
    index.sync()
    drive.share("doc-plan", type="user", emailAddress=BOB)
    index.sync(folders=["folder"])
    index.listing()
    allowed = ("drives", "files", "changes", "changes/startPageToken")
    for subject, path, params in drive.requests:
        assert subject in (ALICE, BOB)
        resource = path.removeprefix("/drive/v3/")
        assert resource in allowed or resource.startswith("files/"), path
        assert "permission" not in f"{path} {params}".lower()
        assert "capabilities" not in params.get("fields", ""), "the first who lists a drive"
    for changes in index.batches:
        for change in changes.values():
            assert change["readers"] == (["grp:staff"] if change["op"] == "upsert" else [])


def test_the_cursor_moves_only_with_handed_over_batches_and_a_resume_loses_nothing(
    drive: FakeDrive,
) -> None:
    for lookup in (True, False):
        drive.files.clear()
        drive.logs.clear()
        drive.requests.clear()
        for number in range(7):
            drive.put(f"doc-{number}", f"Text {number}.".encode(), owner=ALICE)
        index = Index(
            lookup=lookup,
            limits={"max_rows": 2, "max_bytes": 1 << 20, "document_max_bytes": 1 << 16},
        )
        drive.fail(lambda path, _: path.endswith("doc-5/export"), 401, times=99)
        with pytest.raises(ApiError):
            index.sync(owners=[ALICE])
        assert sorted(index.revisions) == [f"doc-{number}" for number in range(5)]
        assert index.cursor is not None
        drive._faults.clear()
        index.sync(owners=[ALICE])
        assert sorted(index.revisions) == [f"doc-{number}" for number in range(7)]
        assert all(len(batch) <= 2 for batch in index.batches)
        if lookup:
            assert _exports(drive, "doc-0") == _exports(drive, "doc-4") == 1
        drive.put("doc-0", b"Edited after the resume.")
        assert sorted(index.sync(owners=[ALICE])) == ["doc-0"]


def test_an_expired_token_lists_the_feed_again(drive: FakeDrive, index: Index) -> None:
    _world(drive)
    for number in range(5):
        drive.put(f"doc-{number}", b"Text.", owner=ALICE)
    index.sync()
    drive.put("doc-plan", b"Edited while the token expired.")
    drive.fail(lambda path, _: path.endswith("/changes"), 400, "invalid", "pageToken")
    assert sorted(index.sync()) == ["doc-plan"]
    drive.put("doc-0", b"Edited later.")
    assert sorted(index.sync()) == ["doc-0"]
    # A list page token that expired between two runs restarts that listing.
    fresh = Index(limits={"max_rows": 2, "max_bytes": 1 << 20, "document_max_bytes": 1 << 16})
    drive.fail(lambda path, _: path.endswith("doc-3/export"), 401, times=99)
    with pytest.raises(ApiError):
        fresh.sync(owners=[ALICE], shared_drives=[])
    drive._faults.clear()
    drive.fail(
        lambda path, params: path.endswith("/files") and "pageToken" in params,
        400,
        "invalid",
        "pageToken",
    )
    fresh.sync(owners=[ALICE], shared_drives=[])
    assert len(fresh.revisions) == 7
    drive.fail(lambda path, _: path.endswith("/changes"), 400, "invalid", "pageToken", times=99)
    with pytest.raises(ApiError):
        index.sync()


def test_configurations_the_connector_cannot_serve_are_refused(
    drive: FakeDrive, index: Index, monkeypatch: pytest.MonkeyPatch
) -> None:
    for permissions in ("fixed", "sync"):
        with pytest.raises(ValueError, match="google_drive_owner_invalid"):
            index.sync(permissions, owners=[" "])
    with pytest.raises(ValueError, match="google_drive_extension_unknown"):
        index.sync(extensions=["exe"])
    monkeypatch.setattr("fyrr_connectors._files.find_spec", lambda name: None)
    with pytest.raises(ImportError, match="documents"):
        index.sync(extensions=["pdf"])
    for kind in ("permissions", "members"):
        with pytest.raises(ValueError, match="google_drive_fixed_reads_no_permissions"):
            list(index.run(kind))
    del index.settings["admin_email"]
    for kind in ("content", "permissions", "members", "reconcile"):
        with pytest.raises(ValueError, match="google_drive_sync_requires_directory_delegation"):
            list(index.run(kind, "sync", owners=[]))


def test_a_transient_ancestor_failure_during_the_listing_yields_no_complete_part(
    drive: FakeDrive,
) -> None:
    drive.put("in", owner=ALICE, mime=FOLDER)
    drive.put("sub", owner=ALICE, mime=FOLDER, parent="in")
    drive.put("doc-in", b"Inside.", owner=ALICE, parent="sub")
    assert Index().listing(owners=[ALICE], folders=["in"]) == ["doc-in"]
    drive.fail(lambda path, _: path.endswith("files/sub"), 503, times=99)
    parts = []
    with pytest.raises(ApiError) as caught:
        for part in Index().run("reconcile", owners=[ALICE], folders=["in"]):
            parts.append(part)
    assert caught.value.transient and not any(part.complete or part.last for part in parts)


def test_a_rename_republishes_the_file_with_its_new_name(drive: FakeDrive, index: Index) -> None:
    _world(drive)
    index.sync()
    drive.touch("doc-plan", name="Quokka marshaller")
    seen = index.sync()
    assert seen["doc-plan"]["sections"][0]["text"] == "Quokka marshaller\n\nDraft."


def test_a_long_name_is_indexed_whole_and_only_the_title_metadata_is_capped(
    drive: FakeDrive, index: Index
) -> None:
    drive.put("doc-long", b"Body.", owner=ALICE, name="q" * 1500)
    seen = index.sync()
    assert seen["doc-long"]["sections"][0]["text"] == "q" * 1500 + "\n\nBody."
    assert len(seen["doc-long"]["metadata"]["title"]) == 1024


def test_a_name_that_pushes_a_file_over_the_limit_quarantines_it(
    drive: FakeDrive, index: Index
) -> None:
    index.limits = {**index.limits, "document_max_bytes": 20}
    drive.put("doc-fits", b"b" * 11, owner=ALICE, name="t" * 7)
    drive.put("doc-over", b"b" * 11, owner=ALICE, name="t" * 8)
    seen = index.sync()
    assert seen["doc-fits"]["sections"][0]["text"] == "t" * 7 + "\n\n" + "b" * 11
    assert seen["doc-over"]["sections"] == [{"text": "\0"}]


def test_a_batch_counts_the_readers_of_its_documents_against_the_limit(
    drive: FakeDrive, index: Index
) -> None:
    """Two tiny documents with a thousand long readers each: a batch of both is
    refused at one byte under its size, and taken whole at its size."""
    index.readers = [f"grp:{n:04}" + "r" * 590 for n in range(1000)]
    drive.put("doc-a", b"A.", owner=ALICE)
    drive.put("doc-b", b"B.", owner=ALICE)

    def batches(max_bytes: int) -> list[tuple[list[str], int]]:
        index.limits = {**LIMITS, "max_bytes": max_bytes}
        return [
            (
                [change["root_id"] for change in rows_to_json(batch.changes)],
                batch.changes.get_total_buffer_size(),
            )
            for batch in index.run(permissions="fixed")
            if batch.changes.num_rows
        ]

    together = batches(1 << 30)
    assert [roots for roots, _ in together] == [["doc-a", "doc-b"]]
    size = together[0][1]
    assert size > 1 << 20
    split = batches(size - 1)
    assert [roots for roots, _ in split] == [["doc-a"], ["doc-b"]]
    assert all(bytes_ <= size - 1 for _, bytes_ in split)
    assert [roots for roots, _ in batches(size)] == [["doc-a", "doc-b"]]


def _exported(file_id: str):
    return lambda path, _params: path.endswith(f"/files/{file_id}/export")


def test_a_file_changed_again_keeps_its_place_in_the_batch(drive: FakeDrive, index: Index) -> None:
    """A later change of a file replaces the earlier one in its place, as on
    main; a page hands over its deletes before its exports."""
    drive.put("doc-a", b"First.", owner=ALICE)
    drive.put("doc-b", b"B.", owner=ALICE)
    index.sync()
    drive.put("doc-a", b"Second.", owner=ALICE)
    drive.touch("doc-b", trashed=True)
    drive.put("doc-c", b"C.", owner=ALICE)
    # While the sync reads it, the file changes again: the next page reports it.
    drive.after(_exported("doc-a"), lambda: drive.put("doc-a", b"Third.", owner=ALICE))
    index.sync()
    last = index.batches[-1]
    assert [(root, change["op"]) for root, change in last.items()] == [
        ("doc-b", "delete"),
        ("doc-a", "upsert"),
        ("doc-c", "upsert"),
    ]
    assert last["doc-a"]["sections"][0]["text"].endswith("Third.")


def test_a_full_batch_is_sent_before_a_file_changed_again(drive: FakeDrive, index: Index) -> None:
    """As on main, a batch of `max_rows` changes is sent before any further
    change, one that replaces a change of it included: the delete and the
    second version go together, the third version after them."""
    drive.put("doc-a", b"First.", owner=ALICE)
    drive.put("doc-b", b"B.", owner=ALICE)
    index.sync()
    index.limits = {**LIMITS, "max_rows": 2}
    drive.put("doc-a", b"Second.", owner=ALICE)
    drive.touch("doc-b", trashed=True)
    drive.put("doc-c", b"C.", owner=ALICE)
    drive.after(_exported("doc-a"), lambda: drive.put("doc-a", b"Third.", owner=ALICE))
    before = len(index.batches)
    index.sync()
    sent = [
        [
            (root, change["op"], (change.get("sections") or [{"text": ""}])[0]["text"].split()[-1:])
            for root, change in batch.items()
        ]
        for batch in index.batches[before:]
    ]
    assert sent == [
        [("doc-b", "delete", []), ("doc-a", "upsert", ["Second."])],
        [("doc-c", "upsert", ["C."]), ("doc-a", "upsert", ["Third."])],
    ]


def test_a_file_restored_after_its_delete_keeps_the_delete_s_place(
    drive: FakeDrive, index: Index
) -> None:
    """A file trashed and restored within one sync is upserted where its delete
    was, before a file added between them, as on main."""
    drive.put("doc-a", b"A.", owner=ALICE)
    index.sync()
    drive.touch("doc-a", trashed=True)
    drive.put("doc-b", b"B.", owner=ALICE)
    drive.put("doc-d", b"D.", owner=ALICE)

    def restore() -> None:
        drive.touch("doc-a", trashed=False)
        drive.put("doc-a", b"A again.", owner=ALICE)

    drive.after(_exported("doc-b"), restore)
    index.sync()
    last = index.batches[-1]
    assert [(root, change["op"]) for root, change in last.items()] == [
        ("doc-a", "upsert"),
        ("doc-b", "upsert"),
        ("doc-d", "upsert"),
    ]


def test_a_marker_too_large_is_refused_only_when_a_batch_carries_it(
    drive: FakeDrive, index: Index
) -> None:
    """At 300 bytes the quarantine marker of an edit (398 bytes) does not fit,
    but the file is trashed on the next page before a batch carries it: its
    delete (240 bytes) is sent instead."""
    drive.put("doc-a", b"A.", owner=ALICE)
    index.sync()
    index.limits = {**LIMITS, "max_bytes": 300}
    drive.put("doc-a", b"x" * 60000, owner=ALICE)
    # Changes that hand nothing over: a file trashed before it was ever published.
    drive.put("doc-z", b"Z.", owner=ALICE)
    drive.touch("doc-z", trashed=True)
    drive.after(_exported("doc-a"), lambda: drive.touch("doc-a", trashed=True))
    changes = index.sync()
    assert changes["doc-a"]["op"] == "delete"


def test_an_oversized_edit_trashed_on_the_next_page_is_deleted(
    drive: FakeDrive, index: Index
) -> None:
    """An edit too large with its readers is quarantined without them, and a
    trash event on a later page replaces it before any batch carries it."""
    drive.put("doc-a", b"A.", owner=ALICE)
    drive.put("doc-b", b"B.", owner=ALICE)
    index.sync()
    index.readers = [f"grp:{n:04}" + "r" * 590 for n in range(1800)]
    drive.put("doc-a", b"Edited.", owner=ALICE)
    drive.put("doc-c", b"C.", owner=ALICE)
    drive.put("doc-d", b"D.", owner=ALICE)
    # Trashed while the sync reads it: the next page reports it.
    drive.after(_exported("doc-a"), lambda: drive.touch("doc-a", trashed=True))
    assert index.sync()["doc-a"]["op"] == "delete"


def test_a_file_too_large_for_a_batch_is_quarantined(drive: FakeDrive, index: Index) -> None:
    drive.put("doc-big", b"x" * 60000, owner=ALICE)
    index.limits = {**LIMITS, "max_bytes": 30000}
    with pytest.raises(ValueError, match="google_drive_no_readable_items"):
        index.sync()
    seen = index.batches[-1]
    assert seen["doc-big"]["sections"] == [{"text": "\0"}]
    assert seen["doc-big"]["readers"] == []


def test_a_marker_too_large_for_a_batch_is_refused(drive: FakeDrive, index: Index) -> None:
    drive.put("doc-big", b"x" * 60000, owner=ALICE)
    index.limits = {**LIMITS, "max_bytes": 64}
    with pytest.raises(ValueError, match="google_drive_batch_limit"):
        index.sync()


def test_a_quarantine_marker_does_not_replace_a_pending_delete(
    drive: FakeDrive, index: Index
) -> None:
    """A file trashed, then restored in the same sync with an export Drive
    refuses (403): its delete is sent before the quarantine marker. Replacing
    the delete with the marker would leave its old content published, which
    the marker keeps."""
    drive.put("doc-a", b"Old text.", owner=ALICE)
    index.limits = {**LIMITS, "document_max_bytes": 400_000}
    index.sync()
    drive.touch("doc-a", trashed=True)
    drive.put("doc-b", b"b" * 300_000, owner=ALICE)
    drive.put("doc-c", b"c" * 300_000, owner=ALICE)

    def restore() -> None:
        drive.touch("doc-a", trashed=False)
        drive.put("doc-a", b"Restored.", owner=ALICE)
        drive.fail(_exported("doc-a"), 403, times=10)

    drive.after(_exported("doc-b"), restore)
    before = len(index.batches)
    index.sync()
    sent = [
        (root, change["op"])
        for batch in index.batches[before:]
        for root, change in batch.items()
        if root == "doc-a"
    ]
    assert sent[0] == ("doc-a", "delete"), sent


@pytest.mark.parametrize("permissions", ["fixed", "sync"])
def test_widening_a_drive_to_text_uploads(
    drive: FakeDrive, index: Index, permissions: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    drive.put("native", PLAN, owner=ALICE)
    drive.drive("shared", "Team", [ALICE])
    csv = 'city,note\r\n東京,"two, lines\r\nŽluťoučký"\r\n'
    note = "# Literal\n![image][ref]\n\n[ref]: data:keep"
    drive.put("cities", csv.encode("utf-8-sig"), drive="shared", mime="text/csv", name="Our cities")
    drive.put("note", note.encode(), owner=ALICE, mime="text/plain", shared_with=(BOB,))
    assert set(index.sync(permissions)) == {"native"}
    if permissions == "sync":
        assert set(index.permissions()[0]) == {"native"}

    # The old change tokens do not cover files last edited before the scope widened.
    monkeypatch.setattr("fyrr_connectors._files.find_spec", lambda name: None)
    types = ["gdoc", "csv", "txt"]
    assert not index.sync(permissions, extensions=types)
    if permissions == "sync":
        assert not index.permissions(extensions=types)[0]
    index.cursor = index.permission_cursor = None
    changes = index.sync(permissions, extensions=types)
    assert set(changes) == {"cities", "note"}
    assert _exports(drive, "native") == 1
    assert changes["cities"]["sections"] == [{"text": f"Our cities\n\n{csv}"}]
    assert changes["note"]["sections"] == [{"text": f"note\n\n{note}"}]
    for root, ext in (("cities", "csv"), ("note", "txt")):
        assert changes[root]["metadata"]["source_type"] == f"google-drive-{ext}"
        assert changes[root]["readers"] == ([] if permissions == "sync" else index.readers)
        assert drive.paths().count(f"/drive/v3/files/{root}") == 2  # media and version
    if permissions == "sync":
        documents, grants = index.permissions(extensions=types)
        assert not documents["cities"].readers
        assert list(documents["cities"].containers) == ["shared"]
        assert list(grants["shared"].readers) == [f"usr:{ALICE}"]
        assert list(documents["note"].readers) == [f"usr:{ALICE}", f"usr:{BOB}"]
        drive.unshare("note", f"p-{BOB}")
        assert list(index.permissions(extensions=types)[0]["note"].readers) == [f"usr:{ALICE}"]
        assert not index.sync(permissions, extensions=types)

    drive.touch("cities", trashed=True)
    drive.remove("note")
    assert index.sync(permissions, extensions=types)["cities"]["op"] == "delete"
    assert index.listing(permissions=permissions, extensions=types) == ["native"]


@pytest.mark.parametrize(
    "text",
    [
        '"Jméno";"Město"\r\n"Novák; Jan";"Liberec"\r\n',
        '"a"\t"b"',
        '"a"|"b"',
        '"a" ,"b"',
    ],
)
def test_csv_keeps_quoted_text_across_delimiters(drive: FakeDrive, index: Index, text: str):
    drive.put("table", text.encode(), owner=ALICE, mime="text/csv")
    change = index.sync(extensions=["csv"])["table"]
    assert change["sections"] == [{"text": f"table\n\n{text}"}]
    assert not index.sync(extensions=["csv"])
    assert drive.paths().count("/drive/v3/files/table") == 2


@pytest.mark.parametrize(
    ("ext", "mime", "empty", "malformed"),
    [
        ("csv", "text/csv", b';""; \r\n', b"valid,row\n\xff"),
        ("csv", "application/csv", b',"", \r\n', b"a,b\n1,\xff"),
        ("txt", "text/plain", b"\xef\xbb\xbf \t\r\n", b"\xf0\x9f\xa6"),
    ],
)
def test_text_uploads_keep_the_last_revision_until_a_complete_empty_read(
    drive: FakeDrive, index: Index, ext: str, mime: str, empty: bytes, malformed: bytes
) -> None:
    types = [ext]
    limit = index.limits["document_max_bytes"]
    body = b"x" * (limit - len(b"id\n\n") - 4) + "🦊".encode()
    drive.put("id", body, owner=ALICE, mime=mime)
    assert index.sync(extensions=types)["id"]["sections"][0]["text"].encode() == b"id\n\n" + body
    published = index.revisions["id"]
    for data in (body + b"x", b" " * (limit + 1), b"a\0b", b"PK\x03\x04", malformed):
        drive.put("id", data)
        assert index.sync(extensions=types)["id"]["sections"] == [{"text": "\0"}]
        assert index.revisions["id"] == published and index.without_text == 0

    drive.put("id", empty)
    drive.fail(lambda path, params: params.get("alt") == "media", 403)
    assert index.sync(extensions=types)["id"]["sections"] == [{"text": "\0"}]
    assert index.revisions["id"] == published
    drive.fail(lambda path, params: params.get("alt") == "media", 401)
    with pytest.raises(ApiError, match="drive_api_401_"):
        index.sync(extensions=types)
    assert index.revisions["id"] == published
    assert index.sync(extensions=types)["id"]["op"] == "delete"
    assert index.without_text == 1


def test_upload_limits_quarantine_only_the_affected_document(drive: FakeDrive, index: Index):
    import signal
    import subprocess
    import sys
    from unittest.mock import patch

    from fyrr_connectors.google_drive.config import MIME_TYPES

    drive.put("slow", word("Slow"), owner=ALICE, mime=MIME_TYPES["docx"])
    drive.put("next", b"Keep indexing.", owner=ALICE)
    with patch("fyrr_connectors._files.subprocess.run") as worker:
        worker.return_value.returncode = 127
        with pytest.raises(ValueError, match="document_worker_failed"):
            index.sync(extensions=["docx", "gdoc"])
        assert index.cursor is None
        worker.side_effect = subprocess.TimeoutExpired("parser", 20)
        changes = index.sync(extensions=["docx", "gdoc"])
        assert changes["slow"]["sections"] == [{"text": "\0"}]
        assert changes["next"]["sections"][0]["text"].endswith("Keep indexing.")
        worker.side_effect = None
        worker.return_value.returncode = 0
        worker.return_value.stdout = b""
        with pytest.raises(ValueError, match="document_worker_failed"):
            index.sync(extensions=["docx", "gdoc"])
        worker.return_value.stdout = b'[[null,"Recovered."]]'
        assert set(index.sync(extensions=["docx", "gdoc"])) == {"slow"}
        if sys.platform.startswith("linux"):
            drive.put("cpu", word("Slow"), owner=ALICE, mime=MIME_TYPES["docx"])
            worker.side_effect = None
            worker.return_value.returncode = -signal.SIGXCPU
            drive.put("next", b"Keep going.")
            assert index.sync(extensions=["docx", "gdoc"])["cpu"]["sections"] == [{"text": "\0"}]


def test_uploaded_documents_only_when_selected(drive: FakeDrive):
    from fyrr_connectors.google_drive.config import MIME_TYPES

    drive.put("sheet", xlsx({"Team": [["Příliš", 42]]}), owner=ALICE, mime=MIME_TYPES["xlsx"])
    drive.put("slides", pptx([["First"], ["東京"]]), owner=ALICE, mime=MIME_TYPES["pptx"])
    drive.put("word", word("Žluťoučký 🦊"), owner=ALICE, mime=MIME_TYPES["docx"])
    drive.put("manual", pdf("First", "", "Document number 42"), owner=ALICE, mime=MIME_TYPES["pdf"])
    drive.put("broken", b"bad", owner=ALICE, mime=MIME_TYPES["docx"])
    assert Index().sync() == {}
    index = Index()
    types = ["xlsx", "pptx", "docx", "pdf"]
    changes = index.sync(extensions=types)
    assert "Příliš | 42" in changes["sheet"]["sections"][0]["text"]
    assert "First\n\n東京" in changes["slides"]["sections"][0]["text"]
    assert changes["word"]["sections"][0]["text"].endswith("Žluťoučký 🦊")
    first, third = changes["manual"]["sections"]
    assert first["text"].endswith("[Page 1]\nFirst")
    assert third == {
        "text": "[Page 3]\nDocument number 42",
        "location": {"kind": "page", "label": "Page 3", "index": 3},
    }
    assert changes["manual"]["metadata"]["source_type"] == "google-drive-pdf"
    assert changes["broken"]["sections"] == [{"text": "\0"}]
    assert not _exports(drive, "sheet")
    drive.exports["broken"] = word("Repaired")
    assert set(index.sync(extensions=types)) == {"broken"}
    assert index.listing(extensions=types) == sorted(changes)

    drive.put("word", word(""), owner=ALICE, mime=MIME_TYPES["docx"], name="Still named")
    drive.put("scan", pdf(scan=True), owner=ALICE, mime=MIME_TYPES["pdf"])
    assert index.sync(extensions=types)["word"]["op"] == "delete"
    assert index.without_text == 2
    assert not index.sync(extensions=types)
    assert index.without_text == 0

    drive.after(
        lambda path, params: path.endswith("/manual") and params.get("alt") == "media",
        lambda: drive.touch("manual", trashed=True),
    )
    # The change feed sees the trash after the download and supersedes the marker.
    drive.put("another", pdf(), owner=ALICE, mime=MIME_TYPES["pdf"])
    assert Index().sync(extensions=["pdf"])["manual"]["op"] == "delete"


@pytest.mark.parametrize("permissions", ["fixed", "sync"])
@pytest.mark.parametrize("status", [400, 403, 404, 503, 206])
@pytest.mark.parametrize("initial", [True, False])
def test_one_failed_export_keeps_its_place_and_retries_without_an_edit(
    drive: FakeDrive, index: Index, permissions: str, status: int, initial: bool
) -> None:
    index.limits["max_rows"] = 2
    if not initial:
        drive.put("bad", b"Published.", owner=ALICE, shared_with=(BOB,))
        index.sync(permissions)
        if permissions == "sync":
            assert f"usr:{BOB}" in index.permissions()[0]["bad"].readers
            drive.unshare("bad", f"p-{BOB}")
    prior = index.revisions.get("bad")
    for root in ("before", "bad", "after", "last"):
        drive.put(root, "Žlutý kůň".encode(), owner=ALICE, name="Private name")
    attempts = RetryPolicy.attempts if status == 503 else 1
    drive.fail(
        _exported("bad"), status, "fileNotExportable" if status == 400 else "", times=attempts
    )
    changes = index.sync(permissions)
    assert changes["bad"]["sections"] == [{"text": "\0"}]
    assert changes["bad"]["readers"] == ([] if permissions == "sync" else index.readers)
    assert index.revisions.get("bad") == prior
    assert set(index.revisions) >= {"before", "after", "last"}
    assert "bad" in index.listing(permissions=permissions)
    if permissions == "sync":
        assert list(index.permissions()[0]["bad"].readers) == [f"usr:{ALICE}"]
    # A persistent failure is retried but writes no new batch, even when
    # every healthy file is skipped by revision lookup.
    before, calls = len(index.batches), _exports(drive, "bad")
    drive.fail(_exported("bad"), 403, "downloadQuotaExceeded")
    assert not index.sync(permissions)
    assert len(index.batches) == before and _exports(drive, "bad") == calls + 1
    retry = index.sync(permissions)
    assert list(retry) == ["bad"]
    assert retry["bad"]["sections"][0]["text"].endswith("Žlutý kůň")
    assert _exports(drive, "before") == _exports(drive, "after") == 1
    assert not index.sync(permissions)


@pytest.mark.parametrize("status", [403, 404, 503, None])
def test_no_file_read_fails_but_empty_sources_still_sync(drive, index, status):
    assert not index.sync()
    for root in ("one", "two"):
        drive.put(root, b"\xff", owner=ALICE)
    if status:
        drive.fail(lambda path, _: path.endswith("/export"), status, times=99)
    with pytest.raises(ValueError, match="google_drive_no_readable_items"):
        index.sync()
    assert set(index.batches[-1]) == {"one", "two"}
    assert not index.revisions
    drive._faults.clear()
    drive.exports["one"] = b"Now readable."
    assert "one" in index.sync()


def test_a_partial_batch_replays_both_a_delete_and_a_quarantine(drive, index):
    drive.page_size = 1
    drive.put("old", b"Published", owner=ALICE)
    index.sync()
    drive.touch("old", trashed=True)
    drive.put("bad", b"Retry", owner=ALICE)
    drive.put("last", b"Last", owner=ALICE)
    drive.fail(_exported("bad"), 404)
    drive.fail(_exported("last"), 401)
    with pytest.raises(ApiError, match="drive_api_401_"):
        index.sync()
    assert set(index.batches[-1]) == {"bad"}
    assert set(index.sync()) == {"old", "bad", "last"}
    assert set(index.revisions) == {"bad", "last"}


def test_idle_quarantine_spans_batches_and_distinguishes_new_revisions(drive, index):
    index.limits["max_rows"] = 1
    drive.put("good", b"Keep.", owner=BOB)
    index.sync()
    for root in ("a", "b"):
        drive.put(root, b"\xff", owner=ALICE)
    assert set(index.sync()) == {"a", "b"}
    before = len(index.batches)
    assert not index.sync()
    assert len(index.batches) == before
    drive.put("a", b"\xff again")
    assert "a" in index.sync()
    drive.exports["a"] = b"Recovered."
    assert index.sync()["a"]["sections"][0]["text"].endswith("Recovered.")


def test_reordered_listing_does_not_repeat_quarantines(drive, index):
    index.limits["max_rows"] = 1
    for root in ("z", "a", "good"):
        drive.put(root, b"Document.", owner=ALICE)
    for root in ("z", "a"):
        drive.fail(_exported(root), 403, "exportSizeLimitExceeded", times=2)
    index.sync()
    # An expired token forces another listing, this time in reverse order.
    drive.files = dict(reversed(drive.files.items()))
    drive.fail(lambda path, _: path.endswith("/changes"), 400, "invalid", "pageToken")
    before = len(index.batches)
    assert not index.sync()
    assert len(index.batches) == before
    assert set(index.sync()) == {"z", "a"}


@pytest.mark.parametrize("initial", [True, False])
def test_retry_reads_only_the_failed_id_and_follows_new_changes(drive, index, initial):
    for n in range(5):
        drive.put(f"doc-{n}", b"Original.", owner=ALICE)
    if not initial:
        index.sync(owners=[ALICE])
    drive.put("bad", b"\xff", owner=ALICE)
    index.sync(owners=[ALICE])
    for n in range(3):
        drive.requests.clear()
        drive.put(f"doc-{n}", b"Edited.")
        index.sync(owners=[ALICE])
        assert drive.paths().count("/drive/v3/files") == 0
        assert drive.paths().count("/drive/v3/changes") == 1
        assert _exports(drive, "bad") == 1
    # The direct metadata read cannot drop a retry or swallow an auth failure.
    drive.fail(lambda path, _: path.endswith("/files/bad"), 404)
    assert not index.sync(owners=[ALICE])
    drive.fail(lambda path, _: path.endswith("/files/bad"), 401)
    with pytest.raises(ApiError, match="drive_api_401_"):
        index.sync(owners=[ALICE])
    drive.touch("bad", trashed=True)
    index.sync(owners=[ALICE])
    drive.requests.clear()
    assert not index.sync(owners=[ALICE])
    assert not any("/files/" in path for path in drive.paths())


def test_later_source_failure_does_not_republish_quarantine(drive, index):
    drive.put("good", b"Keep.", owner=ALICE)
    drive.put("bad", b"\xff", owner=ALICE)
    index.sync()
    drive.put("later", b"Later.", owner=BOB)
    drive.fail(_exported("later"), 401, times=2)
    before = len(index.batches)
    for _ in range(2):
        with pytest.raises(ApiError, match="drive_api_401_"):
            index.sync()
        assert len(index.batches) == before
    assert "later" in index.sync()


def test_retries_that_outgrow_the_cursor_keep_the_latest_change_token(drive, index, monkeypatch):
    from fyrr_connectors.google_drive import feeds

    monkeypatch.setattr(feeds, "MAX_CURSOR_BYTES", 240)
    drive.put("old", b"Keep.", owner=ALICE)
    for n in range(10):
        drive.put(str(n), b"\xff", owner=ALICE)
    index.sync(owners=[ALICE])
    drive.touch("old", trashed=True)
    drive.put("new", b"New.", owner=ALICE)
    index.sync(owners=[ALICE])
    assert set(index.revisions) == {"new"}
    assert list(feeds.Cursor.decode(index.cursor).starts.values()) == ["13"]
    for n in range(10):
        drive.exports[str(n)] = b"Recovered."
    assert len(index.sync(owners=[ALICE])) == 10
    assert not feeds.Cursor.decode(index.cursor).starts


def test_partial_batch_preserves_a_delete_from_an_empty_retry(drive, index):
    drive.put("old", b"Published.", owner=ALICE)
    index.sync()
    drive.put("old", b"")
    drive.fail(_exported("old"), 403, "exportSizeLimitExceeded")
    assert index.sync()["old"]["sections"] == [{"text": "\0"}]

    drive.put("good", b"Ready.", owner=BOB)
    drive.put("later", b"Later.", owner=BOB)
    drive.fail(_exported("later"), 401)
    with pytest.raises(ApiError, match="drive_api_401_"):
        index.sync()
    assert set(index.revisions) == {"old", "good"}
    assert index.sync()["old"]["op"] == "delete"
    assert set(index.revisions) == {"good", "later"}


def test_direct_retries_export_together_after_new_edits_are_handed_over(drive, index):
    from threading import Barrier

    for root in ("a", "b", "good"):
        drive.put(root, b"Document.", owner=ALICE)
    for root in ("a", "b"):
        drive.fail(_exported(root), 403)
    index.sync()
    drive.put("new", b"New.", owner=ALICE)
    together = Barrier(2, timeout=5)
    real = drive.handle

    def handle(subject, path, params):
        if path.endswith(("/files/a/export", "/files/b/export")):
            together.wait()
            assert "new" in index.revisions
        return real(subject, path, params)

    drive.handle = handle
    assert set(index.sync()) == {"new", "a", "b"}
