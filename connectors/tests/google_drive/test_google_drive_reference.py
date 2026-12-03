"""What a source hands over across content, permissions, members and the
listing, including changes made while a read runs, against
`golden/reference.json`, which the connector wrote before its per-user
reads ran in parallel (#765)."""

import json
import os
from pathlib import Path

from conftest import ALICE, BOB, Index
from fake_drive import FOLDER, FakeDrive

from fyrr_connectors.arrow import rows_to_json

GOLDEN = Path(__file__).parent / "golden" / "reference.json"
CAROL, DAVE = "carol@example.com", "dave@example.com"


def _world(drive: FakeDrive) -> None:
    drive.page_size = 3
    drive.user(CAROL)
    drive.user(DAVE)
    drive.group("eng@example.com", (ALICE, "USER"), (BOB, "USER"))
    drive.group("ops@example.com", (CAROL, "USER"), ("eng@example.com", "GROUP"))
    for number in range(6):
        drive.put(f"a{number}", f"Alice {number}.".encode(), owner=ALICE)
        drive.put(f"b{number}", f"Bob {number}.".encode(), owner=BOB)
    drive.share("a1", type="user", emailAddress=CAROL)
    drive.share("a2", type="group", emailAddress="eng@example.com")
    drive.share("b1", type="domain", domain="example.com", allowFileDiscovery=True)
    drive.drive("d1", "Engineering", [ALICE])
    drive.join("d1", type="user", emailAddress=BOB)
    drive.join("d1", type="group", emailAddress="eng@example.com")
    drive.drive("d2", "Operations", [CAROL])
    drive.put("vault", drive="d1", mime=FOLDER)
    drive.files["vault"]["limited"] = True
    drive.put("s1", b"Secret.", drive="d1", parent="vault")
    drive.share("s1", type="user", emailAddress=DAVE)
    drive.put("folder", drive="d1", mime=FOLDER)
    for number in range(4):
        drive.put(f"o{number}", f"Open {number}.".encode(), drive="d1", parent="folder")
    drive.put("p1", b"Ops.", drive="d2")


def _content(index: Index) -> list:
    """Each content batch in order: its rows in order, and its cursor."""
    stream = []
    for batch in index.run(permissions="sync", cursor=index.cursor, owners=[]):
        rows = rows_to_json(batch.changes)
        for row in rows:
            if row["op"] == "delete":
                index.revisions.pop(row["root_id"], None)
            else:
                index.revisions[row["root_id"]] = row["source_revision"]
        index.cursor = batch.cursor
        stream.append(
            [[[r["op"], r["root_id"], r.get("source_revision")] for r in rows], batch.cursor]
        )
    return stream


def _permissions(index: Index) -> list:
    """Each permission batch in order: documents and grants in order, cursor."""
    stream = []
    for batch in index.run("permissions", "sync", index.permission_cursor, owners=[]):
        index.permission_cursor = batch.cursor
        stream.append(
            [
                [
                    [d.root_id, d.permission_revision, list(d.readers), list(d.containers)]
                    for d in batch.documents
                ],
                [[g.container_id, list(g.readers)] for g in batch.container_grants],
                batch.cursor,
            ]
        )
    return stream


def test_a_source_hands_over_what_the_reference_holds(drive: FakeDrive, index: Index) -> None:
    _world(drive)

    def as_(subject):
        return lambda path, params: drive.requests[-1][0] == subject and path.endswith("/files")

    # While content runs: Bob edits a file once Alice's feed was listed.
    drive.after(as_(ALICE), lambda: drive.put("b2", b"Bob 2, edited."))
    found: dict = {"content": _content(index)}
    # While the permissions read runs: Bob leaves the drive and Alice shares
    # a file with Dave, right after the drive's members were read.
    drive.after(
        lambda path, params: path.endswith("/files/d1/permissions"),
        lambda: (
            drive.leave("d1", f"p-{BOB}"),
            drive.share("a3", type="user", emailAddress=DAVE),
        ),
    )
    found["permissions"] = _permissions(index)
    # While members runs: Carol leaves a group once the groups were listed.
    drive.after(
        lambda path, params: path.endswith("/directory/v1/groups"),
        lambda: drive.group("ops@example.com", ("eng@example.com", "GROUP")),
    )
    # Members in order, part by part; the snapshot ID and cursor hold a time.
    found["members"] = [
        [
            [[u.id, u.active] for u in part.users],
            [[g.id, list(g.members)] for g in part.groups],
            part.part,
            part.last,
        ]
        for part in index.run("members", "sync", owners=[])
    ]
    # While the listing runs: a file moves from Alice to Bob once Alice's
    # feed was listed.
    drive.after(as_(ALICE), lambda: drive.move("a5", owner=BOB, parent=f"root-{BOB}"))
    # Listing parts in order; their cursor holds a time.
    found["listing"] = [
        [list(part.root_ids), part.last, part.complete]
        for part in index.run("reconcile", "sync", owners=[])
    ]
    # Between passes: a share is withdrawn, a member joins, a file is edited.
    drive.unshare("a1", f"p-{CAROL}")
    drive.join("d2", type="user", emailAddress=DAVE)
    drive.put("o2", b"Open 2, edited.")
    found["permissions_after"] = _permissions(index)
    found["content_after"] = _content(index)
    if os.environ.get("FYRR_UPDATE_GOLDEN"):
        GOLDEN.write_text(json.dumps(found, indent=1) + "\n")
    assert json.loads(GOLDEN.read_text()) == found
