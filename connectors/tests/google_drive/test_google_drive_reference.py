"""What a source hands over across content, permissions, members and the
listing, including changes made while a read runs, against
`golden/reference.json`, which the connector wrote before its per-user
reads ran in parallel (#765)."""

import json
import os
from pathlib import Path

from conftest import ALICE, BOB, Index
from fake_drive import FOLDER, FakeDrive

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


def _permissions(index: Index) -> dict:
    documents, grants = index.permissions(owners=[])
    return {
        "documents": sorted(
            [d.root_id, d.permission_revision, list(d.readers), list(d.containers)]
            for d in documents.values()
        ),
        "grants": sorted([g.container_id, list(g.readers)] for g in grants.values()),
        "cursor": index.permission_cursor,
    }


def test_a_source_hands_over_what_the_reference_holds(drive: FakeDrive, index: Index) -> None:
    _world(drive)
    found: dict = {}
    changes = index.sync(permissions="sync", owners=[])
    found["content"] = sorted([r, c["source_revision"]] for r, c in changes.items())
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
    found["members"] = sorted(
        [g.id, list(g.members)]
        for batch in index.run("members", "sync", owners=[])
        for g in batch.groups
    )
    parts = list(index.run("reconcile", "sync", owners=[]))
    assert parts[-1].complete
    found["listing"] = sorted(root for part in parts for root in part.root_ids)
    # Between passes: a share is withdrawn, a member joins, a file is edited.
    drive.unshare("a1", f"p-{CAROL}")
    drive.join("d2", type="user", emailAddress=DAVE)
    drive.put("o2", b"Open 2, edited.")
    found["permissions_after"] = _permissions(index)
    changes = index.sync(permissions="sync", owners=[])
    found["content_after"] = sorted([r, c["source_revision"]] for r, c in changes.items())
    found["content_cursor"] = index.cursor
    if os.environ.get("FYRR_UPDATE_GOLDEN"):
        GOLDEN.write_text(json.dumps(found, indent=1) + "\n")
    assert json.loads(GOLDEN.read_text()) == found
