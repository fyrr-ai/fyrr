"""Access facts that change while a pass reads them: each pass reads them in
main's order and freshness, so a removal is not delayed, no member becomes a
direct reader, a late refusal still fails the pass, and an acquisition
bound stops a read where it is reached."""

import threading

import pytest
from conftest import ALICE, BOB
from fake_drive import FOLDER

from fyrr_connectors.google_drive.acl import UNREAD
from fyrr_connectors.google_drive.client import ApiError
from fyrr_connectors.google_drive.permissions import revision


def test_an_empty_domain_reconciles(drive, index):
    drive.user(ALICE, suspended=True)
    drive.user(BOB, suspended=True)
    assert index.listing(permissions="sync", owners=[]) == []


def test_a_folder_limited_after_the_scope_was_read_refuses_the_container(drive, index):
    drive.drive("d", "Drive", [ALICE])
    drive.join("d", type="user", emailAddress=BOB)
    drive.put("top", drive="d", mime=FOLDER)
    drive.put("box", drive="d", parent="top", mime=FOLDER)
    drive.put("doc", b"Body", drive="d", parent="box")
    scope = dict(owners=[ALICE], folders=["top"])
    index.permissions(**scope)
    drive.touch("doc")
    drive.after(
        lambda path, _: path.endswith("/files/doc/permissions"),
        lambda: drive.touch("box", limited=True),
    )
    docs, _ = index.permissions(**scope)
    assert list(docs["doc"].containers) == []


def test_a_member_who_joins_after_a_refresh_is_no_direct_reader(drive, index):
    drive.page_size = 1
    drive.drive("d", "Drive", [ALICE])
    drive.join("d", type="user", emailAddress=BOB)
    drive.put("box", drive="d", mime=FOLDER)
    drive.touch("box", limited=True)
    drive.put("restricted", b"Restricted", drive="d", parent="box")
    drive.put("open", b"Open", drive="d")
    scope = dict(owners=[ALICE])
    index.permissions(**scope)
    drive.touch("restricted")
    drive.touch("open")
    real = drive.handle
    switched = False

    def handle(subject, path, params):
        nonlocal switched
        if not switched and path.endswith("/files/open/permissions"):
            drive.leave("d", f"p-{BOB}")
            drive.join("d", type="user", emailAddress="carol@example.com")
            switched = True
        return real(subject, path, params)

    drive.handle = handle
    docs, _ = index.permissions(**scope)
    assert "usr:carol@example.com" not in docs["open"].readers

    drive.drives["d"]["restrictions"]["driveMembersOnly"] = True
    drive.leave("d", "p-carol@example.com")
    drive.join("d", type="user", emailAddress=BOB)
    index.permissions(**scope)
    drive.touch("open")
    drive.touch("restricted")
    drive.after(
        lambda path, params: path.endswith("/files/d/permissions") and "pageToken" in params,
        lambda: drive.leave("d", f"p-{BOB}"),
    )
    docs, _ = index.permissions(**scope)
    assert not docs["open"].containers and not docs["open"].readers
    assert docs["restricted"].permission_revision == revision([])
    drive.join("d", type="user", emailAddress=BOB)
    pending = str(len(drive.logs["d"]))
    drive.touch("box")
    drive.requests.clear()
    again, _ = index.permissions(**scope)
    assert again["open"].containers == ["d"]
    assert any(
        params["pageToken"] == pending
        for _, path, params in drive.requests
        if path.endswith("/changes") and params.get("driveId") == "d"
    )
    assert docs["open"].permission_revision == UNREAD
    assert index.permissions(**scope) == ({}, {})


@pytest.mark.parametrize("role", ["reader", "writer"])
@pytest.mark.parametrize(
    "home, alice, told, after",
    [
        ("b", None, None, "/changes"),
        # Between two pages of the list.
        ("b", None, None, "/doc/permissions"),
        ("b", "writer", [ALICE, BOB, "carol@example.com"], "/changes"),
        ("b", "reader", [], "/changes"),
        ("restricted", "writer", [], "/changes"),
        # Bob does not know this one.
        ("c", "writer", [ALICE], "/changes"),
        # Nobody manages it: the list of a file in this folder names no drive at all.
        ("box", None, None, "/changes"),
        (None, None, None, "/changes"),
    ],
)
def test_a_file_that_leaves_has_the_readers_its_feeds_user_is_told(
    drive, index, home, alice, told, after, role
):
    """Alice reads drive `a`. Bob, its manager, is asked for the permission lists once she
    is refused one, but he knows the file's new place too, another drive or his own: no
    later pass follows the readers there."""
    drive.page_size = 1
    for name in ("a", "b"):
        drive.drive(name, name, [BOB])
    drive.join("a", role, type="user", emailAddress=ALICE)
    drive.join("b", type="user", emailAddress="carol@example.com")
    drive.drive("c", "c", [])
    if home == "restricted":
        drive.drive(home, home, [BOB])
        drive.drives[home]["restrictions"]["driveMembersOnly"] = True
    to = "c" if home == "box" else home
    if alice:
        drive.join(to, alice, type="user", emailAddress=ALICE)
    drive.put("box", drive="c", mime=FOLDER)
    drive.touch("box", limited=True)
    drive.share("box", type="user", emailAddress=BOB, role="writer")
    for name in ("other", "doc"):
        drive.put(name, b"Body", drive="a")
    scope = dict(owners=[ALICE, BOB], shared_drives=["a"], my_drive=False)
    index.permissions(**scope)
    for name in ("other", "doc"):
        drive.touch(name)

    def leave() -> None:
        drive.move("doc", drive=to, owner=None if home else BOB, parent=home)
        if home is None:
            drive.share("doc", type="user", emailAddress=BOB, role="owner")

    # Each change comes with a page of its own, this file's with the second one.
    now = iter([False, True] if after == "/changes" else [True])
    drive.after(lambda path, _: path.endswith(after) and next(now), leave)
    docs, _ = index.permissions(**scope)
    assert {name: list(doc.readers) for name, doc in docs.items()} == {"other": []} | (
        {} if told is None else {"doc": [f"usr:{user}" for user in told]}
    )


def _delay_first_until_second(drive, first, second, revoke):
    """Hold the read of `first` until `second` was read (or briefly), then
    revoke: in main's order the revoke reaches the later read."""
    second_read = threading.Event()
    real = drive.handle

    def handle(subject, path, params):
        if path.endswith(first):
            second_read.wait(0.7)
            revoke()
        result = real(subject, path, params)
        if path.endswith(second):
            second_read.set()
        return result

    drive.handle = handle


def test_a_drive_member_removed_during_the_read_is_gone_from_its_grant(drive, index):
    drive.drive("a", "A", [ALICE])
    drive.drive("b", "B", [ALICE])
    drive.join("b", type="user", emailAddress=BOB)
    index.permissions()
    _delay_first_until_second(
        drive, "/files/a/permissions", "/files/b/permissions", lambda: drive.leave("b", f"p-{BOB}")
    )
    _, grants = index.permissions()
    assert "b" in grants and f"usr:{BOB}" not in grants["b"].readers


def test_a_group_member_removed_during_the_read_is_gone_from_the_group(drive, index):
    drive.group("a@example.com", (ALICE, "USER"))
    drive.group("b@example.com", (BOB, "USER"))
    _delay_first_until_second(
        drive,
        "/groups/a@example.com/members",
        "/groups/b@example.com/members",
        lambda: drive.group("b@example.com"),
    )
    groups = {g.id: g for batch in index.run("members", "sync") for g in batch.groups}
    assert f"usr:{BOB}" not in groups["b@example.com"].members


def test_a_revocation_while_drives_are_discovered_is_not_skipped(drive, index):
    carol, other = "carol@example.com", "other@example.com"
    drive.user(carol)
    drive.drive("d", "Drive", [carol])
    drive.put("doc", b"Body", drive="d")
    drive.share("doc", type="user", emailAddress=other)
    scope = dict(owners=[], shared_drives=["d"], my_drive=False)
    first, _ = index.permissions(**scope)
    assert f"usr:{other}" in first["doc"].readers
    drive.leave("d", f"p-{carol}")
    drive.unshare("doc", f"p-{other}")
    bob_read = threading.Event()
    real = drive.handle

    def handle(subject, path, params):
        if subject == ALICE and path.endswith("/drives"):
            bob_read.wait(0.7)
            drive.join("d", role="organizer", type="user", emailAddress=BOB)
        result = real(subject, path, params)
        if subject == BOB and path.endswith("/drives"):
            bob_read.set()
        return result

    drive.handle = handle
    docs, _ = index.permissions(**scope)
    assert "doc" in docs and f"usr:{other}" not in docs["doc"].readers


def test_a_large_group_stops_at_the_acquisition_bound(drive, index, monkeypatch):
    from fyrr_connectors.google_drive import bounds

    monkeypatch.setattr(bounds, "MAX_EDGES", 2)
    drive.page_size = 1
    drive.group("g@example.com", *((f"u{i}@example.com", "USER") for i in range(10)))
    with pytest.raises(ValueError, match="google_drive_aggregate_limit"):
        list(index.run("members", "sync"))
    assert sum(path.endswith("/members") for _, path, _ in drive.requests) == 3


def test_a_later_users_refused_drive_list_fails_named_drive_discovery(drive, index):
    owners = [f"u{i}@example.com" for i in range(9)]
    for owner in owners:
        drive.user(owner)
    drive.drive("d", "Drive", owners[:1])
    drive.put("doc", b"Body", drive="d")
    scope = dict(owners=owners, shared_drives=["d"], my_drive=False)
    index.permissions(**scope)
    drive.share("doc", type="user", emailAddress=BOB)
    real = drive.handle

    def handle(subject, path, params):
        if subject == owners[-1] and path.endswith("/drives"):
            return 403, {"error": {"errors": [{"reason": "forbidden"}]}}, None
        return real(subject, path, params)

    drive.handle = handle
    with pytest.raises(ApiError):
        index.permissions(**scope)
