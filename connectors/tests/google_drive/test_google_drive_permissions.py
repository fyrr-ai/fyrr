"""`permissions = "sync"`: the mapping, the permission stream and
the membership snapshot (block B)."""

from dataclasses import replace
from pathlib import Path

import pytest
from conftest import ALICE, BOB, SETTINGS, Index, pptx
from fake_drive import ADMIN, FOLDER, SLIDES, FakeDrive

from fyrr_connectors import EmailVerification, SourceGroup, SourceUser, testkit
from fyrr_connectors.google_drive import permissions
from fyrr_connectors.google_drive.client import ApiError
from fyrr_connectors.google_drive.permissions import (
    elsewhere,
    principals,
    reader,
    readers,
    revision,
)
from fyrr_connectors.validate import ContractViolation

GOLDEN = Path(__file__).parent / "golden"
CAROL = "carol@example.com"
UNREAD = "fyrr:require-proof:v1"


def _p(kind: str, principal: str | None = None, **more: object) -> dict:
    key = "domain" if kind == "domain" else "emailAddress"
    return {"id": f"p-{principal or kind}", "type": kind, "role": "reader", key: principal} | more


@pytest.mark.parametrize(
    ("permission", "token"),
    [
        (_p("user", "Alice@Example.com", role="owner"), "usr:alice@example.com"),
        *[(_p("user", BOB, role=r), f"usr:{BOB}") for r in ("writer", "commenter", "reader")],
        (
            _p("user", "partner@elsewhere.example", role="fileOrganizer"),
            "usr:partner@elsewhere.example",
        ),
        (_p("group", "Eng@Example.com", role="organizer"), "grp:eng@example.com"),
        (_p("domain", "Example.com", allowFileDiscovery=True), "grp:domain:example.com"),
        (_p("domain", "example.com", allowFileDiscovery=False), None),
        (_p("domain", "example.com"), None),
        (_p("anyone", allowFileDiscovery=False), None),
        (_p("anyone", allowFileDiscovery=True), None),
        (_p("user", BOB, deleted=True), None),
        (_p("user", None), None),
        (_p("user", "two words@example.com"), None),
        (_p("user", BOB, view="published"), None),
        (_p("user", BOB, expirationTime="2026-12-31T00:00:00Z"), None),
        (_p("group", "eng@example.com", expirationTime="2026-12-31T00:00:00Z"), None),
        (_p("serviceAccount", "robot@example.com"), None),
    ],
)
def test_each_permission_kind_maps_to_one_token_or_none(
    permission: dict, token: str | None
) -> None:
    assert reader(permission) == token


def test_shared_drive_members_stay_off_the_rows() -> None:
    inherited = [{"inherited": True, "inheritedFrom": "drive-eng"}]
    direct, folder = [{"inherited": False}], [{"inherited": True, "inheritedFrom": "folder"}]
    member = _p("user", ALICE, permissionDetails=inherited)
    team = _p("group", "eng@example.com", permissionDetails=inherited)
    drive = frozenset({member["id"], team["id"]})
    guest = _p("user", CAROL, permissionDetails=direct)
    from_folder = _p("group", "ops@example.com", permissionDetails=folder)

    def mapped(*permissions: dict) -> tuple[list[str], bool]:
        return readers(permissions, drive, "drive-eng")

    assert mapped(member, team, guest, from_folder) == (
        ["grp:ops@example.com", f"usr:{CAROL}"],
        True,
    )
    newcomer = _p("user", BOB, permissionDetails=inherited)
    assert mapped(member, team, newcomer) == ([], True)
    both = _p("user", BOB, permissionDetails=[*inherited, *direct])
    assert mapped(member, team, both) == ([f"usr:{BOB}"], True)
    # Under a limited-access folder a member is missing: no container, and the
    # members still listed are dropped rather than frozen onto the rows.
    assert mapped(member, guest) == ([f"usr:{CAROL}"], False)
    both = _p("user", ALICE, permissionDetails=[*inherited, *direct])
    assert mapped(both, team, guest) == ([f"usr:{ALICE}", f"usr:{CAROL}"], True)
    # Every member is on the file, but one of them by a grant of their own or
    # through a folder: the API does not state that the drive is inherited.
    for other in (direct, folder, [], [{"inherited": True}]):
        granted = _p("group", "eng@example.com", permissionDetails=other)
        tokens, inherits = mapped(member, granted)
        assert not inherits
        assert tokens == (["grp:eng@example.com"] if other in (direct, folder) else [])
    # The members of the drive are unknown: neither they nor a permission of no
    # stated origin reach the rows, and nothing is inherited.
    unstated = _p("user", BOB)
    assert readers([member, unstated, guest, from_folder], frozenset(), "drive-eng") == (
        ["grp:ops@example.com", f"usr:{CAROL}"],
        False,
    )
    assert readers([member, guest]) == ([f"usr:{ALICE}", f"usr:{CAROL}"], False)

    # A file that left the drive has no member of it, or a later page names another drive.
    def of(kind: str, item: str | None) -> dict:
        detail = {"permissionType": kind, "inherited": True, "inheritedFrom": item}
        return _p("user", BOB, permissionDetails=[detail])

    here, through_folder = of("member", "drive-eng"), of("file", "folder")
    assert not elsewhere([guest, here, through_folder, of("member", None)], "drive-eng")
    assert elsewhere([guest, through_folder], "drive-eng")
    assert elsewhere([here, of("member", "drive-ops")], "drive-eng")
    assert revision(["b", "a"], ["d"]) == revision(["a", "b"], ["d"]) != revision(["a", "b"])


def _world(drive: FakeDrive) -> None:
    drive.drive("drive-eng", "Engineering", [ALICE])
    drive.join("drive-eng", type="group", emailAddress="eng@example.com")
    drive.put("doc-plan", b"# Plan\n\nShip it.\n", owner=ALICE, name="Plan")
    drive.share("doc-plan", type="user", emailAddress=BOB, role="writer")
    drive.share("doc-plan", type="group", emailAddress="eng@example.com")
    drive.share("doc-plan", type="domain", domain="example.com", allowFileDiscovery=True)
    drive.share("doc-plan", type="anyone", allowFileDiscovery=False)
    drive.put("doc-private", b"Private.", owner=BOB)
    drive.put("deck-roadmap", pptx([["Roadmap"]]), drive="drive-eng", mime=SLIDES)
    drive.share("deck-roadmap", type="user", emailAddress=CAROL)


def _state(documents: dict) -> dict:
    return {root: (list(d.readers), list(d.containers)) for root, d in documents.items()}


def test_the_stream_matches_the_published_contract_and_golden(drive: FakeDrive) -> None:
    _world(drive)
    result = testkit.run_sync(
        "google-drive", "permissions", settings=SETTINGS, scope={}, permissions="sync"
    )
    testkit.assert_golden(result, GOLDEN / "permissions.json")
    members = testkit.run_sync(
        "google-drive", "members", settings=SETTINGS, scope={}, permissions="sync"
    )
    assert members.documents[-1]["body"]["last"]


def test_content_under_sync_carries_no_readers_and_reads_no_permissions(
    drive: FakeDrive, index: Index
) -> None:
    _world(drive)
    changes = index.sync(permissions="sync")
    assert sorted(changes) == ["deck-roadmap", "doc-plan", "doc-private"]
    for change in changes.values():
        assert change["readers"] == [] and change["containers"] == []
        assert "permission_revision" not in change
    assert not any("permission" in f"{path} {params}".lower() for _, path, params in drive.requests)
    assert index.listing(permissions="sync") == sorted(changes)


def test_grants_and_revokes_arrive_through_the_stream(drive: FakeDrive, index: Index) -> None:
    _world(drive)
    first, _ = index.permissions()
    drive.share("doc-private", type="user", emailAddress=ALICE)
    drive.unshare("doc-plan", f"p-{BOB}")
    drive.put("doc-plan", b"# Plan\n\nEdited, same sharing.\n")
    documents, grants = index.permissions()
    assert _state(documents) == {
        "doc-private": ([f"usr:{ALICE}", f"usr:{BOB}"], []),
        "doc-plan": (["grp:domain:example.com", "grp:eng@example.com", f"usr:{ALICE}"], []),
    }
    assert grants == {}
    assert documents["doc-plan"].permission_revision != first["doc-plan"].permission_revision


def test_shared_drive_membership_changes_without_any_file_change(
    drive: FakeDrive, index: Index
) -> None:
    _world(drive)
    drive.put("doc-open", b"Open.", drive="drive-eng")
    drive.after(
        lambda path, _: path.endswith("/files/drive-eng/permissions"),
        lambda: drive.join("drive-eng", type="user", emailAddress=BOB),
    )
    documents, grants = index.permissions()
    assert f"usr:{BOB}" not in grants["drive-eng"].readers
    assert _state(documents)["doc-open"] == ([], ["drive-eng"])
    documents, grants = index.permissions()
    assert documents == {}
    assert list(grants["drive-eng"].readers) == [
        "grp:eng@example.com",
        f"usr:{ALICE}",
        f"usr:{BOB}",
    ]
    drive.leave("drive-eng", f"p-{BOB}")
    documents, grants = index.permissions()
    assert documents == {}
    assert list(grants["drive-eng"].readers) == ["grp:eng@example.com", f"usr:{ALICE}"]
    assert index.permissions() == ({}, {}), "an unchanged drive is not handed over again"
    # Removing the last scoped member drops the drive from discovery; its grant must still revoke.
    drive.leave("drive-eng", f"p-{ALICE}")
    documents, grants = index.permissions()
    assert documents == {}
    assert "drive-eng" in grants and list(grants["drive-eng"].readers) == []
    assert index.permissions() == ({}, {}), "a revoked drive is not handed over twice"
    # Re-entering discovery re-emits the drive grant.
    drive.join("drive-eng", type="user", emailAddress=ALICE)
    documents, grants = index.permissions()
    assert list(grants["drive-eng"].readers) == ["grp:eng@example.com", f"usr:{ALICE}"]
    # A reset cursor reads everything again.
    index.permission_cursor = None
    documents, grants = index.permissions()
    assert (
        sorted(documents) == ["deck-roadmap", "doc-open", "doc-plan", "doc-private"]
        and "drive-eng" in grants
    )


def test_drive_settings_apply_to_unchanged_files_and_moves(drive: FakeDrive, index: Index) -> None:
    for name in ("a", "b"):
        drive.drive(name, name, [ALICE])
    drive.put("folder", drive="a", mime=FOLDER)
    drive.share("folder", type="group", emailAddress="team@example.com")
    drive.put("doc", b"Body", drive="a", parent="folder")
    drive.share("doc", type="user", emailAddress=BOB)
    open_file = (["grp:team@example.com", f"usr:{BOB}"], ["a"])
    assert _state(index.permissions()[0]) == {"doc": open_file}

    settings = drive.drives["a"]["restrictions"]
    settings["driveMembersOnly"] = True
    drive.logs["a"].append("a")
    assert _state(index.permissions()[0]) == {"doc": ([], ["a"])}
    drive.requests.clear()
    assert index.permissions() == ({}, {})
    assert not any(path.endswith(("/files", "/doc/permissions")) for path in drive.paths())
    settings["driveMembersOnly"] = False
    assert _state(index.permissions()[0]) == {"doc": open_file}

    del drive.drives["b"]["restrictions"]
    drive.move("doc", drive="b", parent="b")
    assert _state(index.permissions()[0]) == {"doc": ([], ["b"])}
    for value in (None, 0, "false"):
        drive.drives["b"]["restrictions"] = {"domainUsersOnly": False, "driveMembersOnly": value}
        drive.touch("doc")
        assert _state(index.permissions()[0]) == {"doc": ([], ["b"])}
    drive.move("doc", drive="a", parent="a")
    assert _state(index.permissions()[0]) == {"doc": ([f"usr:{BOB}"], ["a"])}


def test_domain_settings_use_the_drives_organization_and_directory(
    drive: FakeDrive, index: Index
) -> None:
    team, external = "team@example.com", "guest@other.example"
    drive.group(team, (BOB, "USER"))
    drive.group("other@example.com")
    drive.page_size = 1
    for name in ("local", "remote"):
        drive.drive(name, name, [ALICE, ADMIN], foreign=name == "remote")
        drive.join(name, type="user", emailAddress=external)
        drive.join(name, type="group", emailAddress=team)
        drive.put(name + "-doc", b"Body", drive=name)
        drive.share(name + "-doc", type="user", emailAddress=external)
        drive.share(name + "-doc", type="user", emailAddress=BOB)
        drive.share(name + "-doc", type="group", emailAddress=team)
        drive.share(name + "-doc", type="group", emailAddress="outside@example.com")
        for domain in ("other.example", "example.com"):
            drive.share(name + "-doc", type="domain", domain=domain, allowFileDiscovery=True)
        drive.drives[name]["restrictions"]["domainUsersOnly"] = True

    def sync():
        drive.requests.clear()
        result = index.permissions(owners=[ALICE], my_drive=False)
        assert (
            sum(path.endswith("/drives") and user == ADMIN for user, path, _ in drive.requests) == 1
        )
        assert drive.paths().count("/admin/directory/v1/groups") == 2
        assert not any(path.endswith("/members") for path in drive.paths())
        return result

    docs, grants = sync()
    local = ["grp:domain:example.com", f"grp:{team}", f"usr:{BOB}"]
    assert _state(docs) == {"local-doc": (local, ["local"]), "remote-doc": ([], [])}
    assert list(grants["local"].readers) == [f"grp:{team}", f"usr:{ALICE}"]
    assert not grants["remote"].readers
    assert sync() == ({}, {})
    drive.user(BOB, suspended=True)
    del drive.groups[team]
    drive.group("third@example.com")
    docs, grants = sync()
    assert _state(docs)["local-doc"] == (["grp:domain:example.com"], ["local"])
    assert grants["local"].readers == [f"usr:{ALICE}"]
    drive.user(BOB)
    del drive.groups["third@example.com"]
    drive.group(team, (BOB, "USER"))
    assert _state(sync()[0])["local-doc"] == (local, ["local"])
    drive.drives["local"]["restrictions"]["driveMembersOnly"] = True
    assert _state(sync()[0])["local-doc"] == ([], ["local"])


def test_optional_directory_reads_recover_without_a_file_edit(
    drive: FakeDrive, index: Index
) -> None:
    team = "team@example.com"
    drive.group(team, (BOB, "USER"))
    drive.group("next@example.com")
    drive.page_size = 1
    for name in ("a", "b"):
        drive.drive(name, name, [ALICE])
        drive.drives[name]["restrictions"] = {"driveMembersOnly": False}
        drive.put("doc-" + name, b"Body", drive=name)
        drive.share("doc-" + name, type="group", emailAddress=team)
    drive.put("mine", b"Body", owner=ALICE, shared_with=(BOB,))
    first, _ = index.permissions()
    assert first["doc-a"].readers == [f"grp:{team}"]
    drive.unshare("mine", f"p-{BOB}")
    for path in ("/groups", "/drives"):
        drive.requests.clear()
        drive.fail(
            lambda name, params, path=path: (
                name.endswith(path) and "pageToken" in params and drive.requests[-1][0] == ADMIN
            ),
            403,
            "forbidden",
        )
        docs, _ = index.permissions()
        if path == "/groups":
            assert docs["mine"].readers == [f"usr:{ALICE}"]
        for name in ("doc-a", "doc-b"):
            assert not docs[name].readers
            if path == "/drives":
                assert not docs[name].containers
                assert docs[name].permission_revision == UNREAD
        assert sum(name.endswith(path) and user == ADMIN for user, name, _ in drive.requests) == 2
        recovered, _ = index.permissions()
        assert _state(recovered) == {
            name: ([f"grp:{team}"], [name[-1]]) for name in ("doc-a", "doc-b")
        }


def test_a_changed_folder_rereads_the_files_beneath_it(drive: FakeDrive, index: Index) -> None:
    drive.put("folder", owner=ALICE, mime=FOLDER)
    drive.put("sub", owner=ALICE, mime=FOLDER, parent="folder")
    drive.put("doc-deep", b"Deep.", owner=ALICE, parent="sub")
    drive.put("doc-else", b"Elsewhere.", owner=ALICE)
    index.permissions()
    requests = len(drive.logs[ALICE])
    drive.share("folder", type="user", emailAddress=BOB)
    assert drive.logs[ALICE][requests:] == ["folder"], "the file has no change entry of its own"
    documents, _ = index.permissions()
    assert _state(documents) == {"doc-deep": ([f"usr:{ALICE}", f"usr:{BOB}"], [])}
    drive.unshare("folder", f"p-{BOB}")
    documents, _ = index.permissions()
    assert _state(documents) == {"doc-deep": ([f"usr:{ALICE}"], [])}


def test_a_limited_access_folder_never_inherits_the_drive(drive: FakeDrive, index: Index) -> None:
    drive.drive("drive-eng", "Engineering", [ALICE])
    drive.join("drive-eng", type="user", emailAddress=BOB)
    drive.put("vault", drive="drive-eng", mime=FOLDER)
    drive.files["vault"]["limited"] = True
    drive.put("doc-secret", b"Secret.", drive="drive-eng", parent="vault")
    drive.share("doc-secret", type="user", emailAddress=CAROL)
    drive.put("doc-open", b"Open.", drive="drive-eng")
    documents, grants = index.permissions()
    assert _state(documents) == {
        "doc-secret": ([f"usr:{CAROL}"], []),
        "doc-open": ([], ["drive-eng"]),
    }
    assert list(grants["drive-eng"].readers) == [f"usr:{ALICE}", f"usr:{BOB}"]

    drive.drives["drive-eng"]["restrictions"]["driveMembersOnly"] = True
    team = "team@example.com"
    drive.join("drive-eng", type="group", emailAddress=team)
    drive.join("drive-eng", type="user", emailAddress=CAROL, expirationTime="2030-01-01")
    drive.share("vault", type="group", emailAddress=team)
    drive.share("doc-secret", type="user", emailAddress=BOB)
    documents, _ = index.permissions()
    assert _state(documents)["doc-secret"] == ([f"grp:{team}", f"usr:{BOB}"], [])
    drive.leave("drive-eng", f"p-{BOB}")
    drive.leave("drive-eng", f"p-{team}")
    documents, _ = index.permissions()
    assert _state(documents)["doc-secret"] == ([], [])
    assert documents["doc-secret"].permission_revision == revision([])

    # The same group is on the drive and the folder across two snapshots.
    drive.group(team, (BOB, "USER"))
    drive.drives["drive-eng"]["restrictions"]["domainUsersOnly"] = True
    drive.join("drive-eng", type="group", emailAddress=team)
    drive.page_size = 100
    index.permissions()
    drive.touch("doc-secret")
    drive.after(
        lambda path, _: path.endswith("/drive-eng/permissions"),
        lambda: drive.leave("drive-eng", f"p-{team}"),
    )
    documents, _ = index.permissions()
    assert _state(documents)["doc-secret"] == ([], [])
    assert documents["doc-secret"].permission_revision == UNREAD
    drive.join("drive-eng", type="group", emailAddress=team)
    documents, _ = index.permissions()
    assert _state(documents)["doc-secret"] == ([f"grp:{team}"], [])
    assert index.permissions() == ({}, {})


def test_explicit_grants_to_every_member_are_not_drive_inheritance(
    drive: FakeDrive, index: Index
) -> None:
    """Under a limited-access folder the file shows every drive member, the
    manager by inheritance and Bob by a grant of his own: that is not the
    drive's membership, so a member who joins later must not be admitted."""
    drive.drive("drive-eng", "Engineering", [ALICE])
    drive.join("drive-eng", type="user", emailAddress=BOB)
    drive.put("vault", drive="drive-eng", mime=FOLDER)
    drive.files["vault"]["limited"] = True
    drive.put("doc-secret", b"Secret.", drive="drive-eng", parent="vault")
    drive.share("doc-secret", type="user", emailAddress=BOB)
    documents, _ = index.permissions()
    assert _state(documents) == {"doc-secret": ([f"usr:{BOB}"], [])}
    drive.join("drive-eng", type="user", emailAddress=CAROL)
    drive.put("doc-secret", b"Secret, edited.")
    documents, grants = index.permissions()
    assert _state(documents) in ({}, {"doc-secret": ([f"usr:{BOB}"], [])})
    assert f"usr:{CAROL}" in grants["drive-eng"].readers


def test_inheritance_disabled_above_the_file_refuses_the_container(
    drive: FakeDrive, index: Index
) -> None:
    """Every member is a manager, so the file under the limited-access folder
    still shows them all as inherited from the drive. A reader who joins the
    drive later cannot open it: no container."""
    drive.drive("drive-eng", "Engineering", [ALICE, BOB])
    drive.put("vault", drive="drive-eng", mime=FOLDER)
    drive.files["vault"]["limited"] = True
    drive.put("deep", drive="drive-eng", mime=FOLDER, parent="vault")
    drive.put("doc-secret", b"Secret.", drive="drive-eng", parent="deep")
    drive.put("doc-open", b"Open.", drive="drive-eng")
    documents, _ = index.permissions()
    assert _state(documents) == {"doc-secret": ([], []), "doc-open": ([], ["drive-eng"])}


def test_an_unreadable_ancestor_refuses_the_container(drive: FakeDrive, index: Index) -> None:
    drive.drive("drive-eng", "Engineering", [ALICE])
    drive.put("box", drive="drive-eng", mime=FOLDER)
    drive.put("doc-boxed", b"Boxed.", drive="drive-eng", parent="box")
    drive.fail(lambda path, _: path.endswith("/files/box"), 404, "notFound", times=99)
    documents, _ = index.permissions()
    assert _state(documents) == {"doc-boxed": ([], [])}


def _role(drive: FakeDrive, user: str, role: str) -> None:
    drive.leave("drive-eng", f"p-{user}")
    drive.join("drive-eng", role, type="user", emailAddress=user)


def test_an_editor_is_asked_who_may_read_a_shared_drives_files(
    drive: FakeDrive, index: Index
) -> None:
    """A viewer may not list a file's permissions. Alice, first by address, is
    one: Bob is asked while he can edit the drive."""
    drive.drive("drive-eng", "Engineering", [BOB])
    drive.join("drive-eng", type="user", emailAddress=ALICE)
    for name in ("doc", "quiet"):
        drive.put(name, b"Body.", drive="drive-eng")
        drive.share(name, type="user", emailAddress=CAROL)
    drive.put("private", b"Private.", owner=ALICE, shared_with=(BOB,))
    shared = ([f"usr:{CAROL}"], ["drive-eng"])
    documents, _ = index.permissions()
    assert _state(documents) == {
        "doc": shared,
        "quiet": shared,
        "private": ([f"usr:{ALICE}", f"usr:{BOB}"], []),
    }

    # The last editor becomes a viewer: a file that changes is hidden until its
    # readers are known, and the revocations of the pass land.
    _role(drive, BOB, "commenter")
    drive.touch("doc")
    drive.unshare("private", f"p-{BOB}")
    documents, grants = index.permissions()
    assert _state(documents) == {"doc": ([], []), "private": ([f"usr:{ALICE}"], [])}
    assert documents["doc"].permission_revision == UNREAD
    assert grants == {}
    assert index.permissions() == ({}, {}), "nobody else can tell: it is not asked for again"
    # An editor comes back. No file reports it: the drive is listed again.
    _role(drive, BOB, "writer")
    documents, _ = index.permissions()
    assert _state(documents) == {"doc": shared, "quiet": shared}
    drive.requests.clear()
    assert index.permissions() == ({}, {})
    read = {user for user, _, params in drive.requests if params.get("driveId") == "drive-eng"}
    assert read == {ALICE}, "what changed is read as the first user"

    # Bob loses the role, or leaves, right after the changes were read. Another
    # may be asked in the next pass, so this one hides nothing: it fails.
    for role, change in (
        ("organizer", lambda: _role(drive, BOB, "reader")),
        ("writer", lambda: _role(drive, BOB, "reader")),
        ("writer", lambda: drive.leave("drive-eng", f"p-{BOB}")),
    ):
        _role(drive, BOB, role)
        index.permissions()
        drive.touch("doc")
        drive.after(lambda path, params: path.endswith("/changes") and "driveId" in params, change)
        with pytest.raises(ApiError, match=r"drive_api_40[34]_"):
            index.permissions()
    # Nor does it take a refusal for another reason as said of the file.
    _role(drive, BOB, "writer")
    drive.fail(lambda path, _: path.endswith("doc/permissions"), 403, "forbidden")
    with pytest.raises(ApiError, match="drive_api_403_forbidden"):
        index.permissions()
    documents, _ = index.permissions()
    assert _state(documents) == {"doc": shared}


def test_a_folder_with_limited_access_is_told_by_who_can_edit_it(
    drive: FakeDrive, index: Index
) -> None:
    """It is open to the managers of the drive and to those it is shared with:
    Alice, who views the drive, but not Bob, who edits it."""

    def asked() -> list[tuple[str, str]]:
        """Whose permission list was asked for as whom, in this order."""
        lists = [(path, user) for user, path, _ in drive.requests if "/permissions" in path]
        drive.requests.clear()
        return [(path.split("/")[-2], user) for path, user in dict.fromkeys(lists) if user != ADMIN]

    drive.page_size = 1
    drive.drive("drive-eng", "Engineering", [])
    drive.join("drive-eng", type="user", emailAddress=ALICE)
    drive.join("drive-eng", "writer", type="user", emailAddress=BOB)
    drive.put("vault", drive="drive-eng", mime=FOLDER)
    drive.files["vault"]["limited"] = True
    drive.share("vault", type="user", emailAddress=ALICE, role="writer")
    drive.put("secret", b"Body.", drive="drive-eng", parent="vault")
    drive.share("secret", type="user", emailAddress=CAROL)
    scope = {"my_drive": False, "shared_with_me": False}
    documents, _ = index.permissions(**scope)
    assert _state(documents) == {"secret": ([f"usr:{ALICE}", f"usr:{CAROL}"], [])}
    assert asked() == [("secret", ALICE)]
    drive.unshare("secret", f"p-{CAROL}")
    documents, _ = index.permissions(**scope)
    assert _state(documents) == {"secret": ([f"usr:{ALICE}"], [])}

    # Both may only view it from now on: nobody in scope can tell its readers.
    drive.unshare("vault", f"p-{ALICE}")
    for user in (ALICE, BOB):
        drive.share("vault", type="user", emailAddress=user)
    documents, _ = index.permissions(**scope)
    assert _state(documents) == {"secret": ([], [])}
    assert index.permissions(**scope) == ({}, {})
    # A manager can.
    _role(drive, BOB, "organizer")
    documents, _ = index.permissions(**scope)
    viewers = ([f"usr:{ALICE}", f"usr:{BOB}"], [])
    assert _state(documents) == {"secret": viewers}
    assert index.permissions(**scope) == ({}, {})

    # Alice, who reads the drive, is asked until she is refused, in every pass again.
    drive.touch("secret")
    drive.put("open", b"Body.", drive="drive-eng")
    asked()
    documents, _ = index.permissions(**scope)
    assert _state(documents) == {"open": ([], ["drive-eng"]), "secret": viewers}
    assert asked() == [("secret", ALICE), ("secret", BOB), ("open", BOB)]
    drive.touch("open")
    index.permissions(**scope)
    assert asked() == [("open", ALICE), ("open", BOB)]


def test_another_organizations_drive_has_no_members(drive: FakeDrive, index: Index) -> None:
    """Its members are for its own administrator to read. It hides itself
    and leaves the other drives' revocations alone."""
    drive.drive("drive-eng", "Engineering", [ALICE, BOB])
    for name in ("drive-partner", "drive-supplier"):
        drive.drive(name, name, ["boss@partner.example", BOB], foreign=name == "drive-supplier")
    drive.put("doc", b"Body.", drive="drive-partner")
    drive.share("doc", type="user", emailAddress=CAROL)
    drive.put("quiet", b"Body.", drive="drive-partner")
    documents, grants = index.permissions()
    here = {
        "doc": ([f"usr:{CAROL}"], ["drive-partner"]),
        "quiet": ([], ["drive-partner"]),
    }
    assert _state(documents) == here
    members = [f"usr:{BOB}", "usr:boss@partner.example"]
    assert {drive_id: list(grant.readers) for drive_id, grant in grants.items()} == {
        "drive-eng": [f"usr:{ALICE}", f"usr:{BOB}"],
        "drive-partner": members,
        "drive-supplier": [],
    }

    drive.drives["drive-partner"]["foreign"] = True
    drive.touch("doc")
    drive.touch("quiet")
    drive.leave("drive-eng", f"p-{ALICE}")
    drive.requests.clear()
    documents, grants = index.permissions()
    assert _state(documents) == {"doc": ([f"usr:{CAROL}"], []), "quiet": ([], [])}
    unknown = {name for name in here if documents[name].permission_revision == UNREAD}
    assert unknown == {"quiet"}, "its text waits for the members"
    assert {drive_id: list(grant.readers) for drive_id, grant in grants.items()} == {
        "drive-eng": [f"usr:{BOB}"],
        "drive-partner": [],
    }
    asked = [path for user, path, _ in drive.requests if user == ADMIN and "/drive/" in path]
    names = ("drive-eng", "drive-partner", "drive-supplier")
    assert sorted(asked) == [
        "/drive/v3/drives",
        *(f"/drive/v3/files/{name}/permissions" for name in names),
    ]
    assert index.permissions() == ({}, {})

    drive.drives["drive-partner"]["foreign"] = False
    documents, grants = index.permissions()
    assert _state(documents) == here
    assert list(grants["drive-partner"].readers) == members

    # In the middle of a pass a refusal of the members does not hide what they read.
    drive.drives["drive-supplier"]["foreign"] = False

    def refuse() -> None:
        drive.leave("drive-partner", "p-boss@partner.example")
        drive.drives["drive-partner"]["foreign"] = True

    drive.touch("doc")
    drive.after(
        lambda path, params: path.endswith("/changes") and "driveId" in params,
        refuse,
    )
    with pytest.raises(ApiError, match="drive_api_404_"):
        index.permissions()


def test_long_and_cut_permission_lists_are_read_to_the_end(drive: FakeDrive, index: Index) -> None:
    drive.drive("drive-eng", "Engineering", [ALICE])
    drive.put("deck", pptx([["x"]]), drive="drive-eng", mime=SLIDES)
    drive.put("doc", b"x", owner=ALICE)
    guests = [f"guest{number}@example.com" for number in range(5)]
    for guest in guests:
        drive.share("deck", type="user", emailAddress=guest)
        drive.share("doc", type="user", emailAddress=guest)
    drive.inline_permissions = 3
    documents, _ = index.permissions()
    assert list(documents["deck"].readers) == [f"usr:{guest}" for guest in guests]
    assert list(documents["doc"].readers) == sorted(f"usr:{user}" for user in [ALICE, *guests])
    assert "/drive/v3/files/doc/permissions" in drive.paths(), "a cut inline list is listed in full"


@pytest.mark.parametrize(
    ("failing", "status", "reason"),
    [
        (lambda path, params: path.endswith("drive-eng/permissions"), 500, ""),
        (
            lambda path, params: path.endswith("drive-eng/permissions"),
            403,
            "insufficientFilePermissions",
        ),
        (
            lambda path, params: path.endswith("deck-roadmap/permissions"),
            403,
            "insufficientFilePermissions",
        ),
        # A file in a user's own Drive: its owner may always read the list.
        (
            lambda path, params: path.endswith("doc-plan/permissions"),
            403,
            "insufficientFilePermissions",
        ),
        # The administrator lost the privilege: refused for every drive.
        (lambda path, params: "useDomainAdminAccess" in params, 403, "forbidden"),
        (lambda path, params: path.endswith("deck-roadmap/permissions"), 429, "rateLimitExceeded"),
        (
            lambda path, params: (
                path.endswith("deck-roadmap/permissions") and "pageToken" in params
            ),
            500,
            "",
        ),
        (lambda path, params: path.endswith("/users"), 503, ""),
    ],
)
def test_a_failed_or_partial_permission_read_yields_nothing_from_it(
    drive: FakeDrive, index: Index, failing, status: int, reason: str
) -> None:
    _world(drive)
    for number in range(3):
        drive.share("deck-roadmap", type="user", emailAddress=f"guest{number}@example.com")
    drive.inline_permissions = 1
    drive.fail(failing, status, reason, times=99)
    documents: dict = {}
    with pytest.raises(ApiError):
        for batch in index.run("permissions", "sync"):
            documents.update({document.root_id: document for document in batch.documents})
            index.permission_cursor = batch.cursor
    assert "deck-roadmap" not in documents
    drive._faults.clear()
    documents, _ = index.permissions()
    assert len(documents["deck-roadmap"].readers) == 4, "the next run reads it in full"


def test_a_file_that_vanished_is_skipped_not_a_failure(drive: FakeDrive, index: Index) -> None:
    _world(drive)
    drive.fail(lambda path, _: path.endswith("deck-roadmap/permissions"), 404, "notFound")
    documents, _ = index.permissions()
    assert sorted(documents) == ["doc-plan", "doc-private"]


def test_only_active_directory_users_are_read(drive: FakeDrive, index: Index) -> None:
    _world(drive)
    drive.user("dana@example.com", suspended=True)
    drive.user("erin@example.com", archived=True)
    drive.put("doc-dana", b"Suspended owner.", owner="dana@example.com")
    assert sorted(index.sync(permissions="sync", owners=[])) == [
        "deck-roadmap",
        "doc-plan",
        "doc-private",
    ]
    subjects = {subject for subject, _, _ in drive.requests}
    assert subjects == {ADMIN, ALICE, BOB}
    assert sorted(Index().sync(permissions="sync", owners=[BOB, "dana@example.com"])) == [
        "doc-private"
    ]


def test_the_membership_snapshot_holds_users_groups_and_domains(
    drive: FakeDrive, index: Index
) -> None:
    drive.user("dana@example.com", suspended=True)
    drive.user("frank@other.example")
    drive.group(
        "eng@example.com",
        (ALICE, "USER"),
        ("leads@example.com", "GROUP"),
        ("x@out.example", "USER"),
    )
    drive.group("leads@example.com", (BOB, "USER"))
    drive.group("all@example.com", ("", "CUSTOMER"))
    index.limits = {**index.limits, "max_rows": 3}
    parts = list(index.run("members", "sync"))
    assert [part.last for part in parts] == [False, False, True]
    assert len({part.snapshot_id for part in parts}) == 1 and [p.part for p in parts] == [0, 1, 2]
    users = [user for part in parts for user in part.users]
    groups = {group.id: list(group.members) for part in parts for group in part.groups}
    assert [(user.id, user.active) for user in users] == [
        (ALICE, True),
        (BOB, True),
        ("dana@example.com", False),
        ("frank@other.example", True),
    ]
    assert all(user.email_verification is EmailVerification.VERIFIED_CORPORATE for user in users)
    assert groups == {
        "eng@example.com": ["grp:leads@example.com", f"usr:{ALICE}", "usr:x@out.example"],
        "leads@example.com": [f"usr:{BOB}"],
        "all@example.com": ["grp:domain:example.com", "grp:domain:other.example"],
        "domain:example.com": [f"usr:{ALICE}", f"usr:{BOB}"],
        "domain:other.example": ["usr:frank@other.example"],
    }
    for failing in ("/users", "/groups", "/members"):
        drive.fail(lambda path, _, failing=failing: path.endswith(failing), 500, times=99)
        with pytest.raises(ApiError):
            assert not list(index.run("members", "sync")), "no part without a complete read"
        drive._faults.clear()


def test_principals_are_plain_values() -> None:
    users, groups = principals(
        [{"primaryEmail": "A@Example.com"}, {"primaryEmail": None}], {"g@example.com": []}
    )
    assert users == [
        SourceUser(
            id="a@example.com",
            active=True,
            email="a@example.com",
            email_verification=EmailVerification.VERIFIED_CORPORATE,
        )
    ]
    assert groups == [
        SourceGroup(id="g@example.com", members=[]),
        SourceGroup(id="domain:example.com", members=["usr:a@example.com"]),
    ]


def test_a_group_over_the_contract_limit_holds_groups_of_its_members(monkeypatch) -> None:
    monkeypatch.setattr(permissions, "MAX_READERS", 2)
    people = [f"{name}@example.com" for name in "abcde"]
    users = [{"primaryEmail": address} for address in people]
    members = [{"type": "USER", "email": address} for address in people[:3]]
    _, groups = principals(users, {"g@example.com": members, "h@example.com": members[:2]})
    a, b, c, d, e = (f"usr:{address}" for address in people)
    assert {group.id: group.members for group in groups} == {
        "g@example.com": ["grp:g@example.com/0", "grp:g@example.com/1"],
        "g@example.com/0": [a, b],
        "g@example.com/1": [c],
        "h@example.com": [a, b],
        "domain:example.com": [f"grp:domain:example.com/{number}" for number in range(3)],
        "domain:example.com/0": [a, b],
        "domain:example.com/1": [c, d],
        "domain:example.com/2": [e],
    }


@pytest.mark.parametrize(
    "given",
    [
        "\u212aate@example.com",
        "kate@example.com\x7f",
        "\x85kate@example.com",
        "ka\u200bte@example.com",
        "ka\u00adte@example.com",
        "\ufeffkate@example.com",
        "mailto:kate@example.com",
        "kåre@example.com",
        "kate",
        "@example.com",
        "a@b@example.com",
    ],
)
def test_a_directory_address_not_given_plainly_is_no_corporate_evidence(given) -> None:
    """The user stays, under the address the principal form makes of it, but
    with no address as evidence."""
    users, _ = principals([{"primaryEmail": given}, {"primaryEmail": "Ann@Example.com"}], {})
    assert [(u.email, u.email_verification) for u in users] == [
        (None, EmailVerification.UNVERIFIED),
        ("ann@example.com", EmailVerification.VERIFIED_CORPORATE),
    ]


# The writer takes 256 entries per batch: 255 users and their domain group fit
# one part, one user more needs a second.
@pytest.mark.parametrize(("people", "parts"), [(255, 1), (256, 2), (511, 2), (512, 3)])
def test_member_snapshot_splits_at_the_writer_row_bound(
    drive: FakeDrive, people: int, parts: int
) -> None:
    for number in range(people - 2):
        drive.user(f"u{number:03}@example.com")
    result = testkit.run_sync(
        "google-drive",
        "members",
        settings=SETTINGS,
        scope={},
        permissions="sync",
        limits=replace(testkit.DEFAULT_LIMITS, max_bytes=204_800),
    )
    bodies = [document["body"] for document in result.documents]
    assert len(bodies) == parts
    assert [body["part"] for body in bodies] == list(range(parts))
    assert [body["last"] for body in bodies] == [False] * (parts - 1) + [True]
    assert len({body["snapshot_id"] for body in bodies}) == 1
    users = [user["id"] for body in bodies for user in body["users"]]
    assert len(users) == len(set(users)) == people
    assert [group["id"] for body in bodies for group in body["groups"]] == ["domain:example.com"]


# The writer takes 256 entries per batch: 257 changed shared drives need two
# parts of one read, each with the read's durable cursor.
@pytest.mark.parametrize(("drives", "parts"), [(256, 1), (257, 2)])
def test_shared_drive_grants_split_at_the_writer_row_bound(
    drive: FakeDrive, drives: int, parts: int
) -> None:
    drive.page_size = 1000
    for number in range(drives):
        drive.drive(f"drive-{number:03}", f"Drive {number}", [ALICE])
    result = testkit.run_sync(
        "google-drive", "permissions", settings=SETTINGS, scope={}, permissions="sync"
    )
    grants = [document["body"]["container_grants"] for document in result.documents]
    assert [len(part) for part in grants if part] == [256, drives - 256][:parts]
    ids = [grant["container_id"] for part in grants for grant in part]
    assert len(ids) == len(set(ids)) == drives
    ends = {
        doc["cursor"]["end"] for doc, part in zip(result.documents, grants, strict=True) if part
    }
    assert len(ends) == 1


def shared_documents(drive: FakeDrive, documents: int, readers_each: int) -> dict[str, set[str]]:
    """Documents owned by Alice, each shared with readers of its own; the
    readers each document must carry, by root."""
    expected = {}
    for number in range(documents):
        root = f"doc-{number:03}"
        drive.put(root, b"Shared.", owner=ALICE, name=f"Doc {number}")
        addresses = [
            f"reader-{reader_number:02}-of-doc-{number:03}-long-team@example.com"
            for reader_number in range(readers_each)
        ]
        for address in addresses:
            drive.share(root, type="user", emailAddress=address)
        expected[root] = {f"usr:{ALICE}", *(f"usr:{address}" for address in addresses)}
    return expected


def readers_by_root(result: testkit.SyncResult) -> dict[str, set[str]]:
    """The readers each document was sent with; a document sent twice fails."""
    entries = [entry for document in result.documents for entry in document["body"]["documents"]]
    by_root = {entry["root_id"]: set(entry["readers"]) for entry in entries}
    assert len(by_root) == len(entries)
    return by_root


# The documents of a permission read are cut at the negotiated header size as
# well as at the writer's row bound: 160 documents of 25 readers each encode to
# more than a 200 KiB frame, though each fits alone. Each part
# carries whole documents with their own readers and the read's cursor; a small
# read is one part.
@pytest.mark.parametrize(("documents", "parts"), [(160, 2), (4, 1)])
def test_document_permissions_split_at_the_negotiated_frame_size(
    drive: FakeDrive, documents: int, parts: int
) -> None:
    drive.page_size = 1000
    expected = shared_documents(drive, documents, 25)
    limits = replace(testkit.DEFAULT_LIMITS, max_bytes=204_800)
    result = testkit.run_sync(
        "google-drive",
        "permissions",
        settings=SETTINGS,
        scope={},
        permissions="sync",
        limits=limits,
    )
    # The test kit checks every part's header against `limits`.
    assert (
        len([document for document in result.documents if document["body"]["documents"]]) == parts
    )
    assert readers_by_root(result) == expected
    assert len({document["cursor"]["end"] for document in result.documents}) == 1


# A read of several pages is sent in several flushes of at most 256 documents,
# each with the cursor of the pages read so far: every document is sent once,
# with its own readers, and the flushes carry at least three distinct cursors.
def test_document_permissions_of_many_pages_are_sent_once_each(drive: FakeDrive) -> None:
    drive.page_size = 100
    expected = shared_documents(drive, 600, 3)
    result = testkit.run_sync(
        "google-drive", "permissions", settings=SETTINGS, scope={}, permissions="sync"
    )
    assert readers_by_root(result) == expected
    assert len({document["cursor"]["end"] for document in result.documents}) >= 3


def test_a_document_whose_permissions_exceed_a_frame_alone_fails_the_read(
    drive: FakeDrive,
) -> None:
    drive.put("doc-wide", b"Shared.", owner=ALICE, name="Wide")
    for reader_number in range(100):
        drive.share("doc-wide", type="user", emailAddress=f"reader-{reader_number:03}@example.com")
    limits = replace(testkit.DEFAULT_LIMITS, max_bytes=2_048)
    with pytest.raises(ContractViolation, match=r"exceeds limits\.max_bytes alone"):
        testkit.run_sync(
            "google-drive",
            "permissions",
            settings=SETTINGS,
            scope={},
            permissions="sync",
            limits=limits,
        )
