"""The approved permission table, one row and failure mode at a time."""

from dataclasses import replace

import pytest

from fyrr_connectors._http import RetryPolicy
from fyrr_connectors.github.client import ApiError


def grants(index):
    return {
        grant.container_id: grant
        for batch in index.run("permissions")
        for grant in batch.container_grants
    }


@pytest.mark.parametrize(
    "origin",
    [
        "direct",
        "outside",
        "team",
        "nested_team",
        "org_owner",
        "base_read",
        "base_write",
        "base_admin",
    ],
)
def test_effective_readers_are_flat_stable_users(github, index, origin):
    index.mode = "sync"
    github.collaborator(
        1, 7, origin=origin, login="a-login", email="public@example.test", role_name="custom-role"
    )
    grant = grants(index)["github:repo:1"]
    assert grant.readers == ("usr:github.com:7",)
    assert grant.container_kind == "github_repository"
    members = list(index.run("members"))
    users = [user for batch in members for user in batch.users]
    assert [user.id for user in users] == ["github.com:7"]
    assert all(user.email is None and user.email_verification == "unverified" for user in users)
    assert all(not batch.groups for batch in members)


def test_personal_owner_is_proven_by_numeric_metadata(github, index):
    index.mode = "sync"
    github.repos[1]["owner"]["type"] = "User"
    assert grants(index)["github:repo:1"].readers == ("usr:github.com:30",)


def test_base_none_bots_unknown_types_and_no_read_grant_nobody(github, index):
    index.mode = "sync"
    github.collaborator(1, 7, read=False, role_name="admin")
    github.collaborator(1, 8, kind="Bot")
    github.collaborator(1, 9, kind="Unknown")
    assert grants(index)["github:repo:1"].readers == ()
    assert list(index.run("members"))[-1].users == ()


@pytest.mark.parametrize("visibility", ["public", "internal"])
@pytest.mark.parametrize("kind", ["content", "permissions", "members", "reconcile"])
def test_sync_refuses_visibility_floors(github, index, visibility, kind):
    index.mode = "sync"
    github.repos[1]["visibility"] = visibility
    with pytest.raises(ValueError, match="sync_private_only"):
        list(index.run(kind))
    assert not any("collaborators" in path for _, path, _ in github.requests)


@pytest.mark.parametrize("visibility", ["public", "internal", "private"])
def test_fixed_can_read_and_never_runs_authorization_feeds(github, index, visibility):
    github.repos[1]["visibility"] = visibility
    github.topic()
    assert index.sync()
    before = list(github.requests)
    assert list(index.run("permissions")) == []
    assert list(index.run("members")) == []
    assert github.requests == before
    assert not any(
        "collaborators" in path or "/members" in path or "/teams" in path for _, path, _ in before
    )


def test_sync_content_makes_no_permission_statement(github, index):
    index.mode = "sync"
    github.topic()
    index.scope["repositories"][0]["history_depth"] = 1
    github.collaborator(1, 7)
    head = github.branch(1, {"notes.md": "Notes."})
    changes = index.sync()
    # The feed does not name the ID of a pull request that content has not read yet.
    github.topic(kind="pr", number=2)
    assert len(changes) == 3
    assert all(
        change["readers"] == []
        and change["containers"] == []
        and "permission_revision" not in change
        for change in changes.values()
    )
    assert all(
        "readers" not in section for change in changes.values() for section in change["sections"]
    )
    permissions = list(index.run("permissions"))
    documents = [document for batch in permissions for document in batch.documents]
    assert permissions[0].container_grants[0].readers == ("usr:github.com:7",)
    assert {document.root_id for document in documents} == set(changes)
    assert all(
        document.readers == () and document.containers == ("github:repo:1",)
        for document in documents
    )

    github.acls[1].clear()
    assert grants(index)["github:repo:1"].readers == ()
    github.branch(1, {})
    github.collaborator(1, 8)
    bindings = {d.root_id: d.containers for b in index.run("permissions") for d in b.documents}
    assert bindings[f"github:repo:1:commit:{head}"] == ()


def test_login_rename_and_reassignment_never_transfer_user_grant(github, index):
    index.mode = "sync"
    github.collaborator(1, 7, login="old")
    first = grants(index)["github:repo:1"]
    github.acls[1][0]["login"] = "renamed"
    assert grants(index)["github:repo:1"].permission_revision == first.permission_revision
    github.acls[1] = []
    github.collaborator(1, 8, login="old")
    assert grants(index)["github:repo:1"].readers == ("usr:github.com:8",)


def test_later_contradicting_permission_entry_revokes(github, index):
    index.mode = "sync"
    github.collaborator(1, 7)
    github.collaborator(1, 8)
    github.collaborator(1, 7, read=False)
    assert grants(index)["github:repo:1"].readers == ("usr:github.com:8",)


@pytest.mark.parametrize("status", [401, 403, 404, 429, 503])
@pytest.mark.parametrize("kind", ["permissions", "members"])
def test_failed_acl_pass_publishes_no_partial_state(github, index, status, kind):
    index.mode = "sync"
    github.collaborator(1, 7)
    github.repo(2)
    github.branch(2, {})
    index.scope["repositories"].append({"id": 2, "branch": "main"})
    github.fail("/repos/synthetic/repo-2/collaborators", status, times=RetryPolicy.attempts)
    parts = []
    with pytest.raises((ApiError, ValueError)):
        for batch in index.run(kind):
            parts.append(batch)
    assert parts == [], "no batch is yielded before all ACL reads succeed"


def test_malformed_permissions_fail_instead_of_empty_acl_success(github, index):
    index.mode = "sync"
    github.collaborator(1, 7)
    github.acls[1][0]["permissions"] = {"pull": "true"}
    with pytest.raises(ValueError, match="permissions_incomplete"):
        list(index.run("permissions"))


def test_revoked_collaborator_and_removed_repo_get_empty_grant(github, index):
    github.topic()
    index.sync()
    index.mode = "sync"
    github.collaborator(1, 7)
    assert grants(index)["github:repo:1"].readers
    index.scope = {"repositories": [{"pattern": "synthetic/repo-*"}]}
    github.repo(2, visibility="internal")
    github.repos[1]["visibility"] = "public"
    assert grants(index)["github:repo:1"].readers == ()
    assert not index.listing()
    assert list(index.run("members"))[-1].users == ()
    github.repos[1].update(visibility="private", full_name="synthetic/outside")
    assert grants(index)["github:repo:1"].readers == ()
    github.repos[1]["full_name"] = "synthetic/repo-1"
    assert grants(index)["github:repo:1"].readers
    github.acls[1].clear()
    assert grants(index)["github:repo:1"].readers == ()
    github.repos[1]["installed"] = False
    assert grants(index)["github:repo:1"].readers == ()


@pytest.mark.parametrize(
    "target",
    [
        {"name": "synthetic/issues", "prose": False, "code": False},
        {"pattern": "synthetic/iss*", "prose": False, "code": False},
        {"pattern": "synthetic/iss*", "prose": True, "code": False},
        {"id": 1, "branch": "main", "prose": True},
    ],
)
def test_rename_unbinds_and_deletes_files_outside_the_new_rule(github, index, target):
    index.mode = "sync"
    rules = [target] if "id" in target else [{"pattern": "synthetic/repo-*"}, target]
    index.scope = {"repositories": rules}
    github.collaborator(1, 41)
    github.topic()
    github.topic(kind="pr", number=2)
    github.branch(1, {"removed.md": "Removed.", "notes.md": "Notes."})
    before = index.sync()
    assert len(before) == 4
    first = list(index.run("permissions"))
    assert all(d.containers == ("github:repo:1",) for b in first for d in b.documents)

    github.branch(1, {"notes.md": "Notes."})
    github.repos[1]["full_name"] = "synthetic/issues"
    github.collaborator(1, 42)
    batches = list(index.run("permissions", first[-1].cursor))
    assert batches[0].container_grants[0].readers == ("usr:github.com:41", "usr:github.com:42")
    missing = {
        root
        for root, change in before.items()
        if ":file:" in root and (not target["prose"] or change["metadata"]["title"] == "removed.md")
    }
    assert len(missing) == (1 if target["prose"] else 2)
    assert {d.root_id: (d.readers, d.containers) for b in batches for d in b.documents} == {
        root: ((), () if root in missing else ("github:repo:1",)) for root in before
    }
    changes = index.sync()
    assert {root for root, change in changes.items() if change["op"] == "delete"} == missing
    assert set(index.published) == set(before) - missing


@pytest.mark.parametrize("status", [404, 410])
def test_an_issue_found_gone_is_bound_to_nobody(github, index, status):
    """The issue is deleted before its document is. Its number is a pull
    request's in the other repository."""
    github.repo(2)
    github.collaborator(2, 43)
    index.scope = {"repositories": [{"id": 2, "branch": "main"}, {"id": 1, "branch": "main"}]}
    github.branch(2, {})
    for number in (1, 2):
        github.topic(number=number)
    github.topic(kind="pr", number=3)
    github.topic(repo_id=2, kind="pr", number=2)
    kept, gone, unread, other = sorted(index.sync())
    index.mode = "sync"
    index.scope["repositories"][1]["pull_requests"] = False
    github.collaborator(1, 41)
    (before,) = (
        d for batch in index.run("permissions") for d in batch.documents if d.root_id == gone
    )
    del github.topics[1, "issue", 2]
    github.fail("/repos/synthetic/repo-1/issues/2", status, times=1000)
    github.collaborator(1, 42)
    github.requests.clear()
    batches = list(index.run("permissions"))
    asked = [path for _, path, _ in github.requests].count("/repos/synthetic/repo-1/issues/2")
    assert asked == (1 if status == 404 else 2), "what ends an access takes no more than it must"
    readers = {g.container_id: g.readers for batch in batches for g in batch.container_grants}
    documents = {d.root_id: d for batch in batches for d in batch.documents}
    assert {
        root: [*document.readers, *(r for c in document.containers for r in readers[c])]
        for root, document in documents.items()
    } == {
        kept: ["usr:github.com:41", "usr:github.com:42"],
        gone: [],
        unread: [],
        other: ["usr:github.com:43"],
    }
    assert documents[gone].permission_revision != before.permission_revision

    index.scope["repositories"][1].update(issues=False, pull_requests=True)
    assert {
        d.root_id: d.containers
        for batch in index.run("permissions")
        for d in batch.documents
        if d.root_id in (kept, gone, unread)
    } == {kept: (), gone: (), unread: ("github:repo:1",)}

    index.scope = {
        "repositories": [
            {"pattern": "synthetic/repo-*"},
            {"name": "synthetic/handbook", "issues": False, "pull_requests": False},
            {"pattern": "synthetic/files-*", "issues": False, "pull_requests": False},
        ]
    }
    for user, name, issues, pr_containers in [
        (44, "synthetic/repo-1", False, ("github:repo:1",)),
        (45, "synthetic/handbook", True, ()),
        (46, "synthetic/files-1", True, ()),
    ]:
        github.repos[1].update(full_name=name, has_issues=issues)
        github.collaborator(1, user)
        batches = list(index.run("permissions"))
        readers = {g.container_id: g.readers for batch in batches for g in batch.container_grants}
        documents = {d.root_id: d for batch in batches for d in batch.documents}
        assert f"usr:github.com:{user}" in readers["github:repo:1"]
        assert {
            root: (documents[root].readers, documents[root].containers)
            for root in (gone, kept, unread)
        } == {gone: ((), ()), kept: ((), ()), unread: ((), pr_containers)}


def test_who_joins_while_the_documents_are_listed_waits_for_the_next_read(github, index):
    """The issue moves to another repository right after the feed names it. Who joins the
    first one then never could read the issue; who leaves is gone at once."""
    github.topic()
    index.sync()
    index.mode = "sync"
    for user in (41, 43):
        github.collaborator(1, user)

    def move():
        del github.topics[1, "issue", 1]
        github.acls[1].pop()
        github.collaborator(1, 42)

    github.after(lambda method, path, params: path.endswith("/repo-1/issues"), move)
    assert grants(index)["github:repo:1"].readers == ("usr:github.com:41",)
    assert grants(index)["github:repo:1"].readers == ("usr:github.com:41", "usr:github.com:42")


def test_authorization_frames_are_bounded_before_first_yield(github, index):
    index.mode = "sync"
    for user in range(1, 20):
        github.collaborator(1, user)
    index.limits = replace(index.limits, max_bytes=128)
    for kind in ("permissions", "members"):
        stream = index.run(kind)
        with pytest.raises(ValueError, match="batch_limit"):
            next(stream)


def test_later_batches_are_measured_from_the_end_cursor_before_them(github, index):
    from fyrr_connectors.connector import SyncKind
    from fyrr_connectors.runtime import header_bytes

    index.mode = "sync"
    github.topic()
    for user in range(1, 4):
        github.collaborator(1, user)
    index.limits = replace(index.limits, max_rows=1)
    for kind in ("permissions", "members"):
        batches = list(index.run(kind))
        assert len(batches) > 1
        # The limit that every batch passes when measured from the start of the call, though
        # the later ones begin at the end of the batch before them, which is longer.
        sizes = [header_bytes("github", SyncKind(kind), None, batch) for batch in batches]
        starts = [None, *(batch.cursor for batch in batches[:-1])]
        exact = [
            header_bytes("github", SyncKind(kind), start, batch)
            for start, batch in zip(starts, batches, strict=True)
        ]
        assert max(exact) > max(sizes)
        index.limits = replace(index.limits, max_bytes=max(sizes))
        with pytest.raises(ValueError, match="batch_limit"):
            next(index.run(kind))
        index.limits = replace(index.limits, max_bytes=max(exact))
        assert len(list(index.run(kind))) == len(batches)


def test_review_with_invalid_submitted_time_is_not_publication_evidence(github, index):
    github.topic(kind="pr")
    review = github.comment(kind="pr", state="APPROVED", body="Unproven review.")
    review["submitted_at"] = True
    with pytest.raises(ValueError, match="review_invalid"):
        index.sync()


def test_boolean_inline_review_reference_cannot_inherit_submitted_status(github, index):
    github.topic(kind="pr")
    github.comment(kind="pr", state="APPROVED")
    github.comment(kind="pr", review_id=True, body="Unproven inline.")
    with pytest.raises(ValueError, match="review_invalid"):
        index.sync()


def test_permission_and_member_contract_goldens(github, index, monkeypatch):
    from pathlib import Path

    from fyrr_connectors import testkit
    from fyrr_connectors.github import connector
    from fyrr_connectors.github.connector import GitHub
    from fyrr_connectors.provider import provider_info

    monkeypatch.setattr(connector.time, "time_ns", lambda: 123)
    github.topic()
    github.collaborator(1, 7, email="unverified@example.test")
    info = provider_info(name="github", connector=GitHub, min_sdk_version="0.1.0")
    for kind in ("permissions", "members"):
        result = testkit.run_sync(
            info, kind, permissions="sync", settings=index.settings, scope=index.scope
        )
        testkit.assert_golden(result, Path(__file__).parent / f"golden/{kind}.json")


def _after_first_page(github, change):
    github.after(
        lambda method, path, params: (
            path.endswith("/collaborators") and str(params.get("page")) == "1"
        ),
        change,
    )


def test_a_collaborator_list_that_changes_while_paged_is_read_again(github, index):
    # Pages of two. Removing 7 after the first page moves 9 onto it: a read of
    # the shifted pages keeps 7 and never sees 9.
    index.mode = "sync"
    for user in (7, 8, 9, 10):
        github.collaborator(1, user)

    def remove():
        github.acls[1][:] = [entry for entry in github.acls[1] if entry["id"] != 7]

    _after_first_page(github, remove)
    assert grants(index)["github:repo:1"].readers == (
        "usr:github.com:8",
        "usr:github.com:9",
        "usr:github.com:10",
    )


def test_a_collaborator_list_that_changes_after_the_listing_has_four_reads(github, index):
    """One leaves while the documents are listed, and one during each of three reads."""
    index.mode = "sync"
    for user in range(7, 13):
        github.collaborator(1, user)

    def leave():
        github.acls[1].pop()
        if len(github.acls[1]) > 2:
            _after_first_page(github, leave)

    github.after(lambda method, path, params: path.endswith("/repo-1/issues"), leave)
    assert grants(index)["github:repo:1"].readers == ("usr:github.com:7", "usr:github.com:8")


def test_a_collaborator_list_that_never_holds_fails_the_read(github, index):
    index.mode = "sync"
    for user in (7, 8, 9):
        github.collaborator(1, user)

    def toggle():
        ids = [entry["id"] for entry in github.acls[1]]
        if 6 in ids:
            github.acls[1][:] = [entry for entry in github.acls[1] if entry["id"] != 6]
        else:
            github.acls[1].insert(0, github.collaborator(1, 6))
            github.acls[1].pop()  # `collaborator` appended it too
        _after_first_page(github, toggle)

    _after_first_page(github, toggle)
    with pytest.raises(ValueError, match="github_acl_snapshot_unstable"):
        grants(index)


def test_a_removed_collaborator_is_gone_from_the_next_run_read_as_before(github, index):
    """The requests of both runs are pinned: neither reads a conversation that the feed
    lists. Rewrite with FYRR_UPDATE_GOLDEN=1 only for a reviewed change."""
    import json
    import os
    from pathlib import Path

    github.topic(number=1)
    github.comment(number=1)
    github.topic(kind="pr", number=2)
    github.comment(kind="pr", number=2)
    index.sync()
    index.mode = "sync"
    github.collaborator(1, 7)
    github.collaborator(1, 8)
    runs = []
    for readers in (("usr:github.com:7", "usr:github.com:8"), ("usr:github.com:7",)):
        start = len(github.requests)
        assert grants(index)["github:repo:1"].readers == readers
        runs.append([[method, path, params] for method, path, params in github.requests[start:]])
        github.acls[1][:] = [entry for entry in github.acls[1] if entry["id"] != 8]
    pinned = Path(__file__).parent / "golden/permission_requests.json"
    if os.environ.get("FYRR_UPDATE_GOLDEN"):
        pinned.write_text(json.dumps(runs, indent=1) + "\n")
    assert runs == json.loads(pinned.read_text())


def test_a_member_snapshot_in_parts_is_complete_only_with_its_last_part(github, index):
    """Users whose part is over the header bytes are cut into several parts of
    one snapshot. Only the final part is `last`: the worker uses a snapshot
    once its last part arrives, never the parts before it. Every part is cut
    before the first is yielded, so a failed read yields none."""
    index.mode = "sync"
    for user in range(1, 201):
        github.collaborator(1, user)
    index.limits = replace(index.limits, max_bytes=2048)
    parts = list(index.run("members"))
    assert len(parts) > 1
    assert len({part.snapshot_id for part in parts}) == 1
    assert [part.part for part in parts] == list(range(len(parts)))
    assert [part.last for part in parts] == [False] * (len(parts) - 1) + [True]
    users = [user for part in parts for user in part.users]
    assert len(users) == len(set(users)) == 200
    github.fail("/repos/synthetic/repo-1/collaborators", 503, times=100)
    stream = index.run("members")
    with pytest.raises((ValueError, ApiError)):
        next(stream)
