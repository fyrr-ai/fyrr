"""Complete member snapshots, identity evidence and bounded policies."""

import json

import pytest

from fyrr_connectors.connector import EmailVerification
from fyrr_connectors.jira.client import ApiError
from fyrr_connectors.jira.members import Directory
from fyrr_connectors.jira.permissions import PolicyGraph


@pytest.mark.parametrize(
    "domain,email,verified",
    [
        ([], "synthetic@corp.invalid", False),
        (["corp.invalid"], "synthetic@corp.invalid", True),
        (["corp.invalid"], "synthetic@external.invalid", False),
        (["corp.invalid"], None, False),
        (["corp.invalid"], "@corp.invalid", False),
        (["corp.invalid"], "synthetic\ud800@corp.invalid", False),
        (["corp.invalid"], "synthetic@sub@corp.invalid", False),
        (["corp.invalid"], "synthetic user@corp.invalid", False),
        (["corp.invalid"], "synthetic\u200b@corp.invalid", False),
        (["corp.invalid"], "mailto:synthetic@corp.invalid", False),
        (["kcorp.invalid"], "synthetic@" + chr(0x212A) + "corp.invalid", False),
        (["corp.invalid"], "synthetic@CORP.invalid", True),
    ],
)
def test_jira_email_evidence_is_opt_in_returned_corporate_only(
    jira, jira_index, domain, email, verified
):
    jira_index.mode = "sync"
    jira_index.settings["corporate_domains"] = domain
    jira.users["U001"]["emailAddress"] = email
    jira.issue(101)
    batches = list(jira_index.run("members"))
    user = next(u for b in batches for u in b.users if u.id.endswith(":U001"))
    assert user.email == (email if verified else None)
    assert user.email_verification == (
        EmailVerification.VERIFIED_CORPORATE if verified else EmailVerification.UNVERIFIED
    )
    assert email is None or all(email not in b.cursor for b in batches)
    assert all("U001" not in b.cursor for b in batches)


def test_jira_an_address_that_cannot_be_encoded_grants_nothing_an_external_one_would_not(
    jira, jira_index
):
    """A permissions run reads the directory too: an account whose address
    cannot be encoded gets the grants of an account with an external address."""
    jira_index.mode = "sync"
    jira_index.settings["corporate_domains"] = ["corp.invalid"]
    jira.issue(101)
    jira.comment(101, 201, visibility={"type": "group", "identifier": "g1"})

    def granted(email):
        jira.users["U001"]["emailAddress"] = email
        return [(b.documents, b.container_grants) for b in jira_index.run("permissions")]

    assert granted("synthetic\ud800@corp.invalid") == granted("synthetic@external.invalid")
    users = [u for b in jira_index.run("members") for u in b.users if u.id.endswith(":U001")]
    assert [(u.email, u.email_verification) for u in users] == [
        (None, EmailVerification.UNVERIFIED)
    ]


@pytest.mark.parametrize("active,kind", [(False, "atlassian"), (True, "app"), (True, "customer")])
def test_jira_inactive_app_and_portal_accounts_never_receive_policy_groups(
    jira, jira_index, active, kind
):
    jira_index.mode = "sync"
    jira.users["U001"].update(active=active, accountType=kind)
    jira.issue(101)
    batches = list(jira_index.run("members"))
    assert not any(g.members for b in batches for g in b.groups)
    assert all(not u.active for b in batches for u in b.users)


@pytest.mark.parametrize(
    "path",
    [
        "/users/search",
        "/group/member",
        "/project/1/permissionscheme",
        "/issuesecurityschemes/level/member",
    ],
)
def test_jira_incomplete_acl_reads_yield_nothing(jira, jira_index, path):
    jira_index.mode = "sync"
    jira.user("U002")
    jira.user("U003")
    jira.group("g1", ["U001", "U002", "U003"])
    jira.levels[1][20] = [{"type": "group", "value": "g1"}]
    jira.issue(101, security={"id": "20"})
    if path in ("/users/search", "/group/member", "/issuesecurityschemes/level/member"):
        jira.after(lambda m, p, a, b: p == path, lambda: jira.fail(path, 503, times=6))
    else:
        jira.fail(path, 403)
    iterator = jira_index.run("permissions")
    with pytest.raises(ApiError):
        next(iterator)


@pytest.mark.parametrize(
    ("attrs", "reason"),
    [({"simplified": True}, "team_managed"), ({"projectTypeKey": "service_desk"}, "service")],
)
def test_jira_sync_skips_a_changed_project_but_fixed_keeps_it(jira, jira_index, attrs, reason):
    jira_index.mode = "sync"
    jira.issue(101)
    jira_index.sync()
    jira.projects[1].update(attrs)
    batch = next(jira_index.run("permissions"))
    skipped = json.loads(batch.cursor)["skipped_projects"]
    assert skipped[reason] == 1 and skipped["configuration_error"]
    assert not batch.container_grants[0].readers
    assert not batch.documents[0].readers and not batch.documents[0].containers
    assert not jira_index.listing()
    jira_index.mode = "fixed"
    assert jira_index.listing() == set(jira_index.published)


def test_jira_jql_skips_projects_only_after_a_successful_read(jira, jira_index):
    jira_index.mode = "sync"
    jira_index.scope = {"jql": "status != Closed"}
    jira.project(2, simplified=True)
    jira.project(3)
    jira.browse(3, {"type": "anyone"})
    jira.issue(101)
    jira.issue(102, project=2)
    jira.issue(103, project=2)
    jira.issue(104, project=3)
    jira.fail("/project/1", 503, times=6)
    with pytest.raises(ApiError):
        next(jira_index.run("permissions"))
    assert list(jira_index.sync()) == [f"jira:{jira.cloud}:issue:101"]
    assert jira_index.listing() == set(jira_index.published)
    cursors = dict.fromkeys(("content", "permissions", "members"))
    for step in range(5):
        if step == 3:
            jira.projects[1]["simplified"] = True
        for kind, cursor in cursors.items():
            batch = list(jira_index.run(kind, cursor))[-1]
            cursors[kind] = batch.cursor
            assert json.loads(batch.cursor)["skipped_projects"] == {
                "team_managed": 1 + (step >= 3),
                "service": 0,
                "public_browse": 1,
                "configuration_error": step >= 3,
            }
        jira.clock += 901


@pytest.mark.parametrize("kind", ["permissions", "members", "content"])
def test_jira_skipped_scope_counts_only_current_projects(jira, jira_index, kind):
    jira_index.mode = "sync"
    jira.issue(101)
    jira.issue(303)
    jira_index.sync()
    jira.project(2, simplified=True)
    jira.issue(304, project=2, labels=["production"])
    if kind == "content":
        jira.project(9)
        jira.browse(9, {"type": "public"})
        jira_index.scope = {"projects": [2, 9], "labels": ["production"]}
    else:
        jira_index.scope = {"jql": "project = 2"}
    batch = list(jira_index.run(kind))[-1]
    skipped = json.loads(batch.cursor)["skipped_projects"]
    assert skipped["public_browse"] == int(kind == "content")
    assert skipped["team_managed"] == 1 and skipped["configuration_error"]
    if kind == "permissions":
        revoked = {d.root_id for d in batch.documents if not d.readers and not d.containers}
        assert jira_index.published.keys() <= revoked


def test_jira_fixed_all_kinds_make_no_acl_reads(jira, jira_index):
    jira.issue(101)
    assert list(jira_index.run("permissions")) == []
    assert list(jira_index.run("members")) == []
    jira_index.sync()
    jira_index.listing()
    assert not any(
        any(
            token in path
            for token in (
                "/user",
                "/group",
                "/role",
                "permissionscheme",
                "securitylevelscheme",
                "issuesecurityschemes",
            )
        )
        for _, path, _ in jira.requests
    )


def test_jira_a_subject_in_many_policy_groups_is_left_to_the_reader(jira, jira_index):
    """The reader refuses a subject over `identity.max_tokens_per_user` alone,
    so every policy group keeps that subject and no other subject is refused."""
    jira.user("U002")
    graph = PolicyGraph(
        None, type("Settings", (), {"cloud_id": jira.cloud})(), Directory(jira.users)
    )
    graph.audiences = {f"policy-{i}": {"U001"} for i in range(5001)}
    graph.audiences["policy-shared"] = {"U001", "U002"}
    groups = graph.finish()
    assert len(groups) == 5002
    member = "usr:atlassian.net:" + jira.cloud + ":U001"
    assert all(member in group.members for group in groups)
    shared = next(group for group in groups if group.id == "policy-shared")
    assert shared.members == (member, "usr:atlassian.net:" + jira.cloud + ":U002")


def test_jira_permission_reader_identity_cannot_come_from_another_project(jira, jira_index):
    jira_index.mode = "sync"
    jira.schemes[1] = [
        {"permission": "BROWSE_PROJECTS", "holder": {"type": "projectRole", "value": "10"}}
    ]
    jira.roles[1][10]["id"] = 20
    jira.issue(101)
    with pytest.raises(ValueError, match="role_identity_mismatch"):
        next(jira_index.run("permissions"))


@pytest.mark.parametrize("kind", ["permissions", "members"])
def test_jira_sync_batches_honor_the_context_row_limit(jira, jira_index, kind):
    from fyrr_connectors.connector import Limits

    jira.issue(101)
    jira.issue(102)
    jira.user("U002")
    jira_index.mode = "sync"
    jira_index.limits = Limits(max_rows=1, max_bytes=1 << 20, document_max_bytes=65536)
    batches = list(jira_index.run(kind))
    assert batches
    for batch in batches:
        if kind == "permissions":
            assert len(batch.documents) + len(batch.container_grants) <= 1
        else:
            assert len(batch.users) + len(batch.groups) <= 1


@pytest.mark.parametrize(("max_rows", "max_bytes"), [(256, 204_800), (1, 204_800), (256, 1 << 20)])
def test_jira_member_snapshot_is_cut_at_the_negotiated_frame_size(
    jira, jira_index, max_rows, max_bytes
):
    """Two policy groups of 1,801 and 1,700 members fit a 200 KiB frame alone but
    not together: the snapshot is cut by rows and by its exact headers, each group
    whole, and holds what one uncut part holds."""
    from dataclasses import replace

    from fyrr_connectors.connector import SyncKind
    from fyrr_connectors.runtime import header_bytes

    jira_index.mode = "sync"
    names = [f"U{n:04}" for n in range(2, 1802)]
    for name in names:
        jira.user(name)
    # The browse group holds everyone; the security level a part of them.
    jira.group("g1", ["U001", *names])
    jira.group("gA", names[:1700])
    jira.levels[1][20] = [{"type": "group", "value": "gA"}]
    jira.issue(101, security={"id": "20"})
    jira.issue(102)

    def snapshot():
        return {
            "users": sorted((u.id, u.active) for b in batches for u in b.users),
            "groups": sorted((g.id, tuple(sorted(g.members))) for b in batches for g in b.groups),
        }

    # The reference: every entry in one part, which no cut can change.
    jira_index.limits = replace(jira_index.limits, max_rows=1803, max_bytes=1 << 22)
    batches = list(jira_index.run("members"))
    assert len(batches) == 1 and batches[0].last
    reference = batches[0]
    whole = snapshot()
    cloud = jira_index.settings["cloud_id"]
    assert [user for user, _ in whole["users"]] == sorted(
        f"atlassian.net:{cloud}:{name}" for name in ["U001", *names]
    )
    assert len(whole["groups"]) == 2
    assert sorted(len(members) for _, members in whole["groups"]) == [1700, 1801]
    jira_index.limits = replace(jira_index.limits, max_rows=max_rows, max_bytes=max_bytes)
    batches = list(jira_index.run("members"))
    assert snapshot() == whole
    assert batches[-1].snapshot_id == reference.snapshot_id
    assert batches[-1].cursor == reference.cursor
    groups = [g.id for b in batches for g in b.groups]
    assert len(groups) == len(set(groups))
    assert [b.part for b in batches] == list(range(len(batches)))
    assert [b.last for b in batches] == [False] * (len(batches) - 1) + [True]
    assert len({b.snapshot_id for b in batches}) == 1
    cursor = None
    for batch in batches:
        assert len(batch.users) + len(batch.groups) <= max_rows
        assert header_bytes("jira", SyncKind.MEMBERS, cursor, batch) <= max_bytes
        cursor = batch.cursor
    # Every part but the last carries the read's start; the last its new state
    # (the reference's above).
    assert len({b.cursor for b in batches[:-1]}) <= 1
