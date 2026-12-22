"""Approved public/private mapping, identity evidence and atomic failure paths."""

import json
from dataclasses import replace
from pathlib import Path

import pytest

from fyrr_connectors import ContractViolation, provider_info, testkit
from fyrr_connectors.connector import EmailVerification, SyncKind
from fyrr_connectors.runtime import encode, header_bytes
from fyrr_connectors.slack import Slack
from fyrr_connectors.slack.client import ApiError

GROUP = "grp:slack.com:T001:workspace"
CONTAINER = "slack:T001:channel:C001"


def grants(index):
    index.mode = "sync"
    return {
        item.container_id: item
        for batch in index.run("permissions")
        for item in batch.container_grants
    }


def members(index):
    index.mode = "sync"
    batches = list(index.run("members"))
    assert batches[-1].last
    return {user.id: user for batch in batches for user in batch.users}, batches[-1].groups[0]


def test_public_floor_contains_full_humans_but_only_channel_guests(slack, slack_index):
    slack.user("U002")  # Full member, not in the channel.
    slack.user("U003", is_restricted=True)
    slack.user("U004", is_ultra_restricted=True)
    slack.user("U005", is_restricted=True)  # Guest outside the channel.
    slack.user("U006", deleted=True)
    slack.user("U007", is_bot=True)
    slack.user("U008", deleted=True)
    for key in ("is_restricted", "is_ultra_restricted", "is_bot"):
        del slack.users["U008"][key]
    slack.user("U009", is_bot=True)
    for key in ("is_restricted", "is_ultra_restricted"):
        del slack.users["U009"][key]
    slack.members["C001"] = ["U001", "U003", "U004", "U006", "U007", "U008", "U009"]
    assert grants(slack_index)[CONTAINER].readers == (
        GROUP,
        "usr:slack.com:T001:U003",
        "usr:slack.com:T001:U004",
    )
    users, group = members(slack_index)
    assert group.members == ("usr:slack.com:T001:U001", "usr:slack.com:T001:U002")
    assert not users["slack.com:T001:U006"].active
    assert not users["slack.com:T001:U007"].active
    assert not users["slack.com:T001:U008"].active
    assert not users["slack.com:T001:U009"].active


@pytest.mark.parametrize(
    "flag", [None, "is_restricted", "is_ultra_restricted", "deleted", "is_bot"]
)
def test_private_grants_only_active_proven_humans(slack, slack_index, flag):
    slack.channels["C001"]["is_private"] = True
    slack.user("U002", **({flag: True} if flag else {}))
    slack.user("U003")
    slack.members["C001"] = ["U002"]
    expected = () if flag in ("deleted", "is_bot") else ("usr:slack.com:T001:U002",)
    assert grants(slack_index)[CONTAINER].readers == expected


@pytest.mark.parametrize("private", [False, True])
def test_conversion_uses_flags_after_one_paged_membership_snapshot(slack, slack_index, private):
    for identity in ("U002", "U003"):
        slack.user(identity)
    slack.members["C001"] = ["U001", "U002", "U003"]
    slack.channels["C001"]["is_private"] = not private
    slack.after(
        lambda method, params: method == "conversations.members" and params.get("cursor") == "2",
        lambda: slack.channels["C001"].update(is_private=private),
    )
    readers = grants(slack_index)[CONTAINER].readers
    assert readers == (
        tuple(f"usr:slack.com:T001:{user}" for user in ("U001", "U002", "U003"))
        if private
        else (GROUP,)
    )
    assert len([1 for method, _ in slack.requests if method == "conversations.members"]) == 2


def test_removed_private_member_revokes_all_existing_root_bindings(slack, slack_index):
    slack.channels["C001"]["is_private"] = True
    parent = slack.post()
    slack.post(thread=parent["ts"])
    slack.post(seconds=400)
    published = slack_index.sync()
    assert len(published) == 2
    assert grants(slack_index)[CONTAINER].readers == ("usr:slack.com:T001:U001",)
    slack.members["C001"] = []
    batches = list(slack_index.run("permissions"))
    assert all(not grant.readers for batch in batches for grant in batch.container_grants)
    docs = [document for batch in batches for document in batch.documents]
    assert {doc.root_id for doc in docs} == set(published)
    assert all(doc.readers == () and doc.containers == (CONTAINER,) for doc in docs)


@pytest.mark.parametrize("kind", ["permissions", "members"])
@pytest.mark.parametrize("method", ["users.list", "conversations.members"])
def test_late_snapshot_failure_yields_no_batch(slack, slack_index, kind, method):
    slack_index.mode = "sync"
    for identity in ("U002", "U003"):
        slack.user(identity)
    slack.members["C001"] = ["U001", "U002", "U003"]
    slack.after(lambda name, _: name == method, lambda: slack.fail(method, "missing_scope"))
    yielded = []
    with pytest.raises(ApiError):
        for batch in slack_index.run(kind):
            yielded.append(batch)
    assert yielded == []


@pytest.mark.parametrize("error", ["channel_not_found", "not_in_channel"])
@pytest.mark.parametrize("phase", ["acl", "listing"])
def test_authoritative_published_channel_loss_empties_grant_and_keeps_other_channel(
    slack, slack_index, error, phase
):
    slack.post()
    slack.channel("C002", "other")
    slack.post("C002", seconds=400)
    published = slack_index.sync()
    slack_index.mode = "sync"
    trigger = "users.list" if phase == "acl" else "conversations.members"
    slack.after(
        lambda name, params: name == trigger and (phase == "acl" or params["channel"] == "C002"),
        lambda: slack.fail(
            "conversations.members" if phase == "acl" else "conversations.history", error
        ),
    )
    result = grants(slack_index)
    assert result[CONTAINER].readers == ()
    assert result["slack:T001:channel:C002"].readers == (GROUP,)
    del slack.channels["C001"]
    assert slack_index.listing() == {key for key in published if ":C002:" in key}


@pytest.mark.parametrize(
    "error", ["invalid_auth", "missing_scope", "internal_error", "thread_not_found"]
)
def test_ambiguous_auth_or_transient_channel_failure_yields_no_batch(slack, slack_index, error):
    slack.post()
    slack_index.sync()
    slack_index.mode = "sync"
    slack.fail("conversations.members", error, times=6)
    yielded = []
    with pytest.raises(ApiError):
        for batch in slack_index.run("permissions"):
            yielded.append(batch)
    assert yielded == []


@pytest.mark.parametrize("noted", [True, False])
def test_a_deleted_channel_named_by_id_stays_out_of_scope_without_its_documents(
    slack, slack_index, noted
):
    slack.post()
    slack.channel("C002", "other")
    slack.post("C002", seconds=400)
    slack_index.mode = "sync"
    slack_index.scope["include"] = ["C001", "C002"]
    kinds = ("content", "permissions", "members", "reconcile")
    cursors = dict.fromkeys(kinds)

    def run(kind):
        batches = list(slack_index.run(kind, cursors[kind]))
        if kind == "content":
            for batch in batches:
                slack_index.apply(batch)
        cursors[kind] = batches[-1].cursor
        return batches

    for kind in kinds:
        run(kind)
    del slack.channels["C002"]
    if not noted:
        # Cursors of an earlier build: each kind notes a channel it finds gone
        # while the channel still has documents.
        body = json.loads(cursors["content"])
        del body["seen"]
        cursors = {kind: cursors[kind].split(":T001:")[0] for kind in kinds}
        cursors["content"] = json.dumps(body)
        for kind in kinds[:3]:
            run(kind)
    listed = {key for batch in run("reconcile") for key in batch.root_ids}
    assert listed == {key for key in slack_index.revisions if ":C001:" in key}
    slack_index.revisions = {key: slack_index.revisions[key] for key in listed}
    slack.channels["C001"]["is_private"] = True
    slack.members["C001"] = []
    for _ in range(2):
        for kind in kinds:
            batches = run(kind)
            if kind == "permissions":
                containers = [grant for batch in batches for grant in batch.container_grants]
                assert [(grant.container_id, grant.readers) for grant in containers] == [
                    (CONTAINER, ()),
                    ("slack:T001:channel:C002", ()),
                ]
    # Only an unknown ID counts as deleted, and only for a channel this kind once opened.
    for kind in kinds:
        for error in ("not_in_channel", "missing_scope", "internal_error"):
            slack.after(
                lambda method, params: method == "conversations.info",
                lambda error=error: slack.fail("conversations.info", error),
            )
            with pytest.raises(ApiError):
                list(slack_index.run(kind, cursors[kind]))
        slack_index.scope["include"].append("C003")
        with pytest.raises(ApiError, match="channel_gone"):
            list(slack_index.run(kind, cursors[kind]))
        slack_index.scope["include"].pop()
        # A channel taken out of `include` is no longer noted.
        slack_index.scope["include"].remove("C002")
        without = list(slack_index.run(kind, cursors[kind]))[-1].cursor
        slack_index.scope["include"].append("C002")
        for cursor in (None, without):
            with pytest.raises(ApiError, match="channel_gone"):
                list(slack_index.run(kind, cursor))
    slack.channel("C002", "other")
    run("content")
    assert any(":C002:" in key for key in slack_index.revisions)


def test_a_channel_lost_before_its_content_loses_the_grant_it_already_had(slack, slack_index):
    """The writer keeps a container's grant until a pass names the container again."""
    slack.user("U002")
    slack.channel("C002", "other", private=True)
    slack.set_members("C002", ["U001", "U002"])
    slack_index.mode = "sync"
    slack_index.scope["include"] = ["C001", "C002"]
    cursor, kept = None, {}

    def readers():
        nonlocal cursor
        for batch in slack_index.run("permissions", cursor):
            cursor = batch.cursor
            kept.update((grant.container_id, grant.readers) for grant in batch.container_grants)
        return kept["slack:T001:channel:C002"]

    assert readers() == ("usr:slack.com:T001:U001", "usr:slack.com:T001:U002")
    lost = slack.channels.pop("C002")
    assert readers() == ()
    slack.channels["C002"] = lost
    slack.set_members("C002", ["U002"])
    assert readers() == ("usr:slack.com:T001:U002",)


def test_new_unavailable_channel_is_configuration_error(slack, slack_index):
    slack_index.mode = "sync"
    slack.fail("conversations.members", "not_in_channel")
    with pytest.raises(ApiError):
        list(slack_index.run("permissions"))


def test_sync_content_leaves_permission_state_to_writer(slack, slack_index):
    slack_index.mode = "sync"
    slack.post()
    changes = slack_index.sync()
    assert all(
        item["readers"] == [] and item["containers"] == [] and "permission_revision" not in item
        for item in changes.values()
    )
    assert not any(
        method in ("users.list", "conversations.members") for method, _ in slack.requests
    )
    assert grants(slack_index)[CONTAINER].readers == (GROUP,)


def test_fixed_permission_and_member_calls_do_not_touch_provider(slack, slack_index):
    assert list(slack_index.run("permissions")) == []
    assert list(slack_index.run("members")) == []
    assert slack.requests == []


@pytest.mark.parametrize("shared_flag", ["is_ext_shared", "is_org_shared", "is_shared"])
def test_shared_visibility_refused_under_sync_and_only_fixed_opt_in(
    slack, slack_index, shared_flag
):
    slack.channels["C001"][shared_flag] = True
    slack_index.mode = "sync"
    assert grants(slack_index) == {}
    slack_index.scope["include_shared"] = True
    with pytest.raises(ValueError, match="shared_requires_fixed"):
        list(slack_index.run("permissions"))
    slack_index.mode = "fixed"
    slack.post()
    assert slack_index.sync()


@pytest.mark.parametrize("flag", ["is_im", "is_mpim"])
def test_dm_visibility_never_creates_a_grant(slack, slack_index, flag):
    slack.channels["C001"][flag] = True
    with pytest.raises(ValueError, match="dm_unsupported"):
        grants(slack_index)


@pytest.mark.parametrize(
    "domains,email,expected",
    [
        ([], "person@corp.test", None),
        (["corp.test"], "person@external.test", None),
        (["corp.test"], None, None),
        (["corp.test"], "person@CORP.test", "person@CORP.test"),
        (["corp.test"], "person@sub.corp.test", None),
        (["corp.test"], "person@corp.test\n", None),
    ],
)
def test_corporate_evidence_requires_exact_approved_domain(
    slack, slack_index, domains, email, expected
):
    slack_index.settings["corporate_domains"] = domains
    slack.users["U001"]["profile"]["email"] = email
    users, _ = members(slack_index)
    user = users["slack.com:T001:U001"]
    assert user.email == expected
    assert user.email_verification == (
        EmailVerification.VERIFIED_CORPORATE if expected else EmailVerification.UNVERIFIED
    )
    slack.post()
    batches = list(slack_index.run())
    assert all(not email or email not in batch.cursor for batch in batches)
    assert all(not email or email not in batch.cursor for batch in slack_index.run("members"))
    assert all(not email or email not in batch.cursor for batch in slack_index.run("permissions"))


def test_corporate_guest_does_not_become_a_full_workspace_member(slack, slack_index):
    slack_index.settings["corporate_domains"] = ["corp.test"]
    slack.user("U002", is_restricted=True, profile={"email": "guest@corp.test"})
    users, group = members(slack_index)
    assert users["slack.com:T001:U002"].email_verification == EmailVerification.VERIFIED_CORPORATE
    assert "usr:slack.com:T001:U002" not in group.members
    assert grants(slack_index)[CONTAINER].readers == (GROUP,)


def test_email_change_replaces_evidence_without_changing_numeric_principal(slack, slack_index):
    slack_index.settings["corporate_domains"] = ["corp.test"]
    slack.users["U001"]["profile"]["email"] = "old@corp.test"
    first, _ = members(slack_index)
    slack.users["U001"]["profile"]["email"] = "new@external.test"
    second, _ = members(slack_index)
    assert first.keys() == second.keys() and second["slack.com:T001:U001"].email is None


def test_foreign_unknown_or_malformed_member_fails_closed(slack, slack_index):
    slack.user("U002", team_id="T002", is_stranger=True)
    slack.members["C001"] = ["U002"]
    with pytest.raises(ValueError, match="workspace_or_flags"):
        grants(slack_index)


@pytest.mark.parametrize("invalid", [None, 123, "not-an-id"])
def test_bad_member_identity_never_grants(slack, slack_index, invalid):
    slack.members["C001"] = [invalid]
    with pytest.raises((ValueError, ApiError)):
        grants(slack_index)


def test_old_workspace_container_is_emptied_after_scope_change(slack, slack_index):
    key = "slack:T002:C001:window:1767225600000000"
    slack_index.revisions[key] = "old"
    assert grants(slack_index)["slack:T002:channel:C001"].readers == ()


@pytest.mark.parametrize("kind", ["permissions", "members"])
def test_frame_bound_preflight_yields_nothing(slack, slack_index, kind):
    slack_index.mode = "sync"
    slack_index.limits = replace(slack_index.limits, max_bytes=100)
    yielded = []
    with pytest.raises(ContractViolation, match="max_bytes"):
        for batch in slack_index.run(kind):
            yielded.append(batch)
    assert yielded == []


def test_members_contract_golden(slack, slack_index):
    slack_index.mode = "sync"
    slack.user("U002", is_restricted=True)
    slack.user("U003", deleted=True)
    parts = []
    for batch in slack_index.run("members"):
        header, _ = encode("slack", "members", None, batch)
        header.pop("cursor")
        header["body"]["snapshot_id"] = "<snapshot>"
        parts.append(header)
    testkit.assert_golden(
        testkit.SyncResult(kind="members", documents=parts),
        Path(__file__).parent / "golden" / "members.json",
    )
    assert "email@" not in json.dumps(parts)


def test_missing_user_flags_cannot_form_a_workspace_group(slack, slack_index):
    del slack.users["U001"]["is_restricted"]
    with pytest.raises(ValueError, match="workspace_or_flags"):
        members(slack_index)
    slack.users["U001"]["is_restricted"] = False
    slack.user("U002", deleted=True, is_restricted="yes")
    with pytest.raises(ValueError, match="workspace_or_flags"):
        members(slack_index)


def test_member_missing_from_list_is_proved_without_expanding_workspace_floor(slack, slack_index):
    slack.user("U002")
    slack.members["C001"] = ["U002"]
    original = slack._answer

    def answer(method, params):
        if method == "users.list":
            return slack._page([slack.users["U001"]], params, "members")
        return original(method, params)

    slack._answer = answer
    assert grants(slack_index)[CONTAINER].readers == (GROUP,)
    users, group = members(slack_index)
    assert "slack.com:T001:U002" in users
    assert group.members == ("usr:slack.com:T001:U001",)
    slack.channels["C001"]["is_private"] = True
    assert grants(slack_index)[CONTAINER].readers == ("usr:slack.com:T001:U002",)


@pytest.mark.parametrize("kind", ["permissions", "members"])
def test_rate_limit_exhaustion_raises_after_bounded_retries(slack, slack_index, kind):
    slack_index.mode = "sync"
    slack.fail("users.list", times=6, status=429, headers={"Retry-After": "1"})
    with pytest.raises(ApiError, match="rate_limited"):
        next(iter(slack_index.run(kind)))
    assert len(slack.sleeps) == 5
    assert all(1 <= delay <= 2 for delay in slack.sleeps)


@pytest.mark.parametrize("kind", ["permissions", "members"])
def test_reader_bounds_fail_before_any_snapshot_part(slack, slack_index, monkeypatch, kind):
    from fyrr_connectors.slack import permissions

    monkeypatch.setattr(permissions, "MAX_READERS", 2)
    slack_index.mode = "sync"
    for user in ("U002", "U003"):
        slack.user(user)
    with pytest.raises(ValueError, match="workspace_group_limit"):
        next(iter(slack_index.run(kind)))


def test_all_member_frames_are_preflighted_before_first_yield(slack, slack_index):
    slack_index.mode = "sync"
    slack.page_size = 100
    for number in range(2, 1001):
        slack.user(f"U{number:03}")
    # Every user fits a frame; the workspace group of 1,000 members fits none.
    slack_index.limits = replace(slack_index.limits, max_bytes=20000)
    with pytest.raises(ContractViolation, match="max_bytes"):
        next(iter(slack_index.run("members")))


def test_no_provider_reads_after_member_yield_begins(slack, slack_index):
    slack_index.mode = "sync"
    slack.page_size = 100
    for number in range(2, 503):
        slack.user(f"U{number:03}")
    iterator = iter(slack_index.run("members"))
    first = next(iterator)
    assert not first.last
    requests = list(slack.requests)
    rest = list(iterator)
    assert rest[-1].last and rest[-1].groups
    assert slack.requests == requests


def _kit(slack_index, kind):
    info = provider_info(name="slack", connector=Slack, min_sdk_version="0.1.0")
    return testkit.run_sync(
        info,
        kind,
        permissions="sync",
        settings=slack_index.settings,
        scope=slack_index.scope,
        limits=replace(testkit.DEFAULT_LIMITS, max_bytes=204_800),
    )


# The writer takes 256 entries per batch: 255 users and the workspace group fit
# one part, one user more needs a second.
@pytest.mark.parametrize(("people", "parts"), [(255, 1), (256, 2), (511, 2), (512, 3)])
def test_member_snapshot_splits_at_the_writer_row_bound(slack, slack_index, people, parts):
    slack.page_size = 1000
    for number in range(2, people + 1):
        slack.user(f"U{number:03}")
    bodies = [document["body"] for document in _kit(slack_index, "members").documents]
    assert len(bodies) == parts
    assert [body["part"] for body in bodies] == list(range(parts))
    assert [body["last"] for body in bodies] == [False] * (parts - 1) + [True]
    assert len({body["snapshot_id"] for body in bodies}) == 1
    users = [user["id"] for body in bodies for user in body["users"]]
    assert len(users) == len(set(users)) == people
    assert [len(body["groups"]) for body in bodies] == [0] * (parts - 1) + [1]


# 255 windows and one channel grant fit one batch; one window more needs a second.
@pytest.mark.parametrize(("windows", "parts"), [(255, 1), (256, 2), (257, 2), (511, 2), (512, 3)])
def test_permission_read_splits_at_the_writer_row_bound(slack, slack_index, windows, parts):
    slack.page_size = 1000
    for number in range(windows):
        slack.post(text=f"Window {number}.", seconds=400)
    result = _kit(slack_index, "permissions")
    bodies = [document["body"] for document in result.documents]
    assert len(bodies) == parts
    assert max(len(body["documents"]) + len(body["container_grants"]) for body in bodies) <= 256
    roots = [document["root_id"] for body in bodies for document in body["documents"]]
    assert len(roots) == len(set(roots)) == windows
    assert sum(len(body["container_grants"]) for body in bodies) == 1
    cursors = [document["cursor"]["end"] for document in result.documents]
    assert len(set(cursors)) == parts and result.cursor == cursors[-1]


def test_a_workspace_group_that_fits_only_as_the_final_part_is_yielded(slack, slack_index):
    # 8,192 users fill 32 parts of 256; the workspace group is the final part alone,
    # and the limit is exactly its header.
    slack.page_size = 1000
    for number in range(2, 8193):
        slack.user(f"U{number:04}")
    slack_index.mode = "sync"
    slack_index.limits = replace(slack_index.limits, max_rows=256, max_bytes=1 << 24)
    loose = list(slack_index.run("members"))
    assert len(loose) == 33 and loose[-1].groups and not loose[-1].users
    exact = header_bytes("slack", SyncKind.MEMBERS, loose[-2].cursor, loose[-1])
    slack_index.limits = replace(slack_index.limits, max_bytes=exact)
    parts = list(slack_index.run("members"))
    assert len(parts) == 33 and parts[-1].last and parts[-1].groups == loose[-1].groups
    slack_index.limits = replace(slack_index.limits, max_bytes=exact - 1)
    with pytest.raises(ContractViolation, match="max_bytes"):
        list(slack_index.run("members"))


def _unavailable_between_threads(slack, change=lambda: None):
    """`conversations.info` answers `not_in_channel` from right after the
    first thread's last read until the second thread is read; `change` runs
    when it starts."""
    reads = []
    state = {"out": False}
    original = slack._answer

    def answer(method, params):
        if state["out"] and method == "conversations.info":
            return {"ok": False, "error": "not_in_channel"}
        return original(method, params)

    def first_thread_done(method, params):
        if method == "conversations.history" and params["oldest"] == params["latest"]:
            reads.append(params["oldest"])
            return len(reads) == 2
        return False

    def start():
        state["out"] = True
        change()

    slack._answer = answer
    slack.after(first_thread_done, start)
    slack.after(
        lambda method, params: method == "conversations.replies" and state["out"],
        lambda: state.update(out=False),
    )


def _private_channel_with_two_threads(slack, slack_index):
    slack.user("U002")
    slack.channels["C001"]["is_private"] = True
    slack.members["C001"] = ["U001", "U002"]
    for _ in range(2):
        parent = slack.post(seconds=400)
        slack.post(text="Reply.", thread=parent["ts"])
    slack_index.mode = "sync"
    slack_index.sync()


def test_a_member_removed_while_the_channel_is_unavailable_between_threads_is_no_reader(
    slack, slack_index
):
    """A member leaves the private channel while it answers `not_in_channel`
    between two thread reads. The channel read after the first thread sees
    it: the permission read hands over no reader that left."""
    _private_channel_with_two_threads(slack, slack_index)
    _unavailable_between_threads(slack, lambda: slack.members["C001"].remove("U002"))
    readers = grants(slack_index)[CONTAINER].readers
    assert "usr:slack.com:T001:U002" not in readers


def test_a_channel_unavailable_between_threads_lists_none_of_its_roots(slack, slack_index):
    """The channel answers `not_in_channel` between two thread reads of a
    listing: the channel read after the first thread sees it, and the listing
    names none of the channel's roots."""
    _private_channel_with_two_threads(slack, slack_index)
    _unavailable_between_threads(slack)
    parts = list(slack_index.run("reconcile"))
    assert not any(":C001:" in key for part in parts for key in part.root_ids)
