"""Public batch/ack paths and scope/reconcile races through one HTTP fake."""

import json
from dataclasses import replace

import pytest

from fyrr_connectors.arrow import rows_to_json
from fyrr_connectors.jira.client import ApiError

#: Restricting comments to all three does not fit an issue's revision.
GROUP_IDS = (
    "a3f1c2e4-8b9d-4c1a-9f0e-1234567890ab",
    "b7e2d905-3c4a-4e8b-a1d2-9876543210fe",
    "c9a4f617-2d5e-4b3c-8a71-abcdef012345",
)


def text(index):
    return "\n".join(s["text"] for item in index.published.values() for s in item["sections"])


def restricted(jira, issue, groups):
    """One comment for each group, readable by that group only."""
    for comment, group in enumerate(groups, start=201):
        jira.group(group, ["U001"])
        jira.comment(issue, comment, visibility={"type": "group", "identifier": group})


def access_reads(index):
    for kind in ("permissions", "members"):
        assert list(index.run(kind))


def test_jira_ack_replay_and_final_cursor_only(jira, jira_index):
    for identity in range(101, 105):
        jira.issue(identity)
    jira_index.limits = replace(jira_index.limits, max_rows=1)
    stream = jira_index.run()
    first = next(stream)
    before = json.loads(first.cursor)
    assert before["updated"] == 0
    first_rows = rows_to_json(first.changes)
    stream.close()
    replay = list(jira_index.run())
    assert rows_to_json(replay[0].changes) == first_rows
    assert all(json.loads(b.cursor)["updated"] == 0 for b in replay[:-1])
    assert json.loads(replay[-1].cursor)["updated"] > 0
    for batch in replay:
        jira_index.apply(batch)
    assert len(jira_index.published) == 4


@pytest.mark.parametrize("zone", ["UTC", "Asia/Tokyo", "America/Los_Angeles"])
def test_jira_edit_and_deleted_comment_without_parent_updated(jira, jira_index, zone):
    jira.zone = zone
    jira.issue(101)
    jira.comment(101, 201, "Old child.")
    jira_index.sync()
    jira.clock += 300
    jira_index.sync()
    jira.clock += 900
    jira.delete_comment(101, 201)
    jira_index.sync()
    assert "Old child." not in text(jira_index)
    jira.edit(101, summary="Changed issue.")
    jira.issue(102, summary="New issue.")
    jira_index.sync()
    assert "Changed issue." in text(jira_index)
    assert "New issue." in text(jira_index)


def test_jira_continues_the_cursors_of_an_earlier_build(jira, jira_index):
    """Its searches could miss changes, so the first pass reads every issue. The recheck and
    the rescan go on where they were."""
    jira_index.mode = "sync"
    for identity in range(101, 106):
        jira.issue(identity)
    jira.comment(101, 201, "Old.", visibility={"type": "group", "identifier": "g1"})
    jira.archive(105)
    jira.clock += 86400
    full = jira.clock

    def earlier(cursor):
        # Six hours without a pass: the recheck reads two of the four issues, 103 and 104.
        body = json.loads(cursor) | {"marker": 102, "updated": full + 20700, "step": full + 20700}
        # Earlier builds wrote the hash of the configuration without the version.
        return json.dumps(body | {"scope": body["scope"].removeprefix("2:")})

    def content():
        return [root.rsplit(":", 1)[1] for root in jira_index.sync()]

    def permissions(cursor):
        batches = list(jira_index.run("permissions", cursor))
        assert {d.root_id for b in batches for d in b.documents} == jira_index.revisions.keys()
        return batches[-1].cursor

    jira_index.sync()
    cursor = earlier(permissions(None))
    jira_index.cursor = earlier(jira_index.cursor)
    jira.clock = full + 42300
    jira.delete_comment(101, 201)  # The issue's `updated` stands still.
    jira.delete(103)
    jira.delete(104)
    assert content() == ["101", "103", "104"]
    cursor = permissions(cursor)
    jira.unarchive(105)
    jira.clock = full + 43200
    assert content() == ["105"]
    permissions(cursor)


@pytest.mark.parametrize(
    "change", ["move", "type", "label", "null-label", "missing-label", "archive", "delete"]
)
def test_jira_complete_reconcile_scope_loss(jira, jira_index, change):
    jira.project(2)
    jira.issue(101, labels=["selected"])
    jira_index.scope = {"projects": [1], "issue_types": [1], "labels": ["selected"]}
    jira_index.sync()
    if change == "move":
        jira.edit(101, project={"id": "2"})
    elif change == "type":
        jira.edit(101, issuetype={"id": "2", "name": "Other"})
    elif change == "label":
        jira.edit(101, labels=[])
    elif change == "null-label":
        jira.edit(101, labels=None)
    elif change == "missing-label":
        jira.edit(101)
        jira.issues[101]["fields"].pop("labels", None)
    elif change == "archive":
        jira.projects[1]["archived"] = True
    else:
        jira.delete(101)
    assert jira_index.listing() == set()


def deleted_by_listing(index):
    gone = index.revisions.keys() - index.listing()
    for root in gone:
        index.revisions.pop(root)
        index.published.pop(root)
    return {root.rsplit(":", 1)[1] for root in gone}


@pytest.mark.parametrize("edited", [False, True])
def test_jira_archived_issue_ends_with_the_listing_and_returns(jira, jira_index, edited):
    for identity in (101, 102, 103):
        jira.issue(identity)
    jira_index.sync()
    jira.archive(101)
    jira.delete(102)
    assert deleted_by_listing(jira_index) == {"101", "102"}
    # The one right a later permissions read would name is of the issue that is left.
    jira_index.mode = "sync"
    named = {d.root_id for b in jira_index.run("permissions") for d in b.documents}
    assert named == jira_index.revisions.keys()
    jira_index.mode = "fixed"
    jira.clock += 900
    assert not jira_index.sync()
    jira.unarchive(101)
    if edited:
        jira.edit(101, summary="Back.")
    else:
        # `updated` stands still: the full rescan finds the issue, no read before it does.
        jira.clock += 900
        assert not jira_index.sync()
        jira.clock += 43200
    assert [root.rsplit(":", 1)[1] for root in jira_index.sync()] == ["101"]
    assert not deleted_by_listing(jira_index)


def test_jira_issue_changed_around_the_negative_search_fails_the_listing(jira, jira_index):
    jira.issue(101)
    jira_index.sync()
    jira.archive(101)
    jira.after(
        lambda m, p, a, b: p == "/search/jql" and b.get("reconcileIssues") == [101],
        lambda: jira.edit(101, summary="Changed."),
    )
    with pytest.raises(ValueError, match="jira_listing_membership_unproven"):
        list(jira_index.run("reconcile"))
    assert not jira.hooks


def test_jira_failed_listing_yields_no_complete_part(jira, jira_index):
    for identity in range(101, 105):
        jira.issue(identity)
    jira_index.sync()
    jira.after(lambda m, p, a, b: p == "/search/jql", lambda: jira.fail("/search/jql", times=6))
    with pytest.raises(ApiError):
        assert not list(jira_index.run("reconcile"))
    assert len(jira_index.published) == 4


def test_jira_authoritative_project_loss_does_not_stop_other_project(jira, jira_index):
    jira.project(2)
    jira.issue(101)
    jira.issue(102, project=2)
    jira_index.scope = {"projects": [1, 2]}
    jira_index.sync()
    del jira.projects[1]
    assert jira_index.listing() == {jira_index.world.cloud.join(["jira:", ":issue:102"])}


def test_jira_fetched_parent_must_match_queued_project(jira, jira_index):
    jira.project(2)
    jira.issue(101)
    jira.after(lambda m, p, a, b: p == "/search/jql", lambda: jira.edit(101, project={"id": "2"}))
    with pytest.raises(ValueError, match="project_changed"):
        list(jira_index.run())
    assert not jira_index.published


@pytest.mark.parametrize("mode", ["fixed", "sync"])
def test_jira_quarantine_preserves_good_and_continues(jira, jira_index, mode):
    jira_index.mode = mode
    jira.issue(101)
    restricted(jira, 101, GROUP_IDS[:1])
    jira_index.sync()
    prior = text(jira_index)
    jira.edit(101, description="\0")
    jira.issue(102, summary="Healthy.")
    jira_index.sync()
    assert prior in text(jira_index) and "Healthy." in text(jira_index)
    assert json.loads(jira_index.cursor)["updated"] > 0
    if mode == "sync":
        access_reads(jira_index)


def test_jira_comments_of_too_many_groups_are_readable_by_nobody(jira, jira_index):
    """Three group IDs do not fit a revision: the issue stays, without them."""
    jira_index.mode = "sync"
    jira.issue(101)
    jira_index.sync()
    restricted(jira, 101, GROUP_IDS)

    def audiences():
        (row,) = jira_index.sync().values()
        assert "readers" not in row["sections"][0]
        return [s["readers"] for s in row["sections"] if s["location"]["kind"] == "comment"]

    assert audiences() == [[], [], []]
    access_reads(jira_index)
    jira.delete_comment(101, 203)
    jira.edit(101)
    assert all(len(readers) == 1 for readers in audiences())
    access_reads(jira_index)


@pytest.mark.parametrize("cause", ["groups", "document", "batch"])
def test_jira_unfit_issue_with_other_restrictions_leaves_the_index(jira, jira_index, cause):
    """Its old text belongs to other restrictions, and access reads stop at such a text."""
    jira_index.mode = "sync"
    jira.issue(101)
    jira.issue(102)
    jira_index.sync()
    root = f"jira:{jira.cloud}:issue:101"
    restricted(jira, 101, GROUP_IDS[:1])
    if cause == "groups":
        holder = {"type": "groupCF", "value": "customfield_10000"}
        jira.schemes[1] = [{"permission": "BROWSE_PROJECTS", "holder": holder}]
        for group in GROUP_IDS:
            jira.group(group, ["U001"])
        jira.edit(101, customfield_10000=[{"groupId": group} for group in GROUP_IDS])
    else:
        jira.edit(101, description="x" * (70_000 if cause == "document" else 60_000))
        jira_index.limits = replace(jira_index.limits, max_bytes=50_000)
    assert jira_index.sync()[root]["op"] == "delete"
    access_reads(jira_index)
    # Read again it is quarantined as a new issue is, and a version that fits brings it back.
    jira.edit(101)
    assert jira_index.sync()[root]["sections"][0]["text"] == "\0"
    jira.edit(101, description="Fits again.", customfield_10000=None)
    jira_index.sync()
    assert "Fits again." in text(jira_index)
    access_reads(jira_index)


@pytest.mark.parametrize("description", ["Fits.", "\0"])
def test_jira_second_change_in_one_run_is_compared_with_the_first(jira, jira_index, description):
    jira_index.mode = "sync"
    jira.issue(101)
    jira_index.sync()
    restricted(jira, 101, GROUP_IDS[:1])
    jira.edit(101, description=description)
    run = jira_index.run(cursor=jira_index.cursor)
    jira_index.apply(next(run))
    published = dict(jira_index.published)
    assert bool(published) == (description == "Fits.")
    jira.edit(101, description="\0")
    (change,) = [change for batch in run for change in jira_index.apply(batch)]
    assert change["op"] == "upsert" and change["sections"][0]["text"] == "\0"
    assert jira_index.published == published


def test_jira_delete_names_the_version_the_run_handed_over_first(jira, jira_index):
    jira_index.mode = "sync"
    jira.issue(101)
    run = jira_index.run()
    (first,) = jira_index.apply(next(run))
    restricted(jira, 101, GROUP_IDS[:1])
    jira.edit(101, description="\0")
    (change,) = [change for batch in run for change in jira_index.apply(batch)]
    assert change["op"] == "delete"
    assert change["expected_prior_revision"] == first["source_revision"]


def _paragraph(*nodes):
    return {"type": "doc", "version": 1, "content": [{"type": "paragraph", "content": list(nodes)}]}


@pytest.mark.parametrize(
    "node",
    [
        {"type": "text", "text": "Marked.", "marks": "link"},
        {"type": "text", "text": "Marked.", "marks": ["link"]},
        {"type": "text", "text": "Marked.", "marks": [{"type": 7}]},
        {"type": "text", "text": "Marked.", "marks": [{"type": "link", "attrs": "href"}]},
        {"type": "inlineCard", "attrs": ["https://example.invalid"]},
        {"type": "mention", "attrs": {"text": {"type": "doc", "version": 1}}},
        {"type": "text", "text": _paragraph({"type": "text", "text": "Nested."})},
        {"type": "text", "text": "Marked.", "marks": None},
        {"type": "text", "text": "Marked.", "marks": [{"type": "link", "attrs": None}]},
        {"type": "inlineCard", "attrs": None},
        {"type": "mention", "attrs": None},
    ],
    ids=[
        "marks",
        "mark",
        "mark-type",
        "mark-attrs",
        "card-attrs",
        "mention-text",
        "text-doc",
        "marks-null",
        "mark-attrs-null",
        "card-attrs-null",
        "mention-attrs-null",
    ],
)
def test_jira_malformed_rich_text_quarantines_only_its_issue(jira, jira_index, node):
    jira.issue(101)
    jira_index.sync()
    before = json.loads(jira_index.cursor)["updated"]
    jira.edit(101, description=_paragraph(node))
    jira.issue(102, summary="Healthy.")
    changes = jira_index.sync()
    key = next(root for root in changes if root.endswith(":101"))
    assert [section["text"] for section in changes[key]["sections"]] == ["\0"]
    assert "Healthy." in text(jira_index)
    assert json.loads(jira_index.cursor)["updated"] > before
    jira.edit(101, description=_paragraph({"type": "text", "text": "Corrected."}))
    jira_index.sync()
    assert "Corrected." in text(jira_index)


def test_jira_transient_canonical_ancestor_failure_fails_listing(jira, jira_index):
    jira.issue(101)
    jira_index.sync()
    jira.fail("/project/1", times=6)
    with pytest.raises(ApiError):
        list(jira_index.run("reconcile"))


def test_jira_ambiguous_forbidden_is_not_authoritative_scope_loss(jira, jira_index):
    jira.issue(101)
    jira_index.sync()
    jira.fail("/project/1", 403)
    with pytest.raises(ApiError):
        list(jira_index.run("reconcile"))
    assert jira_index.published


def test_jira_later_dynamic_holder_within_same_second_replaces_permission(jira, jira_index):
    jira_index.mode = "sync"
    jira.user("U002")
    jira.groups["g1"]["members"].append("U002")
    jira.schemes[1] = [{"permission": "BROWSE_PROJECTS", "holder": {"type": "reporter"}}]
    jira.issue(101)

    def changed():
        fields = jira.issues[101]["fields"]
        fields.update(
            reporter={"accountId": "U002", "displayName": "Fixture author"},
            updated=fields["updated"].replace("+00:00", ".500000+00:00"),
        )

    jira.after(
        lambda m, p, a, b: p == "/issue/101",
        lambda: jira.after(lambda m, p, a, b: p == "/issue/101", changed),
    )
    records = [d for b in jira_index.run("permissions") for d in b.documents]
    assert any(t.endswith(":U002") for t in records[0].readers)
    assert not any(t.endswith(":U001") for t in records[0].readers)


def test_jira_bounds_metadata_and_quarantines_invalid_text(jira, jira_index):
    jira.issue(101, labels=[f"label-{i:02}" for i in reversed(range(40))])
    jira.issue(102, reporter={"displayName": "  A\n" + "🚀" * 256})
    jira.issue(103, summary="bad\0text")
    jira_index.sync()
    roots = jira_index.published
    assert len(roots) == 2
    row = next(v for k, v in roots.items() if k.endswith(":101"))
    assert row["metadata"]["labels"] == [f"label-{i:02}" for i in range(32)]
    row = next(v for k, v in roots.items() if k.endswith(":102"))
    assert row["metadata"]["author"] == "A " + "🚀" * 255


def test_jira_first_batch_is_durable_before_a_later_document_failure(jira, jira_index):
    jira.issue(101)
    jira.issue(102)
    jira_index.limits = replace(jira_index.limits, max_rows=1)
    jira.fail("/issue/102", times=6)
    stream = jira_index.run()
    first = next(stream)
    assert rows_to_json(first.changes)[0]["root_id"].endswith(":101")
    assert json.loads(first.cursor)["updated"] == 0
    assert not any(path == "/issue/102" for _, path, _ in jira.requests)
    jira_index.apply(first)
    with pytest.raises(ApiError):
        next(stream)
    assert len(jira_index.published) == 1


def test_jira_a_lost_scope_project_does_not_stop_the_others(jira, jira_index):
    jira_index.mode = "sync"
    jira.project(2)
    jira.issue(101)
    jira.issue(102, project=2)
    jira_index.scope = {"projects": [1, 2]}
    jira_index.sync()
    del jira.projects[2]
    # A content sync from the start knows the project from its published issue.
    jira_index.cursor = None
    jira_index.sync()
    assert deleted_by_listing(jira_index) == {"102"}
    # Now the index holds nothing of it.
    jira.issue(103)
    assert [root.rsplit(":", 1)[1] for root in jira_index.sync()] == ["103"]
    assert jira_index.listing() == jira_index.revisions.keys()
    access_reads(jira_index)
    # From the start it can be a wrong ID.
    jira_index.cursor = None
    with pytest.raises(ApiError, match="jira_http_failure"):
        jira_index.sync()
