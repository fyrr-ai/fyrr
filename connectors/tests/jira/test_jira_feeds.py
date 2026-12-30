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


def issue_reads(jira):
    """The issues read since the last call, each once."""
    reads = {int(p.split("/")[2]) for _, p, _ in jira.requests if p.startswith("/issue/")}
    jira.requests.clear()
    return sorted(reads)


def killed(index, batches):
    """A content sync whose worker is killed after some batches."""
    stream = index.run(cursor=index.cursor)
    for _ in range(batches):
        index.apply(next(stream))
    stream.close()


def test_jira_ack_replay_and_a_first_pass_that_goes_on(jira, jira_index):
    for identity in range(101, 107):
        jira.issue(identity)
    jira.clock += 300
    jira_index.limits = replace(jira_index.limits, max_rows=1)
    stream = jira_index.run()
    first = next(stream)
    stream.close()
    replay = next(jira_index.run())
    assert (rows_to_json(replay.changes), replay.cursor) == (
        rows_to_json(first.changes),
        first.cursor,
    )
    killed(jira_index, 2)
    jira.clock += 3600
    issue_reads(jira)
    killed(jira_index, 2)
    assert issue_reads(jira) == [103, 104]
    # An issue behind the position is read again once the pass is through, if it changed.
    jira.edit(104, summary="Edited meanwhile.")
    # The rotation has the first two of four, for the time since the pass began. The pass
    # has read 101, and does not list 102 any more.
    jira.delete(102)
    jira.clock += 7200
    jira_index.sync()
    assert issue_reads(jira) == [102, 104, 105, 106]
    assert len(jira_index.published) == 5 and "Edited meanwhile." in text(jira_index)
    assert "position" not in jira_index.cursor
    # The next search for unknown issues is due 12 hours after the pass began.
    assert json.loads(jira_index.cursor)["full"] < jira.clock - 10800


def test_jira_an_issue_that_returns_behind_the_place_is_read_in_the_pass(jira, jira_index):
    for identity in (101, 102, 103, 104):
        jira.issue(identity)
    jira.archive(101)
    jira.archive(102)
    jira.clock += 300
    jira_index.limits = replace(jira_index.limits, max_rows=1)
    killed(jira_index, 1)
    jira.unarchive(102)
    killed(jira_index, 1)
    # The issue that returned comes first, and the place stays.
    assert json.loads(jira_index.cursor)["position"] == 103
    jira.after(lambda method, path, params, body: path == "/issue/104", lambda: jira.unarchive(101))
    issue_reads(jira)
    jira_index.sync()
    assert issue_reads(jira) == [101, 104]
    assert len(jira_index.published) == 4


def test_jira_a_place_does_not_outlive_its_pass(jira, jira_index):
    jira_index.limits = replace(jira_index.limits, max_rows=1)
    for identity in (101, 102):
        jira.issue(identity)
    # Nothing is left behind the place.
    killed(jira_index, 1)
    assert json.loads(jira_index.cursor)["position"] == 101
    jira.delete(102)
    jira_index.sync()
    assert "position" not in jira_index.cursor
    # Changes during a run are the next pass: a worker killed in them leaves no place in this one.
    for identity in (101, 102, 103):
        jira.issue(identity)
    jira.after(
        lambda method, path, params, body: path == "/issue/103",
        lambda: [jira.edit(identity, summary="Again.") for identity in (101, 102)],
    )
    killed(jira_index, 4)
    assert "Again." in text(jira_index) and "position" not in jira_index.cursor


def test_jira_a_full_pass_over_several_runs_reads_each_issue_once(jira, jira_index):
    for identity in range(101, 108):
        jira.issue(identity)
    jira.clock += 300
    jira_index.sync()
    jira_index.limits = replace(jira_index.limits, max_rows=1)
    # An outage of 30 hours, then a change that Jira does not date.
    jira.clock += 108000
    for issue in jira.issues.values():
        issue["fields"]["summary"] = "Changed."
    jira.delete(106)
    issue_reads(jira)
    killed(jira_index, 3)
    jira.issue(108)
    jira.clock += 3600
    issue_reads(jira)
    jira_index.sync()
    # The rotation's share is every issue after the outage, also one that is not listed.
    assert issue_reads(jira) == [104, 105, 106, 107, 108]
    assert not any(root.endswith(":106") for root in jira_index.published)
    assert text(jira_index).count("Changed.") == 6
    assert json.loads(jira_index.cursor)["full"] < jira.clock - 3600 + 60


def test_jira_a_pass_that_goes_on_reads_restricted_comments_again(jira, jira_index):
    """One that went without a new `updated` after an earlier run of the pass
    read its issue; every permissions read fails until content has seen it."""
    jira_index.mode = "sync"
    for identity in range(101, 109):
        jira.issue(identity)
    for identity in (101, 102, 103, 108):
        restricted(jira, identity, GROUP_IDS[:2])
    jira.clock += 300
    jira_index.limits = replace(jira_index.limits, max_rows=3)
    killed(jira_index, 2)
    jira.delete_comment(102, 201)
    issue_reads(jira)
    # The issues read again have batches of their own, behind the last one of the pass.
    stopped = replace(jira_index, revisions=dict(jira_index.revisions), published={})
    killed(stopped, 1)
    ended = json.loads(stopped.cursor)
    assert "position" not in ended and ended["full"] and ended["marker"] == ended["step"] == 0
    assert issue_reads(jira) == [107, 108]
    # Stopped there, the pass is not started again: 101 is the share of the rotation.
    stopped.sync()
    assert issue_reads(jira) == [101]
    unfinished = jira_index.cursor
    batches = list(jira_index.run(cursor=unfinished))
    assert issue_reads(jira) == [101, 102, 103, 107, 108]
    changed = [[row["root_id"][-3:] for row in jira_index.apply(batch)] for batch in batches]
    assert changed == [["107", "108"], ["102"], []]
    # The place of the rotation moves for its own issues alone.
    middle, final = (json.loads(batch.cursor) for batch in batches[1:])
    assert "position" not in middle and middle["marker"] == middle["step"] == 0
    assert (final["marker"], final["step"]) == (101, jira.clock)
    records = {d.root_id: d for b in jira_index.run("permissions") for d in b.documents}
    first, second = (
        [s["readers"] for s in item["sections"] if s["text"].endswith("\nComment.")]
        for root, item in jira_index.published.items()
        if root[-3:] in ("102", "103")
    )
    assert len(second) == 2 and first == second[1:]
    left, both = (records[root].readers for root in records if root[-3:] in ("102", "103"))
    assert sorted(left) == first[0] and sorted(both) == sorted(second[0] + second[1])
    # The end of a pass that found nothing changed is handed over before them, too.
    jira_index.cursor = unfinished
    issue_reads(jira)
    killed(jira_index, 1)
    assert "position" not in jira_index.cursor and issue_reads(jira) == [107, 108]
    # Neither the rest of the pass nor the share of the rotation is read again.
    jira_index.limits = replace(jira_index.limits, max_rows=1)
    assert len(list(jira_index.run(cursor=unfinished))) == 2
    reads = [path for _, path, _ in jira.requests]
    assert [reads.count(f"/issue/{identity}") for identity in (101, 102, 103, 108)] == [2] * 4
    # A pass over the changes alone reads those that belong to it.
    jira.edit(103)
    jira.edit(107)
    jira.clock += 300
    issue_reads(jira)
    jira_index.cursor = json.dumps({**final, "start": jira.clock, "position": 106})
    jira_index.sync()
    assert issue_reads(jira) == [102, 103, 107]
    jira.edit(107)
    jira_index.sync()
    assert len(list(jira_index.run(cursor=jira_index.cursor))) == 1
    # A pass with nothing else left reads them, too, before what the rotation has to find.
    jira.delete(107)
    jira.delete(108)
    jira.delete_comment(102, 202)
    jira.clock += 43200
    issue_reads(jira)
    jira_index.cursor = unfinished
    jira_index.sync()
    reads = [path for _, path, _ in jira.requests if path.startswith("/issue/1")]
    order = list(dict.fromkeys(path.split("/")[2] for path in reads))
    assert order == ["101", "102", "103", "107", "108"]
    access_reads(jira_index)


def test_jira_changes_arrive_over_several_runs_and_before_the_rotation(jira, jira_index):
    for identity in range(101, 113):
        jira.issue(identity)
    jira.clock += 300
    jira_index.sync()
    jira_index.limits = replace(jira_index.limits, max_rows=2)
    turned = json.loads(jira_index.cursor)["step"]
    # An outage of almost eight hours, then every issue changes; Jira dates 108 to 112 alone.
    jira.clock += 28700
    for identity in range(101, 113):
        jira.issues[identity]["fields"]["summary"] = "Changed."
        if identity > 107:
            jira.edit(identity)
    issue_reads(jira)
    killed(jira_index, 1)
    assert issue_reads(jira) == [108, 109]
    killed(jira_index, 3)
    assert issue_reads(jira) == [101, 102, 103, 110, 111, 112]
    # Three of the eight known issues that were due are three eighths of the time.
    state = json.loads(jira_index.cursor)
    assert state["marker"] == 103
    assert state["step"] == turned + (jira.clock - turned) * 3 // 8
    jira_index.sync()
    assert text(jira_index).count("Changed.") == 12


def test_jira_no_batch_for_a_cursor_that_the_last_change_carried(jira, jira_index):
    for identity in range(101, 105):
        jira.issue(identity)
    jira.clock += 300
    jira_index.sync()
    jira.clock += 28800
    for issue in jira.issues.values():
        issue["fields"]["summary"] = "Changed."
    batches = list(jira_index.run(cursor=jira_index.cursor))
    assert [len(jira_index.apply(batch)) for batch in batches] == [3]


def test_jira_a_run_without_changes_hands_over_its_cursor_each_minute(jira, jira_index):
    for identity in range(101, 109):
        jira.issue(identity)
    jira.clock += 300
    jira_index.sync()
    jira_index.limits = replace(jira_index.limits, max_rows=1)
    jira.clock += 43000
    answer = jira.answer

    def slow(path, *request):
        # Twenty seconds for an issue, whose comments are read twice.
        jira.sleeps.extend([10] if path.endswith("/comment") else [])
        return answer(path, *request)

    jira.answer = slow
    batches = list(jira_index.run(cursor=jira_index.cursor))
    assert [json.loads(batch.cursor)["marker"] for batch in batches] == [103, 106, 108]
    assert not any(rows_to_json(batch.changes) for batch in batches)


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


@pytest.mark.parametrize("cause", ["groups", "document", "batch", "refused"])
def test_jira_unfit_issue_with_other_restrictions_leaves_the_index(jira, jira_index, cause):
    """Its old text belongs to other restrictions, and access reads stop at such a text."""
    jira_index.mode = "sync"
    jira.issue(101)
    jira.issue(102)
    jira_index.sync()
    root = f"jira:{jira.cloud}:issue:101"
    restricted(jira, 101, GROUP_IDS[:1])
    if cause == "refused":
        jira_index.refused.add(root)
    elif cause == "groups":
        holder = {"type": "groupCF", "value": "customfield_10000"}
        jira.schemes[1] = [{"permission": "BROWSE_PROJECTS", "holder": holder}]
        for group in GROUP_IDS:
            jira.group(group, ["U001"])
        jira.edit(101, customfield_10000=[{"groupId": group} for group in GROUP_IDS])
    else:
        jira.edit(101, description="x" * (70_000 if cause == "document" else 60_000))
        jira_index.limits = replace(jira_index.limits, max_bytes=50_000)
    assert jira_index.sync()[root]["op"] == ("upsert" if cause == "refused" else "delete")
    assert root not in jira_index.published
    access_reads(jira_index)
    if cause == "refused":
        jira_index.refused.clear()
    else:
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


@pytest.mark.parametrize("description", ["Fits.", "\0"])
def test_jira_replacement_names_the_version_the_run_handed_over_first(
    jira, jira_index, description
):
    jira_index.mode = "sync"
    jira.issue(101)
    run = jira_index.run()
    (first,) = jira_index.apply(next(run))
    restricted(jira, 101, GROUP_IDS[:1])
    jira.edit(101, description=description)
    (change,) = [change for batch in run for change in jira_index.apply(batch)]
    assert change["op"] == ("delete" if description == "\0" else "upsert")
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


@pytest.mark.parametrize("kind", ["content", "permissions", "members", "after batch"])
def test_jira_rechecks_an_issue_missing_from_catchup(jira, jira_index, kind):
    jira_index.mode = "sync"
    jira.project(2)
    jira.issue(101)
    jira_index.sync()
    jira.edit(101, summary="Edited.")
    jira.requests.clear()

    def move():
        jira.edit(101, project={"id": "2"})

    if kind == "after batch":
        stream = jira_index.run(cursor=jira_index.cursor)
        jira_index.apply(next(stream))
        move()
        for batch in stream:
            jira_index.apply(batch)
        assert not jira_index.published
        return

    def parent(method, path, *_):
        return path == "/issue/101"

    jira.after(parent, lambda: jira.after(parent, move))
    batches = list(jira_index.run(kind))
    if kind == "content":
        assert [row["op"] for b in batches for row in jira_index.apply(b)] == ["delete"]
    elif kind == "permissions":
        (record,) = [d for b in batches for d in b.documents]
        assert not record.readers and not record.containers
    else:
        assert batches[-1].last
        assert sum(path == "/issue/101" for _, path, _ in jira.requests) == 3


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

    # Same names and unchanged updated time, even on a full content pass.
    fields = jira.issues[101]["fields"]
    fields["assignee"] = jira.users["U001"]
    jira_index.sync()
    for field, role, uid in [("reporter", "author", "U001"), ("assignee", "assignee", "U002")]:
        fields[field] = jira.users[uid]
        jira_index.cursor = None
        (row,) = jira_index.sync().values()
        assert row["op"] == "upsert"
        assert row["metadata"]["connector_map"]["_fyrr_accounts"][role] == [
            f"atlassian.net:{jira.cloud}:{uid}"
        ]
        assert not jira_index.sync()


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


def test_jira_browseable_projects_by_key(jira, jira_index):
    for identity, key in enumerate(("ENG", "HR", "OPS", "HELP", "OLD", "BIN"), 1):
        jira.project(identity, key=key)
        jira.issue(identity, project=identity)
    jira.projects[4]["projectTypeKey"] = "service_desk"
    jira.projects[5]["archived"] = True
    jira.projects[6]["deleted"] = True
    jira_index.scope = {"project_keys": ["*"], "exclude": ["HR"]}
    roots = {f"jira:{jira.cloud}:issue:{i}" for i in (1, 3)}
    assert set(jira_index.sync()) == roots
    assert [
        params
        for method, path, params in jira.requests
        if path == "/project/search" and method == "GET"
    ] == [
        {"action": "browse", "status": "live", "maxResults": "100", "startAt": str(offset)}
        for offset in (0, 2, 4, 0)
    ]
    assert jira_index.listing() == roots
    # Project search can omit the type. The detail still identifies a service desk.
    search = jira.project_search
    jira.project_search = lambda params: jira.page(
        [{"id": p["id"], "key": p["key"]} for p in list(jira.projects.values())[:4]], params
    )
    assert jira_index.listing() == roots
    jira.project_search = search
    jira_index.mode = "sync"
    assert jira_index.listing() == roots
    jira_index.sync()
    skipped = json.loads(jira_index.cursor)["skipped_projects"]
    assert skipped["service"] == 1 and not skipped["configuration_error"]
    del jira.projects[4]
    jira_index.sync()
    assert "skipped_projects" not in json.loads(jira_index.cursor)
    jira_index.mode = "fixed"
    jira_index.scope = {"project_keys": ["ENG", "OPS"]}
    assert jira_index.listing() == roots
    jira.project(4, key="HELP", projectTypeKey="service_desk")
    jira_index.scope = {"project_keys": ["HELP"]}
    assert jira_index.listing() == {f"jira:{jira.cloud}:issue:4"}


@pytest.mark.parametrize(
    "scope",
    [
        {"project_keys": ["P1", "UNKNOWN"]},
        {"project_keys": ["*"], "exclude": ["UNKNOWN"]},
    ],
)
def test_jira_unknown_project_key_stops_the_first_read(jira_index, scope):
    jira_index.scope = scope
    with pytest.raises(ValueError, match="jira_project_key_unknown"):
        next(jira_index.run())


@pytest.mark.parametrize(
    "failure,error",
    [
        ("failed", "jira_http_failure"),
        ("truncated", "jira_snapshot_changed"),
        ("empty", "jira_project_list_empty"),
        ("duplicate", "jira_project_invalid"),
        ("unpaged", "jira_snapshot_invalid"),
    ],
)
def test_jira_incomplete_project_list_hands_over_nothing(jira, jira_index, failure, error):
    jira_index.scope = {"project_keys": ["*"]}
    jira_index.mode = "sync"
    for project in range(1, 4):
        jira.project(project)
        jira.issue(project, project=project)
    jira_index.sync()
    cursors = {kind: list(jira_index.run(kind))[-1].cursor for kind in ("permissions", "members")}
    cursors.update(content=jira_index.cursor, reconcile=None)
    search = jira.project_search
    if failure == "failed":
        jira.fail("/project/search", 403, times=len(cursors))
    elif failure == "empty":
        jira.projects.clear()
    elif failure == "duplicate":
        jira.projects[3] = jira.projects[2]
    elif failure == "unpaged":
        jira.project_search = lambda params: search(params)["values"]
    else:
        jira.project_search = lambda params: dict(search(params), isLast=True)
    for kind, cursor in cursors.items():
        with pytest.raises((ApiError, ValueError), match=error):
            next(jira_index.run(kind, cursor))


@pytest.mark.parametrize("kind", ["content", "permissions", "members", "reconcile"])
@pytest.mark.parametrize("change", ["excluded", "named", "typo", "reused"])
def test_jira_unproven_key_yields_nothing(jira, jira_index, change, kind):
    jira.project(1, key="ENG")
    jira.project(2, key="HR")
    jira.issue(101)
    jira.issue(202, project=2)
    if change in ("excluded", "reused"):
        jira_index.scope = {"project_keys": ["*"], "exclude": ["HR"]}
    else:
        jira_index.scope = {"project_keys": ["ENG", "HR"]}
    if kind in ("permissions", "members"):
        jira_index.mode = "sync"
    jira_index.sync()
    cursor = jira_index.cursor if kind == "content" else list(jira_index.run(kind))[-1].cursor
    if change == "typo":
        jira_index.scope = {"project_keys": ["EGN"]}
    elif change == "named":
        jira.project(1, key="ENGX")
    else:
        jira.project(2, key="PEOPLE")
        jira.edit(202, summary="Salary review")
        if change == "reused":
            jira.project(3, key="HR")
    jira.requests.clear()
    with pytest.raises(ValueError, match="jira_project_key_unknown"):
        next(jira_index.run(kind, cursor))
    assert not any(path == "/search/jql" for _, path, _ in jira.requests)


@pytest.mark.parametrize("change", ["excluded", "service", "missing_type"])
def test_jira_empty_wildcard_selection_keeps_published_issues(jira, jira_index, change):
    jira_index.scope = {"project_keys": ["*"]}
    jira.issue(101)
    jira_index.sync()
    if change == "excluded":
        jira_index.scope["exclude"] = ["P1"]
    else:
        jira.project(1, projectTypeKey="service_desk")
        if change == "missing_type":
            jira.project_search = lambda params: jira.page([{"id": "1", "key": "P1"}], params)
    for kind in ("content", "reconcile"):
        with pytest.raises(ValueError, match="jira_project_list_empty"):
            next(jira_index.run(kind, jira_index.cursor if kind == "content" else None))


@pytest.mark.parametrize("kind", ["content", "permissions", "members", "reconcile"])
def test_jira_remembers_a_lost_exclusion_when_it_returns_renamed(jira, jira_index, kind):
    jira_index.mode = "sync"
    jira_index.scope = {"project_keys": ["*"], "exclude": ["HR"]}
    jira.project(2, key="HR")
    jira.issue(101)
    cursor = list(jira_index.run(kind))[-1].cursor
    del jira.projects[2]
    cursor = list(jira_index.run(kind, cursor))[-1].cursor
    jira.project(2, key="PEOPLE")
    jira.issue(202, project=2)
    with pytest.raises(ValueError, match="jira_project_key_unknown"):
        next(jira_index.run(kind, cursor))


def test_jira_a_project_missing_from_one_catalog_keeps_its_readers(jira, jira_index):
    jira_index.mode = "sync"
    jira_index.scope = {"project_keys": ["ENG", "OPS"]}
    jira.project(1, key="ENG")
    jira.project(2, key="OPS")
    jira.issue(202, project=2)
    jira_index.sync()
    cursor = list(jira_index.run("permissions"))[-1].cursor
    # The first snapshot and its boundary check agree, but Browse has returned.
    project = jira.projects.pop(2)
    jira.after(lambda m, p, a, b: p == "/project/search", lambda: None)
    jira.after(
        lambda m, p, a, b: p == "/project/search", lambda: jira.projects.update({2: project})
    )
    with pytest.raises(ValueError, match="jira_project_changed_during_read"):
        next(jira_index.run("permissions", cursor))
