"""One read per project, catalog and unchanged issue: the requests a run
makes, and the readers it hands over, which match the reference in
`golden/readers.json` (written by the connector of #799, before the reads
of #762's last items were cut)."""

import json
import os
import re
from collections import Counter
from pathlib import Path

import pytest

from fyrr_connectors.arrow import rows_to_json
from fyrr_connectors.jira.client import ApiError

GOLDEN = Path(__file__).parent / "golden/readers.json"


def _workspace(jira, issues=100):
    """Browse through a group, an application role, a project role, the lead
    (an account no other holder grants) and the reporter; a security level;
    comments restricted by role and by group name."""
    jira.page_size = 100
    for number in range(2, 6):
        jira.user(f"U00{number}")
    jira.group("g1", ["U001", "U002", "U003"])
    jira.group("g2", ["U001", "U004"])
    jira.applications = [{"key": "jira-software", "groupDetails": [{"groupId": "g1"}]}]
    # The lead reads through the lead holder alone.
    jira.projects[1]["lead"] = jira.users["U005"]
    jira.schemes[1] = [
        {"permission": "BROWSE_PROJECTS", "holder": holder}
        for holder in (
            {"type": "group", "value": "g1"},
            {"type": "applicationRole", "parameter": "jira-software"},
            {"type": "projectRole", "value": "10"},
            {"type": "projectLead"},
            {"type": "reporter"},
        )
    ]
    jira.levels[1][20] = [
        {"type": "group", "value": "g2"},
        {"type": "applicationRole", "parameter": ""},
    ]
    for number in range(issues):
        issue = 1000 + number
        jira.issue(issue, security={"id": "20"} if number % 3 == 0 else None)
        if number % 5 == 0:
            jira.comment(
                issue, 5000 + number, "By role.", visibility={"type": "role", "value": "Readers"}
            )
        if number % 7 == 0:
            jira.comment(
                issue, 6000 + number, "By group.", visibility={"type": "group", "value": "Group g2"}
            )


def _counts(jira):
    return Counter(re.sub(r"\d+", "N", path) for _, path, _ in jira.requests)


def _run(jira, jira_index, kind):
    del jira.requests[:]
    return list(jira_index.run(kind)), _counts(jira)


def test_jira_readers_match_the_reference(jira, jira_index):
    jira_index.mode = "sync"
    _workspace(jira, issues=30)
    # The issues predate the window of the next pass, as on a real tenant.
    jira.clock += 1000
    content, _ = _run(jira, jira_index, "content")
    for batch in content:
        jira_index.apply(batch)
    permissions, _ = _run(jira, jira_index, "permissions")
    members, _ = _run(jira, jira_index, "members")
    listing, _ = _run(jira, jira_index, "reconcile")
    # U003, who reads through the Browse group, leaves it; the next
    # permissions and members reads.
    jira.clock += 1000
    jira.group("g1", ["U001", "U002"])
    changed = list(jira_index.run("permissions", permissions[-1].cursor))
    regrouped = list(jira_index.run("members"))
    found = {
        "content": sorted(
            [
                row["root_id"],
                row["source_revision"],
                row["readers"],
                [s.get("readers") for s in row["sections"]],
            ]
            for batch in content
            for row in rows_to_json(batch.changes)
        ),
        "documents": sorted(
            [d.root_id, d.permission_revision, list(d.readers), list(d.containers)]
            for batch in permissions
            for d in batch.documents
        ),
        "grants": sorted(
            [g.container_id, g.permission_revision, list(g.readers)]
            for batch in permissions
            for g in batch.container_grants
        ),
        "groups": sorted([g.id, sorted(g.members)] for batch in members for g in batch.groups),
        "users": sorted([u.id, u.active] for batch in members for u in batch.users),
        "listed": sorted(root for batch in listing for root in batch.root_ids),
        "changed_documents": sorted(
            [d.root_id, d.permission_revision, list(d.readers), list(d.containers)]
            for batch in changed
            for d in batch.documents
        ),
        "changed_groups": sorted(
            [g.id, sorted(g.members)] for batch in regrouped for g in batch.groups
        ),
    }
    if os.environ.get("FYRR_UPDATE_GOLDEN"):
        GOLDEN.write_text(json.dumps(found, indent=1) + "\n")
    assert json.loads(GOLDEN.read_text()) == found


def test_jira_a_run_reads_each_project_and_catalog_once(jira, jira_index):
    """100 issues. Each project, application-role list, group name and role
    catalog is read once and once more before anything is handed over:
    content reads it again before its batch and before its final cursor. A
    catalog that fits one page is read once; each comment list here does.
    Members builds its groups from the projects and published bindings: it
    reads its candidate issues only to check their published visibility, and
    resolves no group name and no role catalog. The listing's second pass
    reads no unchanged issue: one search reconciled for their IDs stands in."""
    jira_index.mode = "sync"
    _workspace(jira)
    content, counts = _run(jira, jira_index, "content")
    assert counts["/project/N"] == 3
    assert counts["/project/N/role"] == 3
    assert counts["/group/bulk"] == 3
    assert counts["/applicationrole"] == 3
    assert counts["/issue/N/comment"] == 100
    for batch in content:
        jira_index.apply(batch)
    _, counts = _run(jira, jira_index, "permissions")
    assert counts["/project/N"] == 2
    assert counts["/applicationrole"] == 2
    assert counts["/project/N/role"] == 2
    assert counts["/group/bulk"] == 2
    _, counts = _run(jira, jira_index, "members")
    assert counts["/project/N"] == 2
    assert counts["/applicationrole"] == 2
    assert not counts["/group/bulk"] and not counts["/project/N/role"]
    _, listing = _run(jira, jira_index, "reconcile")
    assert listing["/issue/N"] == 100
    assert listing["/project/N"] == 3
    assert listing["/search/jql"] == 4


def _two_projects(jira):
    jira.project(2)
    jira.issue(101)
    jira.issue(201, project=2)
    jira.issue(202, project=2)


def _get(path):
    return lambda method, request, params, body: method == "GET" and request == path


@pytest.mark.parametrize("kind", ["content", "permissions"])
def test_jira_a_project_archived_during_a_run_hands_over_nothing_read_under_it(
    jira, jira_index, kind
):
    jira_index.mode = "sync"
    jira_index.scope = {"projects": [1, 2]}
    _two_projects(jira)
    jira.after(_get("/issue/202"), lambda: jira.projects[2].update(archived=True))
    run = jira_index.run(kind)
    with pytest.raises(ValueError, match="jira_project_changed_during_read"):
        next(run)


@pytest.mark.parametrize("kind", ["content", "permissions"])
def test_jira_a_group_name_that_moves_during_a_run_hands_over_nothing(jira, jira_index, kind):
    jira_index.mode = "sync"
    jira.group("g2", ["U001"])
    jira.issue(101)
    jira.comment(101, 201, "By group.", visibility={"type": "group", "value": "Group g2"})
    jira.issue(102)
    jira.comment(102, 202, "By group.", visibility={"type": "group", "value": "Group g2"})

    def rename():
        jira.groups["g2"]["name"] = "Retired"
        jira.group("g3", ["U001"])
        jira.groups["g3"]["name"] = "Group g2"

    asked = []

    def resolved(method, path, params, body):
        # The first resolution is one page; the name moves after it.
        asked.extend([path] if path == "/group/bulk" else [])
        return len(asked) == 1

    jira.after(resolved, rename)
    with pytest.raises(ValueError, match="jira_policy_catalog_changed"):
        next(jira_index.run(kind))


def test_jira_an_application_role_that_moves_during_a_run_hands_over_nothing(jira, jira_index):
    jira_index.mode = "sync"
    jira.group("g2", ["U001"])
    jira.applications = [{"key": "jira-software", "groupDetails": [{"groupId": "g1"}]}]
    jira.schemes[1] = [
        {
            "permission": "BROWSE_PROJECTS",
            "holder": {"type": "applicationRole", "parameter": "jira-software"},
        }
    ]
    jira.issue(101)
    jira.after(
        lambda method, path, params, body: path == "/applicationrole",
        lambda: jira.applications[0].update(groupDetails=[{"groupId": "g2"}]),
    )
    with pytest.raises(ValueError, match="jira_policy_catalog_changed"):
        next(jira_index.run("permissions"))


def test_jira_a_listing_drops_a_project_archived_during_a_pass(jira, jira_index):
    jira_index.scope = {"projects": [1, 2]}
    _two_projects(jira)
    jira.after(_get("/issue/201"), lambda: jira.projects[2].update(archived=True))
    assert jira_index.listing() == {"jira:" + jira.cloud + ":issue:101"}


def test_jira_a_listing_reads_again_an_issue_edited_between_its_passes(jira, jira_index):
    for issue in (101, 102, 103):
        jira.issue(issue)
    jira.after(_get("/issue/103"), lambda: jira.edit(101, summary="Edited."))
    assert len(jira_index.listing()) == 3
    reads = Counter(path for _, path, _ in jira.requests if path.startswith("/issue/"))
    assert reads == {"/issue/101": 2, "/issue/102": 1, "/issue/103": 1}


def test_jira_seat_counts_and_role_order_are_no_change_of_application_roles(jira, jira_index):
    jira_index.mode = "sync"
    jira.group("g2", ["U001"])
    jira.applications = [
        {"key": "jira-software", "groupDetails": [{"groupId": "g1"}], "userCount": 1},
        {"key": "jira-core", "groupDetails": [{"groupId": "g2"}], "userCount": 1},
    ]
    jira.schemes[1] = [
        {"permission": "BROWSE_PROJECTS", "holder": {"type": "applicationRole", "parameter": ""}}
    ]
    jira.issue(101)

    def churn():
        jira.applications.reverse()
        for app in jira.applications:
            app.update(userCount=app["userCount"] + 1, remainingSeats=7)

    for kind in ("permissions", "members"):
        jira.after(lambda method, path, params, body: path == "/applicationrole", churn)
        assert list(jira_index.run(kind))


@pytest.mark.parametrize(
    ("holder", "refusal"),
    [
        ({"type": "group", "parameter": "No such group"}, "jira_group_identity_unproven"),
        (
            {"type": "applicationRole", "parameter": "jira-none"},
            "jira_application_identity_unproven",
        ),
        ({"type": "projectRole"}, "jira_id_invalid"),
        # Jira has no role 99, no group "gone": reading them answers 404.
        ({"type": "projectRole", "value": "99"}, "jira_http_failure"),
        ({"type": "group", "value": "gone"}, "jira_http_failure"),
        ({"type": "applicationRole", "parameter": "jira-gone"}, "jira_http_failure"),
        ({"type": "groupCF", "value": "customfield_10050"}, "jira_http_failure"),
    ],
)
def test_jira_content_refuses_a_holder_that_permissions_refuse(jira, jira_index, holder, refusal):
    jira_index.mode = "sync"
    jira.applications = [{"key": "jira-gone", "groupDetails": [{"groupId": "gone"}]}]
    jira.schemes[1] = [{"permission": "BROWSE_PROJECTS", "holder": holder}]
    jira.issue(101, customfield_10050={"groupId": "gone"})
    for kind in ("content", "permissions"):
        with pytest.raises((ValueError, ApiError), match=refusal):
            next(jira_index.run(kind))


def test_jira_a_comment_role_jira_does_not_have_is_refused_by_content(jira, jira_index):
    jira_index.mode = "sync"
    jira.issue(101)
    jira.comment(101, 201, "By role.", visibility={"type": "role", "identifier": "99"})
    for kind in ("content", "permissions"):
        with pytest.raises(ApiError, match="jira_http_failure"):
            next(jira_index.run(kind))


def test_jira_a_group_renamed_between_content_batches_stops_the_next(jira, jira_index):
    from fyrr_connectors.connector import Limits

    jira_index.mode = "sync"
    jira.group("g2", ["U001"])
    for issue in (101, 102, 103):
        jira.issue(issue, summary="x" * 6000)
        jira.comment(
            issue, issue + 100, "By group.", visibility={"type": "group", "value": "Group g2"}
        )
    # One issue per batch, all in one chunk: the second batch is cut before
    # the third issue, not at the end of the chunk.
    jira_index.limits = Limits(max_rows=100, max_bytes=12_000, document_max_bytes=65536)
    run = jira_index.run()
    first = next(run)
    assert len(rows_to_json(first.changes)) == 1
    jira.groups["g2"]["name"] = "Retired"
    jira.group("g3", ["U001"])
    jira.groups["g3"]["name"] = "Group g2"
    with pytest.raises(ValueError, match="jira_policy_catalog_changed"):
        next(run)


def _lagging(jira):
    """A search index that still shows issue 101 as it is now, unless a
    search reconciles 101."""
    stale = json.loads(json.dumps(jira.issues[101]))
    search = jira.search

    def answer(body):
        found = search(body)
        if 101 in body.get("reconcileIssues", []):
            return found
        jql = body["jql"]
        one = re.findall(r"\bid\s*=\s*(\d+)", jql)
        some = re.findall(r"\bid\s+in\s*\(([^)]*)\)", jql)
        if (one and int(one[-1]) != 101) or (some and 101 not in map(int, some[-1].split(","))):
            return found
        issues = [issue for issue in found["issues"] if int(issue["id"]) != 101]
        found["issues"] = sorted([*issues, stale], key=lambda issue: int(issue["id"]))
        return found

    jira.search = answer


def test_jira_a_listing_does_not_take_a_lagging_search_hint(jira, jira_index):
    jira.project(2)
    for issue in (101, 102):
        jira.issue(issue)
    _lagging(jira)
    jira.after(_get("/issue/102"), lambda: jira.edit(101, project={"id": "2"}))
    with pytest.raises(ValueError, match="jira_issue_project_changed"):
        jira_index.listing()


def test_jira_a_listing_reads_again_an_issue_a_reconciled_search_shows_edited(jira, jira_index):
    for issue in (101, 102):
        jira.issue(issue)
    _lagging(jira)
    jira.after(_get("/issue/102"), lambda: jira.edit(101, summary="Edited."))
    assert len(jira_index.listing()) == 2
    reads = Counter(path for _, path, _ in jira.requests if path.startswith("/issue/"))
    assert reads == {"/issue/101": 2, "/issue/102": 1}


def test_jira_a_project_archived_while_unchanged_issues_are_read_fails_the_sync(jira, jira_index):
    """Its issues were passed over as unchanged on the cached project read;
    the final cursor must not move past the archive."""
    jira_index.scope = {"projects": [1, 2]}
    _two_projects(jira)
    jira_index.sync()
    jira.after(_get("/issue/101"), lambda: jira.projects[2].update(archived=True))
    with pytest.raises(ValueError, match="jira_project_changed_during_read"):
        jira_index.sync()


def test_jira_a_listing_whose_project_is_archived_after_its_second_search_does_not_complete(
    jira, jira_index
):
    for issue in (101, 102):
        jira.issue(issue)
    searches = []

    def second(method, path, params, body):
        searches.extend([path] if path == "/search/jql" and "id in" not in body["jql"] else [])
        return len(searches) == 2

    jira.after(second, lambda: jira.projects[1].update(archived=True))
    with pytest.raises(ValueError, match="jira_listing_did_not_converge"):
        jira_index.listing()


def test_jira_role_catalog_urls_may_name_the_project_by_key(jira, jira_index):
    """Jira may answer the role catalog with `/project/P1/role/10`; a role
    holder and a comment restricted by role ID read the role itself."""
    jira_index.mode = "sync"
    jira.schemes[1] = [
        {"permission": "BROWSE_PROJECTS", "holder": {"type": "projectRole", "value": "10"}}
    ]
    jira.issue(101)
    jira.comment(101, 201, "By role.", visibility={"type": "role", "identifier": "10"})
    answer = jira.answer

    def by_key(path, params, body):
        found = answer(path, params, body)
        if path == "/project/1/role":
            found = {
                name: url.replace("/project/1/", "/project/P1/") for name, url in found.items()
            }
        return found

    jira.answer = by_key
    for kind in ("content", "permissions"):
        assert list(jira_index.run(kind))


@pytest.mark.parametrize(
    ("change", "refusal"),
    [
        (lambda jira: jira.roles[1][10].update(id=20), "jira_role_identity_mismatch"),
        (
            lambda jira: jira.roles[1][10]["actors"].append(
                {"type": "atlassian-group-role-actor", "actorGroup": {"name": "Deleted"}}
            ),
            "jira_group_identity_unproven",
        ),
    ],
    ids=["role-id-mismatch", "deleted-group-actor"],
)
def test_jira_content_refuses_a_browse_role_permissions_refuse(jira, jira_index, change, refusal):
    jira_index.mode = "sync"
    jira.schemes[1] = [
        {"permission": "BROWSE_PROJECTS", "holder": {"type": "projectRole", "value": "10"}}
    ]
    jira.issue(101)
    change(jira)
    for kind in ("content", "permissions"):
        with pytest.raises(ValueError, match=refusal):
            next(jira_index.run(kind))


def test_jira_a_comment_list_that_fits_one_page_is_read_once(jira, jira_index):
    """A catalog that states its total and fits one page has no boundary to
    move. One that spans pages is still read again from its first page."""
    jira.issue(101)
    jira.issue(102)
    jira.comment(101, 201, "One.")
    for number in range(3):
        jira.comment(102, 301 + number, f"Comment {number}.")
    jira_index.sync()
    reads = Counter(path for _, path, _ in jira.requests if path.endswith("/comment"))
    # Two canonical reads of each issue; three pages for 102's three comments.
    assert reads == {"/issue/101/comment": 1, "/issue/102/comment": 3}


def _passes(jira_index, kind, cursor):
    """One pass of `kind` from `cursor`, applied; its last cursor."""
    batches = list(jira_index.run(kind, cursor))
    if kind == "content":
        for batch in batches:
            jira_index.apply(batch)
    return batches, batches[-1].cursor


@pytest.mark.parametrize(("mode", "kind"), [("fixed", "content"), ("sync", "content")])
def test_jira_the_rescan_leaves_known_unchanged_issues_to_the_rotation(
    jira, jira_index, mode, kind
):
    """Content passes run every few minutes; the one 12 hours after the last
    rescan rescans. It reads an issue the index does not know and one edited
    since, and of the known unchanged issues only the one its rotation reads.
    (The permissions rescan reads every issue: it cannot see the binding its
    last grant applied.)"""
    jira_index.mode = mode
    for identity in range(101, 121):
        jira.issue(identity)
    jira.clock += 1000
    jira_index.sync()
    _, cursor = _passes(jira_index, kind, jira_index.cursor)
    jira.clock += 43_000
    _, cursor = _passes(jira_index, kind, cursor)
    jira.clock += 300
    missed = "jira:" + jira.cloud + ":issue:115"
    jira_index.revisions.pop(missed)
    jira.edit(118, summary="Edited.")
    del jira.requests[:]
    batches, _ = _passes(jira_index, kind, cursor)
    read = {int(p.split("/")[2]) for _, p, _ in jira.requests if re.fullmatch(r"/issue/\d+", p)}
    assert {115, 118} <= read
    assert len(read - {115, 118}) <= 1, "the rotation reads one known issue"
    if kind == "content":
        handed = {row["root_id"] for b in batches for row in rows_to_json(b.changes)}
        assert missed in handed


def test_jira_members_reads_issues_only_to_check_their_visibility(jira, jira_index):
    """Members reads its candidate issues and their comments to refuse a
    stale published visibility, but resolves no comment target and reads no
    role catalog: its groups come from the projects and published bindings."""
    jira_index.mode = "sync"
    _workspace(jira, issues=10)
    for batch in jira_index.run():
        jira_index.apply(batch)
    _, counts = _run(jira, jira_index, "members")
    assert counts["/issue/N"] == 20
    assert not counts["/group/bulk"] and not counts["/project/N/role"]


def test_jira_a_new_comment_target_waits_for_content_and_members(jira, jira_index):
    """A comment restricted after its issue was published makes members
    refuse, as a stale visibility. Once content publishes it, the next
    members read has the target's group."""
    jira_index.mode = "sync"
    jira.group("g2", ["U001"])
    jira.issue(101)
    jira_index.sync()
    jira.comment(101, 201, "By group.", visibility={"type": "group", "identifier": "g2"})
    with pytest.raises(ValueError, match="jira_published_visibility_stale"):
        list(jira_index.run("members"))
    jira_index.sync()
    groups = {g.id for b in jira_index.run("members") for g in b.groups}
    assert any(":policy:1:none:" in g and not g.endswith(":none") for g in groups)


def test_jira_a_level_no_published_issue_carries_waits_for_content(jira, jira_index):
    """Members builds the groups of the published bindings: a level that only
    an unpublished issue carries has no group until content publishes it."""
    jira_index.mode = "sync"
    jira.levels[1][20] = [{"type": "group", "value": "g1"}]
    jira.issue(101)
    jira_index.sync()
    jira.issue(102, security={"id": "20"})

    def levels():
        return {
            g.id for b in jira_index.run("members") for g in b.groups if ":policy:1:20:" in g.id
        }

    assert not levels()
    jira_index.sync()
    assert levels()


@pytest.mark.parametrize("change", ["level", "project"])
def test_jira_the_rescan_reads_an_issue_moved_without_its_time_moving(jira, jira_index, change):
    """Issue 110 moves to another level or project and its `updated` stays:
    the content rescan reads it because the search no longer places it where
    its published binding does."""
    jira.project(2)
    jira_index.scope = {"projects": [1, 2]}
    jira.levels[1][20] = [{"type": "group", "value": "g1"}]
    jira.levels[1][21] = [{"type": "group", "value": "g1"}]
    for identity in range(101, 121):
        jira.issue(identity, security={"id": "20"})
    jira.clock += 1000
    jira_index.sync()
    jira.clock += 43_000
    jira_index.sync()
    if change == "level":
        jira.issues[110]["fields"]["security"] = {"id": "21"}
    else:
        jira.issues[110]["fields"].update(project={"id": "2"}, security=None)
        jira.issues[110]["key"] = "P2-110"
    jira.clock += 300
    del jira.requests[:]
    changes = jira_index.sync()
    assert any(p == "/issue/110" for _, p, _ in jira.requests)
    assert f"jira:{jira.cloud}:issue:110" in changes
