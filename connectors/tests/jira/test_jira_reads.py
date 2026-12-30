"""One read per project, catalog and unchanged issue: the requests a run
makes, and the readers it hands over, which match the reference in
`golden/readers.json` (written by the connector before these reads were
shared)."""

import json
import os
import re
import threading
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path

import pytest

from fyrr_connectors.arrow import rows_to_json
from fyrr_connectors.jira.client import ApiError
from fyrr_connectors.jira.feeds import Cursor, IssueBinding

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
    content, content_calls = _run(jira, jira_index, "content")
    permissions, permissions_calls = _run(jira, jira_index, "permissions")
    members, members_calls = _run(jira, jira_index, "members")
    listing, listing_calls = _run(jira, jira_index, "reconcile")
    assert [
        c.total() for c in (content_calls, permissions_calls, members_calls, listing_calls)
    ] == [152, 149, 149, 38]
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
    }
    if os.environ.get("FYRR_UPDATE_GOLDEN"):
        GOLDEN.write_text(json.dumps(found, indent=1) + "\n")
    expected = json.loads(GOLDEN.read_text())
    # A full pass over the pre-account revisions must not rewrite any issue.
    jira_index.revisions = {root: revision for root, revision, *_ in expected["content"]}
    assert not jira_index.sync()
    # Fresh documents include account IDs in the digest. Their permission
    # bindings and readers must still match the original reference exactly.
    for rows in (expected["content"], found["content"]):
        for row in rows:
            row[1] = row[1].split(":", 1)[1]
    assert expected == found


def test_jira_a_run_reads_each_project_and_catalog_once(jira, jira_index):
    """100 issues. Each project, application-role list, group name and role
    catalog is read once and once more before anything is handed over:
    content reads it again before its batch and before its final cursor. A
    snapshot read is a page and its recheck. The listing's second pass reads
    no unchanged issue: one search reconciled for their IDs stands in."""
    jira_index.mode = "sync"
    _workspace(jira)
    _, content = _run(jira, jira_index, "content")
    assert content["/project/N"] == 3
    assert content["/project/N/role"] == 3
    assert content["/group/bulk"] == 6
    assert content["/applicationrole"] == 3
    for kind in ("permissions", "members"):
        _, counts = _run(jira, jira_index, kind)
        assert counts["/project/N"] == 2
        assert counts["/applicationrole"] == 2
        assert counts["/project/N/role"] == 2
        assert counts["/group/bulk"] == 4
    _, listing = _run(jira, jira_index, "reconcile")
    assert listing["/issue/N"] == 100
    assert listing["/project/N"] == 2
    assert listing["/project/N/permissionscheme"] == 1
    assert listing["/search/jql"] == 4


def _issues_read(jira, jira_index, kind, cursor):
    """The issues a run reads, and the cursor it ends with."""
    del jira.requests[:]
    batches = list(jira_index.run(kind, cursor))
    reads = {path.split("/")[2] for _, path, _ in jira.requests if path.startswith("/issue/")}
    return {int(identity) for identity in reads}, batches[-1].cursor


@pytest.mark.parametrize("mode", ["fixed", "sync"])
def test_jira_large_jql_selection_keeps_incremental_reads(jira, jira_index, mode):
    jira_index.mode = mode
    jira_index.scope = {"jql": "status != Closed"}
    for identity in range(101, 109):
        jira.issue(identity)
    jira.clock += 901
    jira_index.sync()
    body = json.loads(jira_index.cursor)
    if mode == "fixed":
        assert "projects" not in body
    state = Cursor.decode(jira_index.cursor, body["scope"][2:])
    if mode == "sync":
        state.projects = dict.fromkeys(range(2, 20002), "team_managed")
        state.projects[1] = ""
    cursor = state.encode()
    for _ in range(2):
        jira.clock += 901
        read, cursor = _issues_read(jira, jira_index, "content", cursor)
        assert len(read) == 1
        assert json.loads(cursor)["full"] == state.full
        if mode == "sync":
            assert json.loads(cursor)["skipped_projects"]["team_managed"] == 20000


@pytest.mark.parametrize("kind", ["content", "permissions", "members"])
def test_jira_a_full_pass_of_members_leaves_known_issues_to_the_rotation(jira, jira_index, kind):
    """Twelve hours of runs, one every hour; then the full pass is due. That
    of members reads what is unknown or changed and its share of the rotation.
    Content and permissions read every issue: permissions name one that
    returned with an old `updated`, which content brought back just before
    them, and fail on an issue whose restricted comment went silently until
    content has read it."""
    jira_index.mode = "sync"
    _workspace(jira, issues=48)
    jira.archive(1003)
    jira.archive(1005)
    jira.clock += 300
    jira_index.sync()
    _, cursor = _issues_read(jira, jira_index, kind, None)
    for _ in range(11):
        jira.clock += 3600
        jira_index.sync()
        read, cursor = _issues_read(jira, jira_index, kind, cursor)
        assert len(read) == 4
    jira.unarchive(1003)
    jira.delete_comment(1010, 5010)
    # Dated a minute before the last run, whose search did not show it yet.
    late = datetime.fromtimestamp(jira.clock - 60, UTC).isoformat()
    jira.issues[1041]["fields"]["updated"] = late
    jira.edit(1040)
    jira.clock += 3600
    if kind != "content":
        jira_index.sync()
    jira.unarchive(1005)
    jira.after(lambda method, path, *_: path == "/search/jql", lambda: jira.edit(1042))
    read, _ = _issues_read(jira, jira_index, kind, cursor)
    if kind == "members":
        assert {1005, 1040, 1041, 1042} <= read and 1003 not in read
        assert len(read) <= 8
    else:
        assert read == set(range(1000, 1048))


def test_jira_eight_issues_are_read_at_once_and_handed_over_in_order(jira, jira_index):
    """Their project, which a JQL scope does not name, is read once."""
    for issue in range(101, 109):
        jira.issue(issue)
    jira_index.scope = {"jql": "project = 1"}
    together, handle, begun = threading.Barrier(8, timeout=5), jira.handle, set()

    def meeting(method, url, *request):
        if re.search(r"/issue/\d+$", url) and url not in begun:
            begun.add(url)
            together.wait()
        if url.endswith("/project/1"):
            # Time for the other readers to ask for it, too.
            threading.Event().wait(0.05)
        return handle(method, url, *request)

    jira.handle = meeting
    (changes, _) = list(jira_index.run())
    roots = [row["root_id"].rsplit(":", 1)[1] for row in rows_to_json(changes.changes)]
    assert roots == [str(issue) for issue in range(101, 109)]
    # And again before each of the two batches.
    assert _counts(jira)["/project/N"] == 3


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


def test_jira_a_project_that_answers_again_during_a_run_keeps_its_readers(jira, jira_index):
    jira_index.mode = "sync"
    jira_index.scope = {"projects": [1, 2]}
    _two_projects(jira)
    jira.fail("/project/2", status=404)
    with pytest.raises(ValueError, match="jira_project_changed_during_read"):
        next(jira_index.run("permissions"))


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
        # The first resolution is a page and its recheck; the name moves after it.
        asked.extend([path] if path == "/group/bulk" else [])
        return len(asked) == 2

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


@pytest.mark.parametrize("mode", ["fixed", "sync"])
def test_jira_a_listing_drops_a_project_archived_during_a_pass(jira, jira_index, mode):
    jira_index.mode = mode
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


def test_jira_project_key_uses_the_numeric_issue_path(jira, jira_index):
    jira.project(1, key="ENG")
    for identity in range(101, 104):
        jira.issue(identity)
    numeric, requests = _run(jira, jira_index, "content")
    jira_index.scope = {"project_keys": ["ENG"]}
    keyed, counts = _run(jira, jira_index, "content")
    assert counts.pop("/project/search") == 2
    assert counts == requests
    assert counts["/issue/N"] == counts["/issue/N/comment"] == 6
    for row, original in zip(
        rows_to_json(keyed[0].changes), rows_to_json(numeric[0].changes), strict=True
    ):
        # The named revision also proves the key to a first listing.
        binding = IssueBinding.from_revision(row["source_revision"])
        assert binding.project_key == "ENG"
        digest = row["source_revision"].split(":")[0]
        row["source_revision"] = replace(binding, project_key=None).revision(digest)
        assert row == original
    # A configured change resets the cursor even when the IDs stay the same.
    jira.clock += 901
    jira.project(2, key="HR")
    jira_index.scope = {"project_keys": ["*"], "exclude": ["HR"]}
    _, end = _issues_read(jira, jira_index, "content", keyed[-1].cursor)
    assert json.loads(end)["full"] == jira.clock
    jira.clock += 901
    jira_index.scope.pop("exclude")
    _, end = _issues_read(jira, jira_index, "content", end)
    assert json.loads(end)["full"] == jira.clock


@pytest.mark.parametrize(
    "scope,key,searches",
    [
        ({"projects": [1]}, "7b61708410c1154e559fde3f4dcdaa88274b6cb7ff7d4160dc91f70d28e3e7da", 3),
        (
            {"jql": "project = 1"},
            "34f9e7bcc468e70a18eb656d5be178e67fa5602f0ce1028b0313d40b02a24b26",
            5,
        ),
    ],
)
def test_jira_pre_project_keys_cursor_and_requests(jira, jira_index, scope, key, searches):
    jira_index.scope = scope
    jira.project(1, key="ENG")
    for identity in range(101, 104):
        jira.issue(identity)
    jira.clock += 901
    assert set(jira_index.sync()) == {f"jira:{jira.cloud}:issue:{i}" for i in range(101, 104)}
    # Captured from the last build before project discovery.
    cursor = Cursor("2:" + key, full=jira.clock, step=jira.clock, updated=jira.clock).encode()
    assert jira_index.cursor == cursor
    jira.clock += 901
    read, _ = _issues_read(jira, jira_index, "content", cursor)
    assert read == {101}
    assert _counts(jira) == {
        "/_edge/tenant_info": 1,
        "/serverInfo": 1,
        "/project/N": 2,
        "/issue/N": 2,
        "/issue/N/comment": 2,
        "/search/jql": searches,
    }


@pytest.mark.parametrize("kind", ["content", "permissions", "members"])
def test_jira_new_project_keeps_the_search_window(jira, jira_index, kind):
    jira_index.mode = "sync"
    jira_index.scope = {"project_keys": ["*"]}
    for identity in range(101, 106):
        jira.issue(identity)
    jira.clock += 901
    jira_index.sync()
    cursor = list(jira_index.run(kind))[-1].cursor
    jira.clock += 901
    jira.project(2)
    jira.issue(201, project=2)
    jira.issue(202, project=2, updated=jira.issues[101]["fields"]["updated"])
    read, end = _issues_read(jira, jira_index, kind, cursor)
    assert read == {102, 201}
    assert json.loads(end)["full"] == json.loads(cursor)["full"]
    jira.clock += 43200
    assert 202 in _issues_read(jira, jira_index, kind, end)[0]
