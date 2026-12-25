"""GitLab REST through the installed provider, including complete listings."""

import json
import sys
from contextlib import contextmanager
from dataclasses import asdict
from datetime import UTC, datetime
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit

GROUP = {"group_id": 9}
PRIVATE = {
    "id": 42,
    "path_with_namespace": "group/repo",
    "visibility": "private",
    "issues_access_level": "private",
    "merge_requests_access_level": "enabled",
    "repository_access_level": "private",
}
MEMBER = {"state": "active", "locked": False, "access_level": 20, "expires_at": None}


@contextmanager
def server_fixture():
    calls = []
    responses: dict[tuple[str, tuple[str, ...]], tuple] = {}

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            calls.append(url.path)
            query = parse_qs(url.query)
            page = query.pop("page", [])
            expected = {
                "scope": ["all"],
                "order_by": ["created_at"],
                "sort": ["asc"],
                "per_page": ["100"],
            }
            if url.path.endswith("/issues"):
                expected["confidential"] = ["false"]
            if url.path.endswith("/members/all"):
                expected = {"state": ["active"], "per_page": ["100"]}
            if url.path == "/api/v4/groups/9/projects":
                expected = {
                    "include_subgroups": ["true"],
                    "with_shared": ["false"],
                    "order_by": ["id"],
                    "sort": ["asc"],
                    "per_page": ["100"],
                }
            if not page:
                expected = {}
            if self.headers.get("PRIVATE-TOKEN") != "test-token" or query != expected:
                return self.send_json(400, {})
            result = responses.get((url.path, tuple(page)))
            if result is None:
                return self.send_json(404, {})
            status, rows, headers = result
            headers = {k: v() if callable(v) else v for k, v in headers.items() if v is not None}
            self.send_json(status, rows() if callable(rows) else rows, headers)

    with Serving(Handler) as server:
        settings = {"token": {"env": "FYRR_TEST_GITLAB"}, "api_endpoint": server.endpoint}

        def respond(feed, items, page=1, project=42, status=200, **headers):
            path = f"/api/v4/projects/{project}/{feed}".rstrip("/")
            if feed == "projects":
                path = "/api/v4/groups/9/projects"
            responses[path, (str(page),) if feed else ()] = (
                status,
                items,
                {"X-Page": str(page), "X-Next-Page": "", **headers},
            )

        issue = {
            "id": 7,
            "project_id": 42,
            "title": "Čas",
            "description": "修正",
            "web_url": f"{server.endpoint}/group/repo/-/issues/1",
            "state": "closed",
            "updated_at": "2026-03-01T10:00:00Z",
            "confidential": False,
        }
        mr = {
            **issue,
            "target_project_id": 42,
            "source_project_id": 99,
            "title": "Fix",
            "description": None,
            "state": "merged",
            "web_url": f"{server.endpoint}/group/repo/-/merge_requests/1",
        }
        del mr["confidential"]
        respond("issues", [issue])
        respond("merge_requests", [mr])
        respond("", PRIVATE)
        respond("members/all", [{**MEMBER, "id": 101}])
        yield settings, respond, issue, mr, calls


if __name__ == "__main__":
    # scripts/diff-vs-main runs the same project through the writer.
    with server_fixture() as (settings, *_):
        print(json.dumps({"endpoint": settings["api_endpoint"]}), flush=True)
        sys.stdin.read()


@pytest.fixture
def api(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_GITLAB", "test-token")
    with server_fixture() as fixture:
        yield fixture


def synced(settings, known, scope=GROUP):
    chunks = iter([list(known.items())])
    source = dict(
        source_id="docs",
        provider="gitlab",
        permissions="sync",
        settings=settings,
        scope=scope,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    return runtime.open_connector(
        source, revision_view=(lambda roots: known, lambda: next(chunks, []))
    )


@pytest.fixture
def gitlab(api):
    settings, respond, issue, mr, _ = api

    def sync(kind, known=None):
        scope = {"project_id": 42}
        if known is not None:
            return synced(settings, known, scope).run(kind, None)
        return testkit.run_sync(
            "gitlab", kind, settings=settings, scope=scope, permissions="fixed", readers=["grp:dev"]
        )

    return sync, respond, issue, mr


def test_project_documents_and_visibility(gitlab):
    sync, respond, issue, mr = gitlab
    hidden = [{**issue, "id": n, "confidential": True, "title": "secret"} for n in range(8, 108)]
    next_url = urlsplit(issue["web_url"]).netloc + "/api/v4/projects/42/issues?page=2"
    link = {"X-Next-Page": "2", "Link": f'<http://{next_url}>; rel="next"'}
    respond("issues", hidden, **link, **{"X-Total": "101", "X-Total-Pages": "2"})
    # Issue 108 joined at the end after the first page.
    joined = {**hidden[0], "id": 108}
    respond("issues", [issue, joined], page=2, **{"X-Total": "102", "X-Total-Pages": "2"})
    respond("merge_requests", [mr, {**mr, "id": 8, "internal": True, "title": "secret"}])
    content = sync("content")
    first, second = [row for part in content.documents for row in part["body"]["changes"]]
    assert first["root_id"] == "gitlab:project:42:issue:7"
    assert first["sections"][0]["text"] == "Čas\n\n修正"
    assert first["metadata"]["source_uri"] == issue["web_url"]
    assert second["root_id"] == "gitlab:project:42:merge-request:7"
    assert second["metadata"]["status"] == "merged"
    assert second["sections"][0]["text"] == "Fix"
    assert first["readers"] == second["readers"] == ["grp:dev"]

    respond("issues", hidden, **link, **{"X-Total": "103"})
    with pytest.raises(ValueError, match="gitlab_paging_invalid"):
        sync("reconcile")
    foreign = '<https://other.invalid/api/v4/projects/42/issues?page=2>; rel="next"'
    respond("issues", hidden, **{"X-Next-Page": "2", "Link": foreign})
    with pytest.raises(ValueError, match="gitlab_paging_invalid"):
        sync("reconcile")
    respond("issues", [{**issue, "confidential": True}, issue])
    with pytest.raises(ValueError, match="gitlab_identity_invalid"):
        sync("reconcile")
    issue["confidential"] = True
    respond("issues", [issue])
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [second["root_id"]]


@pytest.mark.parametrize(
    ("feed", "change", "headers", "reason"),
    [
        ("issues", {"project_id": 41}, {}, "project_mismatch"),
        ("merge_requests", {"target_project_id": 41}, {}, "project_mismatch"),
        ("issues", {"confidential": None}, {}, "visibility_invalid"),
        ("merge_requests", {"internal": 0}, {}, "visibility_invalid"),
        ("issues", {}, {"X-Next-Page": None}, "paging_invalid"),
        ("issues", {}, {"X-Next-Page": "1"}, "paging_invalid"),
        ("issues", {}, {"X-Next-Page": "2"}, "paging_invalid"),
        ("issues", {}, {"X-Page": "2"}, "paging_invalid"),
        ("issues", {}, {"X-Total-Pages": "2"}, "paging_invalid"),
        ("issues", {}, {"X-Total": "2"}, "paging_invalid"),
        ("issues", {}, {"X-Total": "one"}, "paging_invalid"),
    ],
)
def test_incomplete_listing_fails(gitlab, feed, change, headers, reason):
    sync, respond, issue, mr = gitlab
    item = issue if feed == "issues" else mr
    respond(feed, [{**item, **change}], **headers)
    with pytest.raises(ValueError, match=f"gitlab_{reason}"):
        sync("reconcile")


def test_project_roles_and_feature_gates(gitlab):
    sync, respond, issue, _ = gitlab
    host = urlsplit(issue["web_url"]).netloc
    project = {
        "id": 42,
        "visibility": "private",
        "issues_access_level": "private",
        "merge_requests_access_level": "enabled",
        "repository_access_level": "private",
    }
    respond("", project)
    member = {"state": "active", "locked": False, "access_level": 20, "expires_at": None}
    ineligible: list[dict] = [
        {"state": "blocked"},
        {"membership_state": "awaiting"},
        {"locked": True},
        {"access_level": 15},
        {"access_level": 25},
        {"access_level": 60},
        {"expires_at": "2000-01-01"},
        {"expires_at": datetime.now(UTC).date().isoformat()},
        {"expires_at": "bad"},
        {"expires_at": "29990101"},
    ]
    first = [{**member, "id": i, **change} for i, change in enumerate(ineligible, 1)]
    first += [{"id": i, "state": "active", "access_level": 40} for i in range(len(first) + 1, 101)]
    first[-1]["expires_at"] = None  # Missing lock state.
    first[-2]["locked"] = False  # Missing expiry.
    respond("members/all", first, **{"X-Next-Page": "2"})
    last = [
        {**member, "id": 101},
        {**member, "id": 102, "access_level": 50, "expires_at": "2999-01-01"},
    ]
    respond("members/all", last, page=2)

    [batch] = sync("content", {})
    rows = batch.changes.to_pylist()
    known = {row["root_id"]: row["source_revision"] for row in rows}
    assert all(not row["readers"] for row in rows)
    first_id, second_id = known

    def grants():
        [batch] = sync("permissions", known)
        return {row.root_id: row.readers for row in batch.documents}

    readers = tuple(f"usr:gitlab:{host}:{i}" for i in (101, 102))
    assert grants() == dict.fromkeys(known, readers)
    [members] = sync("members", known)
    assert [user.id for user in members.users] == [reader[4:] for reader in readers]
    issue["confidential"] = True
    last[0]["state"] = "blocked"
    assert grants() == {first_id: (), second_id: readers[1:]}
    for field in (
        "visibility",
        "issues_access_level",
        "repository_access_level",
        "merge_requests_access_level",
    ):
        respond("", {**project, field: "internal" if field == "visibility" else "disabled"})
        assert grants() == dict.fromkeys(known, ())
    respond("", project)
    last.append(last[0])
    with pytest.raises(ValueError, match="gitlab_identity_invalid"):
        grants()
    # The members are not in the order they joined.
    respond("members/all", first, **{"X-Next-Page": "2", "X-Total": "101"})
    respond("members/all", last, page=2, **{"X-Total": "102"})
    with pytest.raises(ValueError, match="gitlab_paging_invalid"):
        grants()

    # Compare both permission passes to the published revision and native reader set.
    respond("merge_requests", [])
    issue["confidential"] = False
    changed = {**issue, "description": "Revised"}
    respond("issues", [changed])
    [replacement] = sync("content", {})
    [row] = replacement.changes.to_pylist()
    full, revised = known[first_id], row["source_revision"]
    assert full != revised
    views = [
        ([issue], full, 101),
        ([issue], full, 102),
        ([changed], revised, 101),
        ([{**issue, "confidential": True}], None, 101),
        ([{**issue, "description": "\0"}], None, 101),
        ([], None, 101),
    ]
    for published, left, right in product((full, revised, "stale", None), views, views):
        durable = {first_id: published} if published else {}
        documents = iter([left[0], right[0]])
        users = iter([left[2], right[2]])
        respond("issues", documents.__next__)
        respond("members/all", lambda users=users: [{**member, "id": next(users)}])
        expected = [
            (f"usr:gitlab:{host}:{user}",) if published and revision == published else ()
            for _, revision, user in (left, right)
        ]
        scan = sync("permissions", durable)
        if expected[0] != expected[1]:
            with pytest.raises(ValueError, match="unstable_permissions"):
                next(scan)
            continue
        actual = [grant for batch in scan for grant in batch.documents]
        assert [grant.root_id for grant in actual] == list(durable)
        if published:
            [grant] = actual
            assert grant.readers == expected[0]
            assert grant.permission_revision.startswith(f"fyrr:proof:v1:{published}:") == bool(
                grant.readers
            )


def test_group_membership_and_readers(api):
    settings, respond, issue, _, calls = api
    projects = [PRIVATE, {**PRIVATE, "id": 43, "visibility": "public"}]
    respond("projects", projects)
    connector = synced(settings, {})
    [initial] = connector.content(None)
    rows = initial.changes.to_pylist()
    known = {row["root_id"]: row["source_revision"] for row in rows}
    assert list(known) == ["gitlab:project:42:issue:7", "gitlab:project:42:merge-request:7"]
    assert all(row["project"] == "group/repo" for row in rows)
    assert connector.skipped_projects == 1

    nested = "group/東京/část/repo"
    projects.extend(
        [
            {**PRIVATE, "id": 44, "repository_access_level": "disabled"},
            {**PRIVATE, "id": 45, "path_with_namespace": nested},
        ]
    )
    respond("issues", [{**issue, "project_id": 45}], project=45)
    respond("merge_requests", [], project=45)
    respond("members/all", [{**MEMBER, "id": 102}], project=45)
    [joined] = synced(settings, known).content(initial.cursor)
    [row] = joined.changes.to_pylist()
    assert row["root_id"] == "gitlab:project:45:issue:7"
    assert row["project"] == nested
    assert row["sections"][0]["text"] == "Čas\n\n修正"
    assert not row["readers"]
    known[row["root_id"]] = row["source_revision"]
    connector = synced(settings, known)
    [permissions] = connector.permissions(None)
    host = urlsplit(settings["api_endpoint"]).netloc
    assert {doc.root_id: doc.readers for doc in permissions.documents} == {
        root: (f"usr:gitlab:{host}:{102 if root == row['root_id'] else 101}",) for root in known
    }
    assert connector.skipped_projects == 2
    [members] = synced(settings, known).members(None)
    assert [user.id for user in members.users] == [f"gitlab:{host}:{i}" for i in (101, 102)]
    assert not any(
        path.startswith(("/api/v4/projects/43/", "/api/v4/projects/44/")) for path in calls
    )

    # One walk misses a project. Only two complete walks can confirm its departure.
    remaining = projects[:-1]
    respond("projects", iter([remaining, projects]).__next__)
    assert not list(synced(settings, known).content(joined.cursor))
    respond("projects", remaining)
    [removed] = synced(settings, known).content(joined.cursor)
    [change] = removed.changes.to_pylist()
    assert (change["op"], change["root_id"]) == ("delete", row["root_id"])
    projects[0] = {**PRIVATE, "visibility": "public"}
    respond("projects", projects)
    [revoked] = synced(settings, known).permissions(None)
    assert [d.root_id for d in revoked.documents if d.readers] == [row["root_id"]]
    respond("projects", [])
    [empty] = synced(settings, known).listing(None)
    assert empty.complete and not empty.root_ids


def test_partial_group_keeps_only_upserts(api):
    settings, respond, issue, _, _ = api
    known = {"gitlab:project:45:issue:7": "previous"}
    cursor = "a" * 32
    # The first project fits in a partial batch. The final count contradicts the list.
    respond("projects", [PRIVATE], **{"X-Total": "2"})
    scan = synced(settings, known).content(cursor)
    batch = next(scan)
    assert batch.cursor == cursor
    assert [row["op"] for row in batch.changes.to_pylist()] == ["upsert", "upsert"]
    with pytest.raises(ValueError, match="gitlab_paging_invalid"):
        next(scan)
    with pytest.raises(ValueError, match="gitlab_paging_invalid"):
        next(synced(settings, known).listing(None))

    # A second walk for deletes loses the next page. It must not emit a delete.
    public = [{**PRIVATE, "id": n, "visibility": "public"} for n in range(1, 101)]
    respond("projects", iter([[], public]).__next__, **{"X-Next-Page": iter(["", "2"]).__next__})
    with pytest.raises(ValueError, match="http_failure"):
        next(synced(settings, known).content(cursor))

    # A complete second page can omit feature levels. Verify them on the project itself.
    respond("projects", [{**p, "id": p["id"] + 100} for p in public], **{"X-Next-Page": "2"})
    respond("projects", [{"id": 201, "path_with_namespace": "group/repo"}], page=2)
    respond("", {**PRIVATE, "id": 201}, project=201)
    respond("issues", [{**issue, "project_id": 201}], project=201)
    respond("merge_requests", [], project=201)
    connector = synced(settings, {})
    [complete] = connector.listing(None)
    assert complete.complete and list(complete.root_ids) == ["gitlab:project:201:issue:7"]
    assert connector.skipped_projects == 100
    respond("", {"id": 201}, project=201)
    with pytest.raises(ValueError, match="gitlab_visibility_invalid"):
        next(synced(settings, known).content(cursor))


def test_fixed_group_skips_only_disabled_feeds(api):
    settings, respond, _, mr, calls = api
    issues_only = {**PRIVATE, "merge_requests_access_level": "disabled"}
    other = {"id": 43, "path_with_namespace": "group/other"}
    respond("projects", [issues_only, other])
    respond("", {**PRIVATE, **other, "issues_access_level": "disabled"}, project=43)
    respond("merge_requests", {}, status=403)
    respond("issues", {}, project=43, status=403)
    respond("merge_requests", [{**mr, "project_id": 43, "target_project_id": 43}], project=43)

    def run(kind):
        return testkit.run_sync("gitlab", kind, settings=settings, scope=GROUP, permissions="fixed")

    expected = ["gitlab:project:42:issue:7", "gitlab:project:43:merge-request:7"]
    [batch] = run("content").record_batches
    assert batch.column("root_id").to_pylist() == expected
    [listing] = run("reconcile").documents
    assert listing["body"]["complete"] and listing["body"]["root_ids"] == expected
    assert "/api/v4/projects/42/merge_requests" not in calls
    assert "/api/v4/projects/43/issues" not in calls

    # A 403 on an enabled feed cannot prove its documents are gone.
    respond("projects", [PRIVATE, other])
    for kind in ("content", "reconcile"):
        with pytest.raises(ValueError, match="http_failure"):
            run(kind)


def test_group_or_project_scope(api):
    settings, respond, _, _, calls = api
    respond("projects", [{**PRIVATE, "visibility": "public"}])
    fixed = testkit.run_sync(
        "gitlab", "content", settings=settings, scope=GROUP, permissions="fixed"
    )
    assert fixed.record_batches[0].to_pylist()[0]["project"] == "group/repo"
    for scope in ({}, {"group_id": 9, "project_id": 42}, {"group_id": 0}):
        with pytest.raises(ValueError):
            synced(settings, {}, scope)
        with pytest.raises(AssertionError, match="scope"):
            testkit.check_config(testkit.check_provider("gitlab"), settings, scope)

    calls.clear()
    project = {"project_id": 42}
    [initial] = synced(settings, {}, project).content(None)
    rows = initial.changes.to_pylist()
    assert [row["project"] for row in rows] == ["42", "42"]
    known = {row["root_id"]: row["source_revision"] for row in rows}
    assert list(known) == ["gitlab:project:42:issue:7", "gitlab:project:42:merge-request:7"]
    assert len(initial.cursor) == 32
    assert not list(synced(settings, known, project).content(initial.cursor))
    assert len(calls) == 4
    [grants] = synced(settings, known, project).permissions(None)
    assert len(grants.documents) == 2 and len(calls) == 12
