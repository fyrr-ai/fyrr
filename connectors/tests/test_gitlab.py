"""GitLab REST through the installed provider, including complete listings."""

from dataclasses import asdict
from datetime import UTC, datetime
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit


@pytest.fixture
def gitlab(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_GITLAB", "test-token")
    responses: dict[tuple[str, tuple[str, ...]], tuple] = {}

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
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
            if url.path == "/api/v4/projects/42":
                expected = {}
            if self.headers.get("PRIVATE-TOKEN") != "test-token" or query != expected:
                return self.send_json(400, {})
            result = responses.get((url.path, tuple(page)))
            if result is None:
                return self.send_json(404, {})
            rows, headers = result
            headers = {k: v for k, v in headers.items() if v is not None}
            self.send_json(200, rows() if callable(rows) else rows, headers)

    with Serving(Handler) as server:
        settings = {"token": {"env": "FYRR_TEST_GITLAB"}, "api_endpoint": server.endpoint}

        def sync(kind, known=None):
            if known is not None:
                chunks = iter([list(known.items())])
                source = dict(
                    source_id="docs",
                    provider="gitlab",
                    permissions="sync",
                    settings=settings,
                    scope={"project_id": 42},
                    limits=asdict(testkit.DEFAULT_LIMITS),
                )
                return runtime.open_connector(
                    source, revision_view=(lambda roots: known, lambda: next(chunks, []))
                ).run(kind, None)
            return testkit.run_sync(
                "gitlab",
                kind,
                settings=settings,
                scope={"project_id": 42},
                permissions="fixed",
                readers=["grp:dev"],
            )

        def respond(feed, items, page=1, **headers):
            path = f"/api/v4/projects/42/{feed}".rstrip("/")
            responses[path, (str(page),) if feed else ()] = (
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
        yield sync, respond, issue, mr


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
