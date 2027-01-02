"""GitLab REST through the installed provider, including complete listings."""

import hashlib
import json
import sys
from contextlib import contextmanager
from dataclasses import asdict, replace
from datetime import UTC, datetime
from itertools import product
from urllib.parse import parse_qs, quote, urlsplit

import pytest
import requests
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors._snapshot import Document

GROUP = {"group_id": 9}
WITH_COMMENTS = {"project_id": 42, "comments": True}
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
    heads = {}
    responses: dict[tuple[str, tuple[str, ...]], tuple] = {}

    class Handler(JsonHandler):
        def do_POST(self):
            if self.path == "/fake/request_log":
                self.read_body()
                return self.send_json(200, {"result": calls})
            self.send_json(404, {})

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
            if url.path.endswith(("/repository/branches", "/discussions")):
                expected = {"per_page": ["100"]}
            if url.path.endswith("/repository/tree"):
                expected = {
                    "ref": [heads[url.path.split("/")[4]]],
                    "recursive": ["true"],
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
            if callable(status):
                status = status()
            headers = {k: v() if callable(v) else v for k, v in headers.items() if v is not None}
            self.send_json(status, rows() if callable(rows) else rows, headers)

    with Serving(Handler) as server:
        settings = {"token": {"env": "FYRR_TEST_GITLAB"}, "api_endpoint": server.endpoint}

        def respond(feed, items, page=1, project=42, status=200, **headers):
            path = f"/api/v4/projects/{project}/{feed}".rstrip("/")
            if feed == "projects":
                path = "/api/v4/groups/9/projects"
            if feed.startswith("users/"):
                path = "/api/v4/" + feed
                page = None
            if feed.startswith("repository/branches/") and status == 200:
                heads[str(project)] = items["commit"]["id"]
            responses[path, (str(page),) if feed and page else ()] = (
                status,
                items,
                {"X-Page": str(page), "X-Next-Page": "", **headers},
            )

        issue = {
            "id": 7,
            "iid": 1,
            "user_notes_count": 0,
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


@pytest.fixture
def api(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_GITLAB", "test-token")
    with server_fixture() as fixture:
        yield fixture


def synced(settings, known, scope=GROUP, limits=testkit.DEFAULT_LIMITS):
    chunks = iter([list(known.items())])
    source = dict(
        source_id="docs",
        provider="gitlab",
        permissions="sync",
        settings=settings,
        scope=scope,
        limits=asdict(limits),
    )
    return runtime.open_connector(
        source, revision_view=(lambda roots: known, lambda: next(chunks, []))
    )


@pytest.fixture
def gitlab(api):
    settings, respond, issue, mr, _ = api

    def sync(kind, known=None):
        scope = WITH_COMMENTS
        if known is not None:
            return synced(settings, known, scope).run(kind, None)
        return testkit.run_sync(
            "gitlab", kind, settings=settings, scope=scope, permissions="fixed", readers=["grp:dev"]
        )

    return sync, respond, issue, mr


def test_project_documents_and_visibility(gitlab):
    sync, respond, issue, mr = gitlab
    issue["author"] = {"username": "lee"}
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
    assert first["metadata"]["author"] == "lee"
    assert first["metadata"]["project"] == "42"
    assert first["attributes"] == ["project_name=group/repo"]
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


def note(identity, **fields):
    return {
        "id": identity,
        "project_id": 42,
        "noteable_type": "Issue",
        "noteable_id": 7,
        "noteable_iid": 1,
        "author": {"name": "Jiří 東京"},
        "created_at": "2026-03-02T10:00:00Z",
        "body": "Řešení 🦊",
        "internal": False,
        "confidential": False,
        "system": False,
        **fields,
    }


def discussion(*notes):
    return {"id": f"{notes[0]['id']:040x}", "notes": notes}


def test_discussions_and_replies(gitlab, api):
    sync, respond, issue, mr = gitlab
    issue["user_notes_count"] = 102
    mr["user_notes_count"] = 4
    path = "issues/1/discussions"
    # One unreadable thread is filtered out after GitLab paginates the IDs.
    first = [discussion(note(i)) for i in range(1, 100)]
    respond(path, first, **{"X-Next-Page": "2", "X-Total": "102"})
    thread = discussion(note(101, type="DiscussionNote"), note(102, body="Souhlasím"))
    respond(path, [discussion(note(100)), thread], page=2)
    review = note(103, noteable_type="MergeRequest", type="DiffNote")
    respond(
        "merge_requests/1/discussions",
        [
            discussion(review, {**review, "id": 104}, {**review, "id": 105, "internal": True}),
            discussion({**review, "id": 106, "confidential": True}),
        ],
    )
    [batch] = sync("content").record_batches
    left, right = batch.to_pylist()
    for row, parent, ids in ((left, issue, range(1, 103)), (right, mr, (103, 104))):
        opening = "Čas\n\n修正" if row is left else "Fix"
        expected = [opening]
        for i in ids:
            body = "Souhlasím" if i == 102 else "Řešení 🦊"
            expected.append(f"Jiří 東京 (2026-03-02): <{parent['web_url']}#note_{i}>\n{body}")
        assert row["sections"][0]["text"] == "\n\n".join(expected)
        assert row["readers"] == ["grp:dev"]

    # Fit whole replies by UTF-8 bytes, including the byline and link.
    text = left["sections"][0]["text"]
    for difference in (0, 1):
        limits = replace(testkit.DEFAULT_LIMITS, document_max_bytes=len(text.encode()) - difference)
        [batch] = synced(api[0], {}, WITH_COMMENTS, limits).content(None)
        actual = batch.changes.to_pylist()[0]["sections"][0]["text"]
        assert actual == (text.rsplit("\n\n", 1)[0] if difference else text)

    # The last page has two visible threads. Its total must be in [102, 200].
    for total in ("101", "201"):
        respond(path, first, **{"X-Next-Page": "2", "X-Total": total})
        with pytest.raises(ValueError, match="gitlab_paging_invalid"):
            sync("content")

    # A broken final page cannot replace a complete document or confirm a delete.
    respond(path, first, **{"X-Next-Page": "2", "X-Total": "102"})
    respond(path, [first[0]], page=2)
    with pytest.raises(ValueError, match="gitlab_identity_invalid"):
        next(sync("content", {"old": "revision"}))
    respond(path, [], page=2, status=403)
    with pytest.raises(ValueError, match="http_failure"):
        next(sync("content", {"old": "revision"}))


def test_comment_changes_and_revocation(api):
    settings, respond, issue, mr, calls = api
    scope = WITH_COMMENTS
    known = {}
    cursor = None

    def change():
        nonlocal cursor
        [batch] = synced(settings, known, scope).content(cursor)
        cursor = batch.cursor
        rows = batch.changes.to_pylist()
        known.update({row["root_id"]: row["source_revision"] for row in rows})
        return rows

    def readers():
        [batch] = synced(settings, known, scope).permissions(None)
        return {doc.root_id for doc in batch.documents if doc.readers}

    change()
    original = known.copy()
    for feed, parent, kind in (("issues", issue, "Issue"), ("merge_requests", mr, "MergeRequest")):
        path = f"{feed}/1/discussions"
        parent["user_notes_count"] = 1
        comment = note(1, noteable_type=kind)
        respond(path, [discussion(comment)])
        [added] = change()
        root = added["root_id"]
        assert "#note_1" in added["sections"][0]["text"]
        assert readers() == known.keys()
        calls.clear()
        assert not list(synced(settings, known, scope).content(cursor))
        assert len(calls) == 3
        assert readers() == known.keys() and len(calls) == 13
        comment["body"] = "Revised"
        assert readers() == known.keys() - {root}
        [edited] = change()
        assert edited["sections"][0]["text"].endswith("Revised")
        assert readers() == known.keys()
        respond("members/all", [])
        assert not readers()
        respond("members/all", [{**MEMBER, "id": 101}])
        # Deleting one of two comments can leave a nonzero count.
        parent["user_notes_count"] = 2
        respond(path, [discussion(comment, {**comment, "id": 2, "body": "Reply"})])
        [reply] = change()
        assert reply["sections"][0]["text"].endswith("Reply")
        parent["user_notes_count"] = 1
        respond(path, [discussion(comment)])
        [removed_reply] = change()
        assert removed_reply["source_revision"] == edited["source_revision"]
        parent["user_notes_count"] = 0
        respond(path, [])
        assert readers() == known.keys() - {root}
        [removed] = change()
        assert removed["root_id"] == root and known == original


def test_restricted_notes_and_parent_checks(gitlab):
    sync, respond, issue, _ = gitlab
    del issue["user_notes_count"]
    path = "issues/1/discussions"
    public = note(1)
    hidden = [
        discussion(note(2, internal=True), note(3)),
        discussion(note(4, confidential=True)),
        discussion(note(5, system=True)),
        discussion(note(6, internal=None)),
        discussion({k: v for k, v in note(7).items() if k not in ("internal", "confidential")}),
    ]
    respond(path, [discussion(public, note(8, author=None)), *hidden])
    for result in (sync("content").record_batches, [next(sync("content", {})).changes]):
        text = result[0].to_pylist()[0]["sections"][0]["text"]
        assert (
            text == f"Čas\n\n修正\n\nJiří 東京 (2026-03-02): <{issue['web_url']}#note_1>\nŘešení 🦊"
            f"\n\nunknown (2026-03-02): <{issue['web_url']}#note_8>\nŘešení 🦊"
        )
    for fields in (
        {"project_id": 43},
        {"noteable_id": 8},
        {"noteable_type": "MergeRequest"},
        {"noteable_iid": 2},
        {"id": True},
        {"created_at": None},
        {"body": None},
    ):
        respond(path, [discussion({**public, **fields})])
        with pytest.raises(ValueError, match="gitlab_"):
            sync("content")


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


def test_member_email_evidence(api):
    settings, respond, issue, _, calls = api
    address = "reader@corp.invalid"
    confirmed = {
        "state": "active",
        "locked": False,
        "bot": False,
        "email": address,
        "confirmed_at": issue["updated_at"],
    }
    profiles = [
        confirmed,
        {**confirmed, "confirmed_at": None},
        {**confirmed, "email": "other@outside.invalid"},
        {"state": "active", "locked": False, "bot": False, "public_email": address},
        {**confirmed, "email": None, "public_email": address},
        {**confirmed, "bot": True},
        {**confirmed, "state": "blocked"},
        {**confirmed, "locked": True},
        {**confirmed, "confirmed_at": "invalid"},
    ]
    members = [{**MEMBER, "id": i} for i in range(1, len(profiles) + 1)]
    respond("members/all", [*members, {**MEMBER, "id": 99, "access_level": 10}])
    for i, profile in enumerate(profiles, 1):
        respond(f"users/{i}", {**profile, "id": i})

    def users():
        calls.clear()
        result = testkit.run_sync(
            "gitlab", "members", settings=settings, scope={"project_id": 42}, permissions="sync"
        )
        return [user for part in result.documents for user in part["body"]["users"]]

    host = urlsplit(settings["api_endpoint"]).netloc
    plain = [{"id": f"gitlab:{host}:{m['id']}", "active": True} for m in members]
    assert users() == plain and len(calls) == 8
    settings["corporate_domains"] = []
    assert users() == plain and len(calls) == 8
    settings["corporate_domains"] = ["corp.invalid"]
    calls.clear()
    testkit.run_sync(
        "gitlab", "permissions", settings=settings, scope={"project_id": 42}, permissions="sync"
    )
    assert len(calls) == 8
    linked = {**plain[0], "email": address, "email_verification": "verified_corporate"}
    assert users() == [linked, *plain[1:]]
    assert calls[8:] == [f"/api/v4/users/{m['id']}" for m in members]

    # Keep both IDs and their evidence so the writer can reject the ambiguous match.
    respond("users/2", {**confirmed, "id": 2, "email": address.upper()})
    assert users()[:2] == [linked, {**linked, **plain[1], "email": address.upper()}]
    respond("users/1", {**confirmed, "id": 1, "email": "new@corp.invalid"})
    assert users()[0] == {**linked, "email": "new@corp.invalid"}
    del confirmed["confirmed_at"]
    respond("users/1", {**confirmed, "id": 1})
    assert users()[0] == plain[0]
    respond("users/1", {**confirmed, "id": 2})
    with pytest.raises(ValueError, match="gitlab_identity_invalid"):
        users()
    respond("users/1", {}, status=403)
    with pytest.raises(ValueError, match="http_failure"):
        users()
    settings["corporate_domains"] = ["*.invalid"]
    with pytest.raises(ValueError, match="corporate_domains"):
        users()


def test_gitlab_com_skips_profile_lookups_even_with_corporate_domains(api, monkeypatch):
    settings, _, issue, mr, calls = api
    endpoint = settings.pop("api_endpoint")
    settings["corporate_domains"] = ["corp.invalid"]
    for item in (issue, mr):
        item["web_url"] = item["web_url"].replace(endpoint, "https://gitlab.com")

    # Keep the default GitLab.com origin in the connector, but send only to the fixture.
    request = requests.Session.request

    def local(session, method, url, **kwargs):
        return request(session, method, endpoint + urlsplit(url).path, **kwargs)

    monkeypatch.setattr(requests.Session, "request", local)
    result = testkit.run_sync(
        "gitlab", "members", settings=settings, scope={"project_id": 42}, permissions="sync"
    )
    [part] = result.documents
    assert part["body"]["users"] == [{"id": "gitlab:gitlab.com:101", "active": True}]
    assert not any(path.startswith("/api/v4/users/") for path in calls)


def test_group_membership_and_readers(api):
    settings, respond, issue, _, calls = api
    projects = [{**PRIVATE, "name": "Hledání"}, {**PRIVATE, "id": 43, "visibility": "public"}]
    respond("projects", projects)
    connector = synced(settings, {})
    [initial] = connector.content(None)
    rows = initial.changes.to_pylist()
    known = {row["root_id"]: row["source_revision"] for row in rows}
    assert list(known) == ["gitlab:project:42:issue:7", "gitlab:project:42:merge-request:7"]
    assert all(row["project"] == "group/repo" for row in rows)
    assert all(row["attributes"] == ["project_id=42", "project_name=Hledání"] for row in rows)
    projects[0]["name"] = "Search"
    assert not list(synced(settings, known).content(initial.cursor))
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


@pytest.mark.parametrize(
    "status,code", [(403, "forbidden"), (404, "not_found"), (500, "transient_failure")]
)
def test_unread_group_project(api, status, code, monkeypatch):
    monkeypatch.setattr("fyrr_connectors._http.time.sleep", lambda _: None)
    settings, respond, issue, _, _ = api
    projects = [{**PRIVATE, "id": n} for n in (42, 43, 44)]
    respond("projects", projects)
    for n in (43, 44):
        respond("issues", [{**issue, "project_id": n}], project=n)
        respond("merge_requests", [], project=n)
        respond("members/all", [{**MEMBER, "id": n}], project=n)
    [first] = synced(settings, {}).content(None)
    known = {row["root_id"]: row["source_revision"] for row in first.changes.to_pylist()}
    failed, gone = (f"gitlab:project:{n}:issue:7" for n in (43, 44))
    changed, added = "gitlab:project:42:issue:7", "gitlab:project:42:issue:8"
    respond("issues", [{**issue, "title": "Změna"}, {**issue, "id": 8, "iid": 2}])
    respond("issues", [], project=44)
    respond("issues", {}, project=43, status=status)
    source = synced(settings, known)
    changes = {r["root_id"]: r for b in source.content(first.cursor) for r in b.changes.to_pylist()}
    assert {root: r["op"] for root, r in changes.items()} == {
        gone: "delete",
        changed: "upsert",
        added: "upsert",
    }
    assert source._unread_counts() == {code: 1}
    source = synced(settings, known)
    [listing] = source.listing(None)
    assert listing.complete and set(listing.root_ids) == known.keys() - {gone} | {added}
    assert source._unread_counts() == {code: 1}
    for root in (changed, added):
        known[root] = changes[root]["source_revision"]

    def check_access(scope=GROUP):
        source = synced(settings, known, scope)
        grants = {d.root_id: d.readers for b in source.permissions(None) for d in b.documents}
        assert grants[changed] and grants[added] and not grants[gone]
        if status == 500:
            assert failed not in grants
        else:
            assert grants[failed] == ()
        assert source._unread_counts() == {code: 1}

    check_access()
    respond("issues", [{**issue, "project_id": 43, "user_notes_count": 1}], project=43)
    respond("issues/1/discussions", {}, project=43, status=status)
    comments = {**GROUP, "comments": True}
    check_access(comments)
    source = synced(settings, known, comments)
    assert [r["root_id"] for b in source.content(None) for r in b.changes.to_pylist()] == [gone]
    assert source._unread_counts() == {code: 1}
    respond(
        "members/all",
        [{**MEMBER, "id": 999}],
        project=43,
        status=iter([200] + [status] * 6).__next__,
    )
    check_access()
    projects[1] = {"id": 43, "path_with_namespace": "group/repo"}
    respond("", {}, project=43, status=status)
    check_access()
    if status == 500:
        assert not list(synced(settings, known).members(None))
        # A later refusal takes precedence over an earlier transient failure.
        respond("", {**PRIVATE, "id": 43}, project=43, status=iter([500] * 6 + [200]).__next__)
        respond("issues", {}, project=43, status=403)
        source = synced(settings, known)
        [permissions] = source.permissions(None)
        assert not next(d.readers for d in permissions.documents if d.root_id == failed)
        assert source._unread_counts() == {"forbidden": 1}


def test_partial_group_keeps_only_upserts(api):
    settings, respond, issue, _, calls = api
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

    for kind in ("permissions", "members"):
        with pytest.raises(ValueError, match="gitlab_paging_invalid"):
            next(getattr(synced(settings, known), kind)(None))

    # A project failure can be isolated. The same status on the group is fatal.
    respond("projects", [PRIVATE])
    respond("issues", {}, status=403)
    [removed] = synced(settings, known).content(cursor)
    assert removed.changes.column("op").to_pylist() == ["delete"]
    respond("issues", [issue])
    respond("projects", {}, status=403)
    for kind in ("content", "listing", "permissions", "members"):
        with pytest.raises(ValueError, match="http_failure"):
            next(getattr(synced(settings, known), kind)(None))

    respond("projects", [], **{"X-Total": "0", "X-Total-Pages": "1"})
    calls.clear()
    [removed] = synced(settings, known).content(cursor)
    assert removed.changes.column("op").to_pylist() == ["delete"]
    [revoked] = synced(settings, known).permissions(None)
    assert [doc.readers for doc in revoked.documents] == [()]
    assert calls == ["/api/v4/groups/9/projects"] * 4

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
    [listing] = run("reconcile").documents
    assert listing["body"]["root_ids"] == expected
    respond("merge_requests", {}, status=401)
    with pytest.raises(ValueError, match="http_failure"):
        run("content")


def test_group_or_project_scope(api):
    settings, respond, issue, mr, calls = api
    respond("projects", [{**PRIVATE, "visibility": "public"}])
    fixed = testkit.run_sync(
        "gitlab", "content", settings=settings, scope=GROUP, permissions="fixed"
    )
    assert fixed.record_batches[0].to_pylist()[0]["project"] == "group/repo"
    for scope in (
        {},
        {"group_id": 9, "project_id": 42},
        {"group_id": 0},
        {"project_id": 42, "comments": "false"},
    ):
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
    assert len(initial.cursor) == 32 and len(calls) == 2
    # Comments must not change existing sources or consume their scan budget.
    issue["user_notes_count"] = mr["user_notes_count"] = 1
    respond("issues/1/discussions", [discussion(note(1))])
    respond("merge_requests/1/discussions", [discussion(note(2, noteable_type="MergeRequest"))])
    for scope in (project, {**project, "comments": False}):
        calls.clear()
        assert not list(synced(settings, known, scope).content(initial.cursor))
        assert len(calls) == 2
        [grants] = synced(settings, known, scope).permissions(None)
        assert len(grants.documents) == 2 and len(calls) == 10
        [members] = synced(settings, known, scope).members(None)
        assert len(members.users) == 1 and len(calls) == 18
        assert not any(path.endswith("/discussions") for path in calls)


def branch(respond, name="main", commit="a", project=42):
    respond(
        "repository/branches/" + quote(name, safe=""),
        {"name": name, "commit": {"id": commit * 40}},
        page=None,
        project=project,
    )


def blob(respond, path, text, project=42):
    data = text.encode()
    sha = hashlib.sha1(f"blob {len(data)}\0".encode() + data, usedforsecurity=False).hexdigest()
    respond(f"repository/blobs/{sha}/raw", data, page=None, project=project)
    return {"path": path, "type": "blob", "mode": "100644", "id": sha}


def test_files_follow_branch_by_blob(api):
    settings, respond, _, _, calls = api
    scope = {"project_id": 42, "prose": True}
    respond("", {**PRIVATE, "default_branch": "main"})
    branch(respond)
    limits = replace(testkit.DEFAULT_LIMITS, document_max_bytes=84)
    path = "資料/Čas #1 how_to-deploy to production.md"
    guide = blob(respond, path, "# Přehled\n```\n# A\n```\n## Čas\n東京")
    plain = blob(respond, "notes.txt", "a\n# b")
    code = blob(respond, "app.py", "# comment\nprint('hello')")
    tree = [guide, plain, code, {**guide, "path": "link.md", "mode": "120000"}]
    respond("repository/tree", tree)
    [batch] = synced(settings, {}, scope, limits).content(None)
    rows = batch.changes.to_pylist()
    known = {row["root_id"]: row["source_revision"] for row in rows}
    first, second = rows[2:]
    assert first["source_uri"] == settings["api_endpoint"] + "/group/repo/-/blob/main/" + quote(
        path
    )
    assert first["title"] == path and first["source_type"] == "gitlab-file"
    assert all(row["attributes"] == ["project_name=group/repo"] for row in rows)
    assert [s["location_index"] for s in first["sections"]] == [1, 5]
    assert [s["text"] for s in first["sections"]] == [
        f"{path}\n\n# Přehled\n```\n# A\n```",
        "## Čas\n東京",
    ]
    assert [s["text"] for s in second["sections"]] == ["notes.txt\n\na\n# b"]

    def downloads():
        return [path.split("/")[-2] for path in calls if "/blobs/" in path]

    assert downloads() == [guide["id"], plain["id"]]
    calls.clear()
    # Before paths were searchable the digest covered just the blob and metadata. Any
    # other revision than today's hides the unchanged file until it is read again.
    old, today = (
        Document(
            first["root_id"], "gitlab-file", first["source_uri"], path, text, project="42"
        ).upsert((), limits.document_max_bytes)
        for text in (guide["id"], "3:" + guide["id"])
    )
    assert today.source_revision == first["source_revision"]
    previous = {**known, old.root_id: old.source_revision}
    [grants] = synced(settings, previous, scope, limits).permissions(None)
    assert [doc.root_id for doc in grants.documents if not doc.readers] == [old.root_id]
    [refresh] = synced(settings, previous, scope, limits).content(batch.cursor)
    assert refresh.changes.to_pylist() == [first]
    assert downloads() == [guide["id"]]
    calls.clear()
    branch(respond, commit="b")
    assert not list(synced(settings, known, scope).content(refresh.cursor))
    [listing] = synced(settings, known, scope).listing(None)
    assert set(listing.root_ids) == known.keys()
    [grants] = synced(settings, known, scope, limits).permissions(None)
    assert len(grants.documents) == 4 and all(doc.readers for doc in grants.documents)
    assert not downloads()

    # An unrelated history replaces one blob. Until content catches up its old text loses access.
    branch(respond, commit="c")
    tree[0] = blob(respond, path, "# 改訂")
    [grants] = synced(settings, known, scope, limits).permissions(None)
    assert [doc.root_id for doc in grants.documents if not doc.readers] == [first["root_id"]]
    [updated] = synced(settings, known, scope).content(batch.cursor)
    [change] = updated.changes.to_pylist()
    assert (
        change["root_id"] == first["root_id"]
        and change["sections"][0]["text"] == f"{path}\n\n# 改訂"
    )
    assert downloads() == [tree[0]["id"]]
    known[change["root_id"]] = change["source_revision"]

    calls.clear()
    branch(respond, commit="a")
    tree[:] = [{**guide, "path": "new.md"}]
    added, removed = synced(settings, known, scope).content(updated.cursor)
    [rename] = added.changes.to_pylist()
    assert rename["title"] == "new.md" and rename["root_id"] not in known
    assert {row["root_id"] for row in removed.changes.to_pylist() if row["op"] == "delete"} == {
        first["root_id"],
        second["root_id"],
    }
    assert downloads() == [guide["id"]]


def test_named_branch_code_and_bounds(api):
    settings, respond, _, _, _ = api
    name = "release/日本"
    branch(respond, name)
    respond(
        "repository/tree",
        [
            blob(respond, "empty.md", ""),
            blob(respond, "blank.md", " \n\t"),
            blob(respond, "İzmir.md", "# İzmir"),
            blob(respond, "docs/İstanbul.md", "# İstanbul"),
            blob(respond, "docs/İnegöl.md", "docs/İnegöl.md"),
            blob(respond, "at-limit.txt", "Ž" * 32),
            blob(respond, "large.txt", "Ž" * (4 * 1024 * 1024 + 1)),
            blob(respond, "main.py", "# one\n# two"),
            # Source files that only GitHub reads.
            blob(respond, "main.cs", "class Main {}"),
            blob(respond, "main.tf", "x = 1"),
        ],
    )
    scope = {"project_id": 42, "branch": name, "prose": True, "code": True}
    result = testkit.run_sync(
        "gitlab",
        "content",
        settings=settings,
        scope=scope,
        permissions="fixed",
        limits=replace(testkit.DEFAULT_LIMITS, document_max_bytes=64),
    )
    [batch] = result.record_batches
    *titles, at_limit, large, code = batch.to_pylist()[2:]
    assert [row["sections"][0]["text"] for row in titles] == [
        "# İzmir",
        "docs\n\n# İstanbul",
        "docs/İnegöl.md",
    ]
    assert at_limit["sections"][0]["text"] == "Ž" * 32
    assert not at_limit["source_revision"].startswith("bad:")
    assert large["sections"][0]["text"] == "\0"
    assert large["source_revision"].startswith("bad:")
    assert code["readers"] == ["grp:testkit"]
    assert [s["text"] for s in code["sections"]] == ["main.py\n\n# one\n# two"]
    assert code["source_uri"].endswith("/-/blob/" + quote(name) + "/main.py")


def test_file_access_by_project(api):
    settings, respond, _, _, calls = api
    name = "release.v1+"
    scope = {**GROUP, "prose": True, "branch": name}
    projects = [
        {**PRIVATE, "default_branch": "main"},
        {**PRIVATE, "id": 43, "visibility": "public"},
        {**PRIVATE, "id": 44, "repository_access_level": "disabled"},
        {**PRIVATE, "id": 45, "path_with_namespace": "group/sub/repo", "default_branch": "main"},
    ]
    respond("projects", projects)
    respond("issues", [], project=45)
    respond("merge_requests", [], project=45)
    respond(
        "members/all",
        [{**MEMBER, "id": 102}, {**MEMBER, "id": 101, "access_level": 10}],
        project=45,
    )
    for project in (42, 45):
        branch(respond, name, project=project)
        respond("repository/tree", [blob(respond, "README", "hello", project)], project=project)
    [content] = synced(settings, {}, scope).content(None)
    known = {
        row["root_id"]: row["source_revision"]
        for row in content.changes.to_pylist()
        if row["source_type"] == "gitlab-file"
    }
    assert len(known) == 2
    [grants] = synced(settings, known, scope).permissions(None)
    host = urlsplit(settings["api_endpoint"]).netloc
    assert {doc.root_id: doc.readers for doc in grants.documents} == {
        root: (f"usr:gitlab:{host}:{101 if ':42:' in root else 102}",) for root in known
    }
    # Blank and missing paths in the same project must survive a later raw read failure.
    changed = blob(respond, "changed.md", "changed")
    respond("repository/tree", [blob(respond, "README", " "), changed])
    respond(f"repository/blobs/{changed['id']}/raw", {}, page=None, status=403)
    source = synced(settings, {**known, "gitlab:project:42:file:missing": "old"}, scope)
    assert all(r["op"] == "upsert" for b in source.content(None) for r in b.changes.to_pylist())
    assert source._unread_counts() == {"forbidden": 1}
    respond("repository/tree", [blob(respond, "README", "hello")])

    # A branch lookup alone cannot distinguish a missing branch from a failed read.
    respond("repository/branches/" + quote(name, safe=""), {}, page=None, status=404)
    branches = [{"name": f"other-{i}"} for i in range(100)]
    respond("repository/branches", branches, **{"X-Next-Page": "2"})
    respond("repository/branches", [{"name": name}], page=2)
    source = synced(settings, known, scope)
    [listing] = source.listing(None)
    assert source._unread_counts() == {"not_found": 1}
    assert known.keys() <= set(listing.root_ids)
    respond("repository/branches", [{}], page=2)
    with pytest.raises(ValueError, match="gitlab_branch_invalid"):
        next(synced(settings, known, scope).listing(None))
    respond("repository/branches", [{"name": "releaseXv11"}], page=2)
    with pytest.raises(ValueError, match="http_failure"):
        next(
            synced(settings, known, {"project_id": 42, "prose": True, "branch": name}).listing(None)
        )

    # The missing branch only removes that project's file. Another project can still revoke.
    [listing] = synced(settings, known, scope).listing(None)
    first, second = known
    assert set(listing.root_ids) == {
        "gitlab:project:42:issue:7",
        "gitlab:project:42:merge-request:7",
        second,
    }
    respond("members/all", [], project=45)
    [revoked] = synced(settings, known, scope).permissions(None)
    assert {doc.root_id: doc.readers for doc in revoked.documents} == {first: (), second: ()}
    branch(respond, name)
    respond("members/all", [{**MEMBER, "id": 102}], project=45)
    respond("", {"id": 42, "visibility": "private"})
    with pytest.raises(ValueError, match="gitlab_visibility_invalid"):
        list(synced(settings, known, {"project_id": 42, "prose": True}).listing(None))
    projects[0]["repository_access_level"] = "disabled"
    [revoked] = synced(settings, known, scope).permissions(None)
    assert [doc.root_id for doc in revoked.documents if doc.readers] == [list(known)[1]]
    assert not any(
        path.startswith(("/api/v4/projects/43/", "/api/v4/projects/44/")) for path in calls
    )


def test_partial_tree_or_blob_never_deletes(api):
    settings, respond, _, _, _ = api
    scope = {"project_id": 42, "prose": True}
    respond("", {**PRIVATE, "default_branch": "main"})
    branch(respond)
    file = blob(respond, "guide.md", "hello")
    other = {**file, "path": "second.md"}
    directories = [
        {"path": f"dir{i}", "id": "d" * 40, "mode": "040000", "type": "tree"} for i in range(99)
    ]
    respond("repository/tree", [*directories, file], **{"X-Next-Page": "2"})
    respond("repository/tree", [other], page=2)
    [batch] = synced(settings, {}, scope).content(None)
    known = {row["root_id"]: row["source_revision"] for row in batch.changes.to_pylist()}
    assert len(known) == 4
    respond("repository/tree", iter([[file], [file, other]]).__next__)
    assert not list(synced(settings, known, scope).content(batch.cursor))
    for tree, headers in [
        ([file], {"X-Total": "2"}),
        ([file, file], {}),
        ([{**file, "id": ""}], {}),
    ]:
        respond("repository/tree", tree, **headers)
        with pytest.raises(ValueError, match="gitlab_"):
            next(synced(settings, known, scope).content(batch.cursor))
    changed = blob(respond, "guide.md", "revised")
    blank = blob(respond, "second.md", "\ufeff")
    respond("repository/tree", [blank, changed])
    respond(f"repository/blobs/{changed['id']}/raw", b"rev", page=None)
    with pytest.raises(ValueError, match="gitlab_blob_invalid"):
        for partial in synced(settings, known, scope).content(batch.cursor):
            assert all(row["op"] == "upsert" for row in partial.changes.to_pylist())

    respond("repository/tree", [blank, blob(respond, "guide.md", "\ufeff \n\t")])
    [removed] = synced(settings, known, scope).content(batch.cursor)
    assert {row["root_id"]: row["op"] for row in removed.changes.to_pylist()} == {
        root: "delete" for root in known if ":file:" in root
    }


if __name__ == "__main__":
    # scripts/diff-vs-main resumes a project whose only comment is internal.
    with server_fixture() as (settings, respond, issue, _, _):
        respond("projects", [{**PRIVATE, "id": n} for n in (42, 43, 44)])
        for project in (43, 44):
            respond("issues", [{**issue, "project_id": project}], project=project)
            respond("merge_requests", [], project=project)
            respond("members/all", [{**MEMBER, "id": project}], project=project)
        issue["user_notes_count"] = 1
        respond("issues/1/discussions", [discussion(note(1, internal=True))])
        branch(respond)
        respond("repository/tree", [blob(respond, "docs/guide.md", "# Setup\nText")])
        print(json.dumps({"endpoint": settings["api_endpoint"]}), flush=True)
        sys.stdin.read()
