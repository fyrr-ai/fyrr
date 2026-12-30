"""Jira Data Center through the installed entry point and loopback REST search."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.jira_dc.config import Scope, Settings

FIELDS = {
    "summary": "Stav",
    "description": "修正",
    "project": {"id": "42"},
    "status": {"name": "Nové"},
    "updated": "2026-03-01T10:00:00.000+0100",
}
ISSUE = {"id": "7", "key": "DOCS-7", "fields": FIELDS}
OTHER = {"id": "8", "key": "DOCS-8", "fields": {**FIELDS, "security": None}}
SECURED = {**ISSUE, "fields": {**FIELDS, "security": {"id": "1"}}}
FIRST = {**SECURED, "id": "6", "key": "DOCS-6"}
SCOPE = {"project_id": 42}
DOCS = {"id": "42", "key": "DOCS", "projectTypeKey": "software"}
OPS = {"id": "43", "key": "OPS", "projectTypeKey": "business"}
HR = {"id": "44", "key": "HR", "projectTypeKey": "business"}
HELP = {"id": "45", "key": "HELP", "projectTypeKey": "service_desk"}
MOVED = {"id": "7", "key": "OPS-1", "fields": {**FIELDS, "project": {"id": "43"}}}
ALL = {"project_keys": ["*"]}
DATE = "Mon, 02 Mar 2026 09:00:00 GMT"


def pages(*issues):
    # Jira 10.3.29 sends these as null and omits "security" without a level.
    empty = dict.fromkeys(("warningMessages", "names", "schema"))
    # Each page after the first one repeats an issue and brings a new one.
    pairs = [list(issues[i : i + 2]) for i in range(max(1, len(issues) - 1))]
    return [
        {**empty, "startAt": i, "maxResults": 2, "total": len(issues), "issues": pair}
        for i, pair in enumerate(pairs)
    ]


@pytest.fixture
def jira(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_DC_TOKEN", "primary")
    views = {"Bearer primary": pages(FIRST, SECURED, OTHER)}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers.get("Authorization")
            calls.append(auth)
            url = urlsplit(self.path)
            params = parse_qs(url.query)
            base = settings.get("context_path", "") + "/rest/api/2/"
            if url.path == base + "project" and not params and auth == "Bearer primary":
                projects = views.get("projects", 400)
                if isinstance(projects, int):
                    return self.send_json(projects, {})
                return self.send_json(200, projects, views.get("headers"))
            project = params.get("jql", [""])[0].removeprefix("project = ").partition(" ")[0]
            if not project.isdigit():
                return self.send_json(400, {})
            start = params.pop("startAt", [])
            expected = {
                "maxResults": ["51"],
                "jql": [f"project = {project} AND level is EMPTY ORDER BY created ASC, key ASC"],
                "fields": ["summary,description,project,status,created,updated,security"],
            }
            results = views.get(auth if project == "42" else (auth, project), [])
            if (
                url.path != base + "search"
                or params != expected
                or len(start) != 1
                or not start[0].isdigit()
                or int(start[0]) >= len(results)
            ):
                return self.send_json(400, {})
            result = results[int(start[0])]
            if isinstance(result, int):
                return self.send_json(result, {})
            page = dict(result)
            date = page.pop("Date", None)
            self.send_json(200, page, {"Date": date} if date else None)

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "context_path": "/apps/jira",
            "api_token": {"env": "FYRR_TEST_DC_TOKEN"},
        }

        def sync(kind, scope=SCOPE, cursor=None):
            return testkit.run_sync(
                "jira-dc", kind, settings=settings, scope=scope, readers=["grp:team"], cursor=cursor
            )

        yield sync, views, settings, calls


def test_project_issues_without_security_levels(jira):
    sync, views, settings, _ = jira
    views["Bearer primary"][1].update(
        names={"summary": "Summary"}, schema={"summary": {"type": "string"}}
    )
    [issue] = sync("content").documents[0]["body"]["changes"]
    assert issue["root_id"] == "jira-dc:issue:8"
    assert issue["metadata"] == {
        "source_uri": settings["api_endpoint"] + "/apps/jira/browse/DOCS-8",
        "source_type": "jira-dc-issue",
        "project": "42",
        "title": "DOCS-8 Stav",
        "status": "Nové",
        "updated_at": "2026-03-01T09:00:00Z",
        "labels": [],
    }
    assert issue["sections"][0]["text"] == "DOCS-8 Stav\n\n修正"
    assert issue["readers"] == ["grp:team"]
    visible = {key: value for key, value in FIELDS.items() if key != "description"}
    views["Bearer primary"] = pages({**ISSUE, "fields": visible})
    [issue] = sync("content").documents[0]["body"]["changes"]
    assert issue["sections"][0]["text"] == "DOCS-7 Stav"
    del settings["context_path"]
    views["Bearer primary"] = pages(SECURED)
    views["Bearer primary"][0]["maxResults"] = 1
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == []


@pytest.mark.parametrize(
    "last",
    [
        {"startAt": 0},
        {"startAt": True},
        {"maxResults": 52},
        {"maxResults": True},
        {"maxResults": 1, "issues": [SECURED]},
        {"total": None},
        {"warningMessages": ["partial"]},
        {"warningMessages": False},
        {"errorMessages": ["failed"]},
        {"errors": {"project": "invalid"}},
        {"errors": []},
        {"nextPageToken": "more"},
        {"names": []},
        {"schema": "partial"},
        {"issues": []},
        {"issues": [SECURED]},
        {"issues": [SECURED, SECURED]},
        # DOCS-7 lost its level or got a new key since the first page.
        {"issues": [ISSUE, OTHER]},
        {"issues": [{**SECURED, "key": "NEW-7"}, OTHER]},
        # DOCS-6 left and DOCS-9 joined since the first page. DOCS-8 would be missing.
        {"issues": [OTHER, {**OTHER, "id": "9", "key": "DOCS-9"}]},
        {"issues": [SECURED, {**OTHER, "id": "08"}]},
        {"issues": [SECURED, {**OTHER, "id": str(2**63)}]},
        {"issues": [SECURED, {**OTHER, "key": "../DOCS-8"}]},
        *[
            {"issues": [SECURED, {**OTHER, "fields": {**FIELDS, **change}}]}
            for change in (
                {"project": {"id": "43"}, "security": {"id": "1"}},
                {"security": False},
                {"security": {"id": True}},
                {"summary": ""},
                {"description": {}},
                {"updated": "2026-03-01"},
                {"updated": "0001-01-01T00:00:00+0100"},
            )
        ],
    ],
)
def test_bad_search_result(jira, last):
    sync, views, *_ = jira
    views["Bearer primary"][1].update(last)
    with pytest.raises(ValueError, match=r"^jira_dc_(issue|search)_invalid$"):
        sync("reconcile")


@pytest.mark.parametrize(
    ("totals", "date", "created", "passes"),
    [
        ((3, 4, 4), DATE, "2026-03-02T10:00:01.000+0100", True),
        # An index that Jira is still filling grows by older issues. The first
        # total can count one created in the second that the header names.
        ((3, 4, 4), DATE, "2026-03-02T10:00:00.999+0100", False),
        ((3, 4, 4), DATE, "2026-03-02T10:00:01.000", False),
        ((3, 4, 4), DATE, None, False),
        ((3, 4, 4), None, "2026-03-02T10:00:01.000+0100", False),
        ((4, 3), DATE, "2026-03-02T10:00:01.000+0100", False),
    ],
)
def test_total_that_changes_during_a_scan(jira, totals, date, created, passes):
    sync, views, *_ = jira
    joined = {**OTHER, "id": "9", "key": "DOCS-9", "fields": {**FIELDS, "created": created}}
    results = pages(FIRST, SECURED, OTHER, joined)
    results[0]["Date"] = date
    for page, total in zip(results, totals, strict=False):
        page["total"] = total
    views["Bearer primary"] = results
    if passes:
        listing = sync("reconcile").documents[-1]["body"]
        assert listing["complete"]
        assert listing["root_ids"] == ["jira-dc:issue:8", "jira-dc:issue:9"]
    else:
        with pytest.raises(ValueError, match=r"^jira_dc_search_invalid$"):
            sync("reconcile")


def test_project_settings(jira):
    _, _, settings, _ = jira
    for value in (True, 0, "42 OR project = 43", 2**63):
        with pytest.raises(ConfigError, match="project_id"):
            Scope.parse({"project_id": value})
    for invalid in ({}, {**SCOPE, **ALL}, {**SCOPE, "exclude": ["HR"]}):
        with pytest.raises(AssertionError, match="scope"):
            testkit.check_config(testkit.check_provider("jira-dc"), settings, invalid)
        with pytest.raises(ConfigError):
            Scope.parse(invalid)
    for invalid in ({"project_keys": ["*", "DOCS"]}, {**ALL, "exclude": ["*"]}):
        with pytest.raises(ConfigError):
            Scope.parse(invalid)
    for field in ("project_keys", "exclude"):
        for bad in ([], [""], [42], ["DOCS", "DOCS"], ["A OR B"], ["A\n"], ["É"], ["1A"]):
            with pytest.raises(ConfigError, match=field):
                Scope.parse({**ALL, field: bad})
    for path in ("/jira\n", "//host", "/../jira", "/%2f", "/jira?x", "/jira/"):
        with pytest.raises(ConfigError, match="context_path"):
            Settings.parse({**settings, "context_path": path})
    with pytest.raises(ConfigError, match="api_endpoint"):
        Settings.parse({**settings, "api_endpoint": settings["api_endpoint"] + "\n"})


def test_delegated_issues(jira, monkeypatch):
    _, views, settings, calls = jira
    profiles = []
    for user in ("alice", "bob", "missing"):
        env = "FYRR_TEST_DC_" + user.upper()
        if user == "missing":
            monkeypatch.delenv(env, raising=False)
        else:
            monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "api_token": {"env": env}})
    settings["profiles"] = profiles
    source = {
        "source_id": "docs",
        "provider": "jira-dc",
        "permissions": "sync",
        "settings": settings,
        "scope": SCOPE,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }
    states = {
        "same": pages(ISSUE),
        "redacted": pages({**ISSUE, "fields": {**FIELDS, "description": None}}),
        "offset": pages({**ISSUE, "fields": {**FIELDS, "updated": "2026-03-01T03:30:00-0530"}}),
        "retimed": pages({**ISSUE, "fields": {**FIELDS, "updated": "2026-03-01T09:00:00.001Z"}}),
        "secured": pages(SECURED),
        "absent": pages(),
        "partial": pages(FIRST, ISSUE, OTHER),
    }
    states["partial"][1]["issues"] = []
    revisions = {}
    for state in ("same", "redacted"):
        views["Bearer primary"] = states[state]
        [content] = runtime.open_connector(source).content(None)
        [row] = content.changes.to_pylist()
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        revisions[state] = row["source_revision"]
    assert revisions["same"] != revisions["redacted"]
    assert calls == ["Bearer primary"] * 2

    original = {"jira-dc:issue:7": revisions["same"]}
    published_revisions = (*revisions.values(), "older")
    revisions["offset"] = revisions["same"]

    def scan(known=original):
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(chunks, []))
        )

    # Bob always sees the full issue. Alice's partial read must discard her first page.
    views["Bearer bob"] = states["same"]
    for primary, alice, published in product(
        sorted(states.keys() - {"partial"}), states, published_revisions
    ):
        calls.clear()
        views["Bearer primary"] = states[primary]
        views["Bearer alice"] = states[alice]
        [grant] = next(scan({"jira-dc:issue:7": published}).permissions(None)).documents
        expected = tuple(
            f"usr:profile:docs:{user}"
            for user, state in (("alice", alice), ("bob", "same"))
            if revisions.get(state) == published == revisions.get(primary)
        )
        assert grant.root_id == "jira-dc:issue:7"
        assert grant.readers == expected
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{published}:") == bool(expected)
        assert (
            calls
            == (["Bearer primary"] + ["Bearer alice"] * len(states[alice]) + ["Bearer bob"]) * 2
        )

    views["Bearer primary"] = states["partial"]
    with pytest.raises(ValueError, match="jira_dc_search_invalid"):
        next(scan().permissions(None))
    views["Bearer primary"] = states["same"]
    views["Bearer alice"] = states["partial"]
    assert [user.id for user in next(scan().members(None)).users] == ["profile:docs:bob"]
    views["Bearer primary"] = states["secured"]
    [change] = next(scan().content(None)).changes.to_pylist()
    assert change["root_id"] == "jira-dc:issue:7" and change["op"] == "delete"

    # A complete search may legitimately return just one of two published issues.
    views["Bearer primary"] = pages(ISSUE, OTHER)
    views["Bearer alice"] = pages(OTHER)
    [content] = runtime.open_connector(source).content(None)
    both = {row["root_id"]: row["source_revision"] for row in content.changes.to_pylist()}
    grants = next(scan(both).permissions(None)).documents
    assert {g.root_id: g.readers for g in grants} == {
        "jira-dc:issue:7": ("usr:profile:docs:bob",),
        "jira-dc:issue:8": ("usr:profile:docs:alice",),
    }

    calls.clear()
    with monkeypatch.context() as patch:
        patch.delitem(profiles[0], "api_token")
        with pytest.raises(ConfigError, match="api_token"):
            scan()
    for shared in ("FYRR_TEST_DC_TOKEN", "FYRR_TEST_DC_BOB"):
        with monkeypatch.context() as patch:
            patch.setitem(profiles[0]["api_token"], "env", shared)
            with pytest.raises(ConfigError, match="dedicated token"):
                scan()
    with monkeypatch.context() as patch:
        patch.setenv("FYRR_TEST_DC_ALICE", "primary ")
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan().permissions(None))
    for user, reason in (("alice", "duplicate user ID"), ("bob\n", "user_id")):
        profiles[1]["user_id"] = user
        with pytest.raises(ConfigError, match=reason):
            scan()
    assert not calls


def open_source(settings, scope, known=None):
    source = {
        "source_id": "docs",
        "provider": "jira-dc",
        "permissions": "sync" if "profiles" in settings else "fixed",
        "readers": [] if "profiles" in settings else ["grp:team"],
        "settings": settings,
        "scope": scope,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }
    chunks = iter([list(known.items())]) if known is not None else iter([])
    return runtime.open_connector(
        source,
        revision_view=(lambda roots: known, lambda: next(chunks, []))
        if known is not None
        else None,
    )


def test_project_selection_and_moves(jira):
    sync, views, settings, calls = jira
    views["Bearer primary"] = pages(ISSUE)
    views["projects"] = [DOCS, HR, HELP, {**OPS, "archived": True}]
    numeric = sync("content", cursor="old-cursor")
    assert calls == ["Bearer primary"]
    [original] = numeric.documents[0]["body"]["changes"]
    assert len(original["source_revision"]) == 64
    scope = {**ALL, "exclude": ["HR"]}
    for selector in (scope, {"project_keys": ["DOCS"]}):
        calls.clear()
        [row] = sync("content", selector, numeric.cursor).documents[0]["body"]["changes"]
        assert calls == ["Bearer primary"] * 2
        assert row == {**original, "source_revision": "42-" + original["source_revision"]}

    views["Bearer primary", "45"] = pages(
        {**MOVED, "fields": {**FIELDS, "project": {"id": "45"}}, "key": "HELP-1"}
    )
    [service] = sync("content", {"project_keys": ["HELP"]}).documents[0]["body"]["changes"]
    assert service["metadata"]["project"] == "45"

    views["projects"] = [DOCS, HR, HELP, OPS]
    views["Bearer primary", "43"] = pages(MOVED)
    views["Bearer primary"] = pages()
    [added] = sync("content", scope, numeric.cursor).documents[0]["body"]["changes"]
    assert added["metadata"]["project"] == "43"
    # Both searches now return issue 7 under different keys.
    views["Bearer primary"] = pages(ISSUE, OTHER)
    both = {"project_keys": ["DOCS", "OPS", "HR"], "exclude": ["HR"]}
    for selector in (scope, both):
        calls.clear()
        rows = sync("content", selector).documents[0]["body"]["changes"]
        assert calls == ["Bearer primary"] * 3
        assert sorted(row["root_id"] for row in rows) == ["jira-dc:issue:7", "jira-dc:issue:8"]
        assert sync("reconcile", selector).documents[-1]["body"]["complete"]
    views["Bearer primary"] = pages(OTHER)
    known = {row["root_id"]: row["source_revision"] for row in rows}
    [change] = next(open_source(settings, scope, known).content(None)).changes.to_pylist()
    assert change["root_id"] == original["root_id"] and change["project"] == "43"
    known[change["root_id"]] = change["source_revision"]
    for lost in ([DOCS, HR], [DOCS, HR, {**OPS, "archived": True}]):
        views["projects"] = lost
        [delete] = next(open_source(settings, scope, known).content(None)).changes.to_pylist()
        assert delete["op"] == "delete" and delete["root_id"] == change["root_id"]


def test_uncertain_project_selection_preserves_content_and_access(jira):
    _, views, settings, calls = jira
    settings["profiles"] = []
    known = {"jira-dc:issue:7": "old"}
    for projects, scope, *headers in (
        (403, ALL),
        ([], ALL),
        (b'[{"id":"42"', ALL),
        ({"values": [DOCS], "isLast": False}, ALL),
        ([DOCS, DOCS], ALL),
        ([DOCS, {**OPS, "key": "DOCS"}], ALL),
        ([DOCS, {**HR, "archived": "false"}], ALL),
        ([DOCS, {**HR, "id": "1 OR 2"}], ALL),
        ([DOCS], {"project_keys": ["DOCS", "OPS"]}),
        ([DOCS], {**ALL, "exclude": ["DOCS"]}),
        ([DOCS, {**HR, "key": "PEOPLE"}], {**ALL, "exclude": ["HR"]}),
        ([DOCS, {**HR, "archived": True}], {**ALL, "exclude": ["HR"]}),
        ([{**DOCS, "archived": True}], ALL),
        ([HELP], ALL),
        ([DOCS], ALL, {"Content-Range": "items 0-0/2"}),
        ([DOCS], ALL, {"X-Total-Count": "2"}),
    ):
        views["projects"] = projects
        views["headers"] = headers[0] if headers else {}
        for method in ("content", "listing", "permissions", "members"):
            calls.clear()
            with pytest.raises(
                ValueError, match=r"^(http_failure|response_invalid|jira_project_invalid)$"
            ):
                next(getattr(open_source(settings, scope, known), method)(None))
            assert calls == ["Bearer primary"]


@pytest.mark.parametrize(
    ("status", "reason"), [(403, "forbidden"), (404, "not_found"), (500, "transient_failure")]
)
def test_unread_project_preserves_only_its_issues(jira, monkeypatch, status, reason):
    _, views, settings, _ = jira
    monkeypatch.setattr(_http.time, "sleep", lambda delay: None)
    monkeypatch.setenv("FYRR_TEST_DC_ALICE", "alice")
    settings["profiles"] = [{"user_id": "alice", "api_token": {"env": "FYRR_TEST_DC_ALICE"}}]
    views["projects"] = [DOCS, OPS, HELP]
    views["Bearer primary"] = pages(OTHER)
    views["Bearer primary", "43"] = pages(MOVED)
    source = open_source(settings, ALL)
    known = {
        r["root_id"]: r["source_revision"] for r in next(source.content(None)).changes.to_pylist()
    }
    assert source.skipped_projects == 1
    views["Bearer primary"] = [status]
    views["Bearer primary", "43"] = pages({**MOVED, "id": "9", "key": "OPS-2"})
    source = open_source(settings, ALL, known)
    assert [
        (row["op"], row["root_id"])
        for batch in source.content(None)
        for row in batch.changes.to_pylist()
    ] == [("upsert", "jira-dc:issue:9"), ("delete", "jira-dc:issue:7")]
    assert source._unread_counts() == {reason: 1}
    [listing] = open_source(settings, ALL, known).listing(None)
    assert listing.complete and listing.root_ids == ["jira-dc:issue:8", "jira-dc:issue:9"]
    assert not next(open_source(settings, ALL).listing(None)).complete
    legacy = {"jira-dc:issue:8": "previous"}
    assert "jira-dc:issue:8" in next(open_source(settings, ALL, legacy).listing(None)).root_ids
    views["Bearer alice"] = [403]
    views["Bearer alice", "43"] = views["Bearer primary", "43"] = pages(MOVED)
    grants = next(open_source(settings, ALL, known).permissions(None)).documents
    expected = {"jira-dc:issue:7": ("usr:profile:docs:alice",)}
    if status != 500:
        expected["jira-dc:issue:8"] = ()
    assert {g.root_id: g.readers for g in grants} == expected

    # A reader sees issue 8 on page one but fails to complete that project.
    views["Bearer primary"] = pages(OTHER)
    views["Bearer alice"] = [pages(OTHER, ISSUE, FIRST)[0], status]
    grants = next(open_source(settings, ALL, known).permissions(None)).documents
    assert {g.root_id: g.readers for g in grants} == {
        "jira-dc:issue:7": ("usr:profile:docs:alice",),
        "jira-dc:issue:8": (),
    }
