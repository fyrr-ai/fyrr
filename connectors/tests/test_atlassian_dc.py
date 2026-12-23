"""Jira Data Center through the installed entry point and loopback REST search."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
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
            start = params.pop("startAt", [])
            expected = {
                "maxResults": ["51"],
                "jql": ["project = 42 AND level is EMPTY ORDER BY created ASC, key ASC"],
                "fields": ["summary,description,project,status,created,updated,security"],
            }
            results = views.get(auth, [])
            if (
                url.path != settings.get("context_path", "") + "/rest/api/2/search"
                or params != expected
                or len(start) != 1
                or not start[0].isdigit()
                or int(start[0]) >= len(results)
            ):
                return self.send_json(400, {})
            page = dict(results[int(start[0])])
            date = page.pop("Date", None)
            self.send_json(200, page, {"Date": date} if date else None)

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "context_path": "/apps/jira",
            "api_token": {"env": "FYRR_TEST_DC_TOKEN"},
        }

        def sync(kind):
            return testkit.run_sync(
                "jira-dc", kind, settings=settings, scope=SCOPE, readers=["grp:team"]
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
