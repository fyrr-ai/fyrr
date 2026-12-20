"""Linear over loopback HTTP through the installed provider and Arrow contract."""

import json
from dataclasses import asdict
from itertools import product

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.linear.config import Scope

TEAM = "11111111-1111-4111-8111-111111111111"
OTHER = "22222222-2222-4222-8222-222222222222"
ISSUE: dict = {
    "id": "33333333-3333-4333-8333-333333333333",
    "identifier": "ENG-7",
    "title": "Hledání",
    "description": "修正 🦊",
    "url": "https://linear.app/acme/issue/ENG-7",
    "updatedAt": "2026-01-03T02:01:00Z",
    "team": {"id": TEAM},
    "project": {"name": "Search"},
    "state": {"name": "Started"},
}
SECOND = {
    **ISSUE,
    "id": "44444444-4444-4444-8444-444444444444",
    "identifier": "ENG-8",
    "url": "https://linear.app/acme/issue/ENG-8",
    "description": None,
    "project": None,
}


def page(*nodes, team=TEAM, more=False, cursor=None):
    info = {"hasNextPage": more, "endCursor": cursor}
    return {"data": {"team": {"id": team, "issues": {"nodes": nodes, "pageInfo": info}}}}


@pytest.fixture
def linear(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_LINEAR", "synthetic-personal-key")
    calls = []
    replies: list[dict] = []

    class Handler(JsonHandler):
        def do_POST(self):
            request = json.loads(self.read_body())
            calls.append((self.path, self.headers.get("Authorization"), request))
            if replies:
                self.send_json(200, replies.pop(0))
            else:
                self.send_json(400, {})

    with Serving(Handler) as server:
        settings = {"api_key": {"env": "FYRR_TEST_LINEAR"}, "api_endpoint": server.endpoint}

        def run(kind, *pages, teams=(TEAM,)):
            replies.extend(pages)
            return testkit.run_sync(
                "linear",
                kind,
                settings=settings,
                scope={"team_ids": list(teams)},
                readers=["grp:eng"],
            )

        yield run, calls, settings, replies


def test_team_issues(linear):
    run, calls, _, _ = linear
    pages = [page(ISSUE, more=True, cursor="opaque+/="), page(SECOND), page(team=OTHER)]
    content = run("content", *pages, teams=(TEAM, OTHER))
    first, second = content.documents[0]["body"]["changes"]
    assert first["root_id"] == "linear:issue:" + ISSUE["id"]
    assert first["readers"] == ["grp:eng"]
    assert first["metadata"] == {
        "source_type": "linear-issue",
        "source_uri": ISSUE["url"],
        "title": "ENG-7 Hledání",
        "updated_at": ISSUE["updatedAt"],
        "project": "Search",
        "status": "Started",
        "labels": [],
    }
    assert first["sections"][0]["text"] == "ENG-7 Hledání\n\n修正 🦊"
    assert second["sections"][0]["text"] == "ENG-8 Hledání"
    assert "project" not in second["metadata"]
    assert [(path, auth, req["variables"]) for path, auth, req in calls] == [
        ("/graphql", "synthetic-personal-key", {"team": team, "after": after})
        for team, after in [(TEAM, None), (TEAM, "opaque+/="), (OTHER, None)]
    ]
    assert all(
        req["query"].lstrip().startswith("query ")
        and "team(id: $team)" in req["query"]
        and "first: 50, after: $after, includeArchived: false, includeSubTeams: false"
        in req["query"]
        for _, _, req in calls
    )
    listing = run("reconcile", *pages, *pages, teams=(TEAM, OTHER))
    body = listing.documents[-1]["body"]
    assert body["complete"] and body["root_ids"] == [first["root_id"], second["root_id"]]


@pytest.mark.parametrize(
    ("pages", "error"),
    [
        ([page(ISSUE), {**page(ISSUE), "errors": [{"message": "private"}]}], "graphql_error"),
        ([{"data": {"team": None}}], "page_invalid"),
        ([page(team=OTHER)], "page_invalid"),
        ([page({**ISSUE, "team": {"id": OTHER}})], "issue_team_mismatch"),
        ([page({**ISSUE, "id": "ENG-7"})], "issue_invalid"),
        ([page({**ISSUE, "url": "https://linear.app.example/issue"})], "issue_invalid"),
        ([page({k: v for k, v in ISSUE.items() if k != "project"})], "issue_invalid"),
        ([page({k: v for k, v in ISSUE.items() if k != "state"})], "issue_invalid"),
        ([page({**ISSUE, "description": False})], "issue_invalid"),
        ([page({**ISSUE, "updatedAt": "2026-01-03T02:01:00"})], "issue_invalid"),
        ([page(*([ISSUE] * 51))], "pagination_invalid"),
        ([page(more=True, cursor="a")], "pagination_invalid"),
        ([page(ISSUE, more=True, cursor="a"), page()], "pagination_invalid"),
        ([page(ISSUE, more=True, cursor=" ")], "pagination_invalid"),
        ([page(ISSUE, more=0, cursor="a")], "pagination_invalid"),
        ([page(ISSUE, more=True)], "pagination_invalid"),
        (
            [page(ISSUE, more=True, cursor="a"), page(SECOND, more=True, cursor="a")],
            "pagination_invalid",
        ),
    ],
)
def test_incomplete_listing_fails(linear, pages, error):
    run, *_ = linear
    with pytest.raises(ValueError, match=f"^linear_{error}$"):
        run("reconcile", *pages)


def test_team_scope():
    for teams in ([TEAM, TEAM], ["ENG"]):
        with pytest.raises(ConfigError, match=r"scope\.team_ids"):
            Scope.parse({"team_ids": teams})


def test_delegated_issues(linear, monkeypatch):
    _, calls, settings, replies = linear
    profiles = []
    for user in ("alice", "bob", "missing"):
        env = "FYRR_TEST_LINEAR_" + user.upper()
        if user == "missing":
            monkeypatch.delenv(env, raising=False)
        else:
            monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "api_key": {"env": env}})
    settings["profiles"] = profiles
    source = {
        "source_id": "eng",
        "provider": "linear",
        "permissions": "sync",
        "settings": settings,
        "scope": {"team_ids": [TEAM]},
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }
    replies.append(page(ISSUE))
    [content] = runtime.open_connector(source).content(None)
    [row] = content.changes.to_pylist()
    assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
    assert [auth for _, auth, _ in calls] == ["synthetic-personal-key"]
    revision = row["source_revision"]

    def scan(published=revision):
        pages = iter([[(row["root_id"], published)]])
        return runtime.open_connector(source, revision_view=(None, lambda: next(pages, [])))

    views = {
        "same": [page(ISSUE)],
        "absent": [page()],
        "changed": [page({**ISSUE, "description": "redacted"})],
        "partial": [
            page(ISSUE, more=True, cursor="next"),
            {**page(SECOND), "errors": [{"message": "denied"}]},
        ],
    }
    for alice, bob, published in product(views, views, (revision, "older")):
        calls.clear()
        replies.extend([page(ISSUE), *views[alice], *views[bob]] * 2)
        [grant] = next(scan(published).permissions(None)).documents
        expected = tuple(
            f"usr:profile:eng:{user}"
            for user, view in (("alice", alice), ("bob", bob))
            if view == "same" and published == revision
        )
        assert grant.root_id == row["root_id"]
        assert grant.readers == expected
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(expected)
        assert [auth for _, auth, _ in calls] == (
            ["synthetic-personal-key"] + ["alice"] * len(views[alice]) + ["bob"] * len(views[bob])
        ) * 2

    replies.extend([page(ISSUE), page(ISSUE), *views["partial"]] * 2)
    assert [user.id for user in next(scan().members(None)).users] == ["profile:eng:alice"]
    first_pass = [page(ISSUE), page(ISSUE), page()]
    second_pass = [page(ISSUE), page(), page()]
    replies.extend(first_pass + second_pass)
    with pytest.raises(ValueError, match="unstable_permissions"):
        next(scan().permissions(None))

    replies.append({**page(ISSUE), "errors": [{"message": "denied"}]})
    with pytest.raises(ValueError, match=r"^linear_graphql_error$"):
        next(scan().permissions(None))

    calls.clear()
    with monkeypatch.context() as patch:
        patch.delitem(profiles[0], "api_key")
        with pytest.raises(ConfigError, match="api_key"):
            scan()
    for shared in ("FYRR_TEST_LINEAR", "FYRR_TEST_LINEAR_BOB"):
        with monkeypatch.context() as patch:
            patch.setitem(profiles[0]["api_key"], "env", shared)
            with pytest.raises(ConfigError, match="dedicated token"):
                scan()
    with monkeypatch.context() as patch:
        patch.setenv("FYRR_TEST_LINEAR_ALICE", "synthetic-personal-key ")
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan().permissions(None))
    profiles[1]["user_id"] = "alice"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan()
    assert not calls
