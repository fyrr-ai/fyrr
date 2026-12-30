"""Linear over loopback HTTP through the installed provider and Arrow contract."""

import json
import sys
from dataclasses import asdict
from itertools import product

import pytest
from fake_http import Holds, JsonHandler, Serving
from jsonschema import Draft202012Validator

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.linear.config import Scope

TEAM = "11111111-1111-4111-8111-111111111111"
OTHER = "22222222-2222-4222-8222-222222222222"
COMMENT = {
    "issueId": "33333333-3333-4333-8333-333333333333",
    "url": "https://linear.app/acme/issue/ENG-7#comment-123abc",
    "createdAt": "2026-01-04T10:00:00Z",
    "body": "Řešení 🦊",
    "user": {"displayName": "Zoë\nŠ."},
    "externalUser": None,
    "botActor": None,
}
REPLY = {
    **COMMENT,
    "url": "https://linear.app/acme/issue/ENG-7#comment-456def",
    "createdAt": "2026-01-05T10:00:00Z",
    "body": "確認",
    "user": None,
    "botActor": {"name": "Build"},
}


def comments(*nodes, more=False):
    return {"nodes": nodes, "pageInfo": {"hasNextPage": more}}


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
    "comments": comments(REPLY, COMMENT),
}
SECOND = {
    **ISSUE,
    "id": "44444444-4444-4444-8444-444444444444",
    "identifier": "ENG-8",
    "url": "https://linear.app/acme/issue/ENG-8",
    "description": None,
    "project": None,
    "comments": comments(),
}


def page(*nodes, team=TEAM, more=False, cursor=None):
    info = {"hasNextPage": more, "endCursor": cursor}
    return {"data": {"team": {"id": team, "issues": {"nodes": nodes, "pageInfo": info}}}}


if __name__ == "__main__":
    OPS = "55555555-5555-4555-8555-555555555555"
    holds = Holds()

    # UUID scopes serve the two issues compared by scripts/diff-vs-main.
    class Handler(JsonHandler):
        def do_POST(self):
            request = json.loads(self.read_body())
            if self.path == "/fake/grant":
                Handler.visible = True
                self.send_json(200, {"result": True})
            elif self.path == "/fake/revoke":
                Handler.revoked = True
                self.send_json(200, {"result": True})
            elif self.path == "/fake/hold":
                holds.hold(lambda: True)
                self.send_json(200, {"result": True})
            elif self.path == "/fake/release":
                holds.release()
                self.send_json(200, {"result": True})
            elif self.path == "/fake/parked":
                self.send_json(200, {"result": holds.parked()})
            elif self.path == "/fake/reassign":
                Handler.reassigned = request.get("enabled", True)
                self.send_json(200, {"result": True})
            elif self.path == "/fake/reads":
                self.send_json(200, {"result": Handler.reads})
            elif "teams(" in request["query"]:
                holds.wait()
                team = OTHER if self.reassigned else TEAM
                teams = comments({"key": "ENG", "id": team})
                if "OPS" in request["variables"]["keys"]:
                    teams["nodes"] += ({"key": "OPS", "id": OPS},)
                teams["pageInfo"]["endCursor"] = None
                self.send_json(200, {"data": {"teams": teams}})
            elif " key" in request["query"]:
                team = request["variables"]["team"]
                result = page(team=team)
                personal = self.headers["Authorization"] == "personal"
                if team == TEAM and self.visible and not (self.revoked and personal):
                    result = page(SECOND)
                if team == OTHER:
                    Handler.reads += 1
                    result = page(
                        {**SECOND, "team": {"id": OTHER}, "title": "Replacement"}, team=OTHER
                    )
                result["data"]["team"]["key"] = "OPS" if team == OPS else "ENG"
                self.send_json(200, result)
            else:
                self.send_json(200, page(ISSUE, SECOND))

        visible = revoked = False
        reassigned = False
        reads = 0

    with Serving(Handler) as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()


@pytest.fixture
def linear(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_LINEAR", "synthetic-personal-key")
    calls = []
    replies: list[dict | int] = []

    class Handler(JsonHandler):
        def do_POST(self):
            request = json.loads(self.read_body())
            calls.append((self.path, self.headers.get("Authorization"), request))
            if replies:
                reply = replies.pop(0)
                if isinstance(reply, int):
                    self.send_json(reply, {})
                else:
                    self.send_json(200, reply)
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
    inline = {**COMMENT, "issueId": None}
    issue = {
        **ISSUE,
        "comments": comments(REPLY, inline),
        "creator": {"id": TEAM, "displayName": "Zoë"},
        "assignee": {"id": OTHER, "displayName": "佐藤"},
        "priority": 1,
        "priorityLabel": "Urgent",
    }
    pages = [page(issue, more=True, cursor="opaque+/="), page(SECOND), page(team=OTHER)]
    content = run("content", *pages, teams=(TEAM, OTHER))
    first, second = content.documents[0]["body"]["changes"]
    assert first["root_id"] == "linear:issue:" + ISSUE["id"]
    assert first["readers"] == ["grp:eng"]
    assert first["attributes"] == ["type=issue", "priority=Urgent", "assignee=佐藤"]
    assert second["attributes"] == ["type=issue"]
    assert first["metadata"] == {
        "author": "Zoë",
        "source_type": "linear-issue",
        "source_uri": ISSUE["url"],
        "title": "ENG-7 Hledání",
        "updated_at": ISSUE["updatedAt"],
        "project": "Search",
        "status": "Started",
        "labels": [],
    }
    [section] = first["sections"]
    assert section["text"] == (
        "ENG-7 Hledání\n\n修正 🦊\n\n"
        f"Zoë Š. (2026-01-04): <{COMMENT['url']}>\nŘešení 🦊\n\n"
        f"Build (2026-01-05): <{REPLY['url']}>\n確認"
    )
    assert second["sections"][0]["text"] == "ENG-8 Hledání"
    assert "project" not in second["metadata"]
    assert [(path, auth, req["variables"]) for path, auth, req in calls] == [
        ("/graphql", "synthetic-personal-key", {"team": team, "after": after, "first": 50})
        for team, after in [(TEAM, None), (TEAM, "opaque+/="), (OTHER, None)]
    ]
    assert all(
        req["query"].lstrip().startswith("query ")
        and "creator { id displayName }" in req["query"]
        and "assignee { id displayName }" in req["query"]
        and "priority priorityLabel" in req["query"]
        and "team(id: $team)" in req["query"]
        and "comments(first: 30, orderBy: createdAt, includeArchived: false)" in req["query"]
        and "first: $first, after: $after, includeArchived: false, includeSubTeams: false"
        in req["query"]
        for _, _, req in calls
    )
    calls.clear()
    listing = run("reconcile", *pages, *pages, teams=(TEAM, OTHER))
    assert len(calls) == 6
    for _, _, req in calls:
        assert "priorityLabel" not in req["query"]
        assert "creator { id }" in req["query"] and "assignee { id }" in req["query"]
    body = listing.documents[-1]["body"]
    assert body["complete"] and body["root_ids"] == [first["root_id"], second["root_id"]]


def test_large_response_retries_the_same_cursor(linear, monkeypatch):
    run, calls, *_ = linear
    monkeypatch.setattr(_http, "MAX_RESPONSE", 2048)
    second = {**SECOND, "description": "x" * 1400}
    third = {**SECOND, "id": "55555555-5555-4555-8555-555555555555"}
    result = run(
        "content",
        page(ISSUE, more=True, cursor="a"),
        page(second, third),
        page(second, more=True, cursor="b"),
        page(third),
    )
    assert [row["root_id"] for row in result.documents[0]["body"]["changes"]] == [
        "linear:issue:" + issue["id"] for issue in (ISSUE, second, third)
    ]
    assert [(req["variables"]["after"], req["variables"]["first"]) for _, _, req in calls] == [
        (None, 50),
        ("a", 50),
        ("a", 25),
        ("b", 25),
    ]

    calls.clear()
    monkeypatch.setattr(_http, "MAX_RESPONSE", 1)
    with pytest.raises(ValueError, match=r"^response_limit$"):
        run("reconcile", *[page(ISSUE)] * 6)
    assert [req["variables"]["first"] for _, _, req in calls] == [50, 25, 12, 6, 3, 1]


def test_comment_window(linear):
    run, *_ = linear
    nodes = [{**COMMENT, "url": f"{ISSUE['url']}#comment-{i}", "user": None} for i in range(30)]
    nodes[0]["externalUser"] = {"displayName": "外部"}
    nodes[1]["user"] = {"displayName": "  "}
    nodes[2]["botActor"] = {"name": ""}
    result = run("content", page({**ISSUE, "comments": comments(*nodes, more=True)}))
    [row] = result.documents[0]["body"]["changes"]
    text = row["sections"][0]["text"]
    assert text.count("#comment-") == 30
    assert text.count("unknown (") == 29
    assert text.index("unknown (") < text.index("外部 (")
    assert nodes[0]["url"] in text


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
        ([page({k: v for k, v in ISSUE.items() if k != "comments"})], "issue_invalid"),
        ([page({**ISSUE, "comments": comments({**COMMENT, "issueId": OTHER})})], "issue_invalid"),
        (
            [page({**ISSUE, "comments": comments({**COMMENT, "url": ISSUE["url"]})})],
            "issue_invalid",
        ),
        ([page({**ISSUE, "comments": comments(COMMENT, COMMENT)})], "issue_invalid"),
        ([page({**ISSUE, "comments": comments(COMMENT, more=True)})], "pagination_invalid"),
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
    assert Scope.parse({"team_ids": ["ENG", TEAM]}).team_ids == ("ENG", TEAM)
    schema = Draft202012Validator(Scope.json_schema())
    for selected in (["*"], ["ENG", TEAM]):
        schema.validate({"team_ids": selected})
    for teams in (
        [],
        [TEAM, TEAM],
        ["ENG", "ENG"],
        [""],
        ["ENG-7"],
        ["a" * 10000],
        ["*", TEAM],
        ["ČAJ"],
        ["ENG\n"],
    ):
        for scope in ({"team_ids": teams}, {"team_ids": ["*"], "exclude": teams}):
            assert not schema.is_valid(scope)
            with pytest.raises(ConfigError):
                Scope.parse(scope)
    for scope in ({"team_ids": ["*"], "exclude": ["*"]}, {"team_ids": ["ENG"], "exclude": [TEAM]}):
        assert not schema.is_valid(scope)
        with pytest.raises(ConfigError, match=r"scope\.exclude"):
            Scope.parse(scope)


@pytest.mark.parametrize("mode", ["fixed", "sync"])
def test_display_rename_keeps_index_and_grants(linear, monkeypatch, mode):
    _, calls, settings, replies = linear
    source = {
        "source_id": "eng",
        "provider": "linear",
        "permissions": mode,
        "settings": settings,
        "scope": {"team_ids": [TEAM]},
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }
    if mode == "fixed":
        source["readers"] = ["grp:eng"]
    else:
        monkeypatch.setenv("FYRR_TEST_PROFILE", "personal")
        settings["profiles"] = [
            {"user_id": "alice", "linear_user_id": TEAM, "api_key": {"env": "FYRR_TEST_PROFILE"}}
        ]
    issue = {
        **ISSUE,
        "priority": 1,
        "priorityLabel": "Urgent",
        "creator": {"id": TEAM, "displayName": "Creator"},
        "assignee": {"id": OTHER, "displayName": "Assignee"},
    }
    replies.append(page(issue))
    [initial] = runtime.open_connector(source).content(None)
    [row] = initial.changes.to_pylist()

    def scan():
        pages = iter([[(row["root_id"], row["source_revision"])]])
        return runtime.open_connector(source, revision_view=(None, lambda: next(pages, [])))

    if mode == "sync":
        assert json.loads(row["connector_map"])["_fyrr_accounts"] == {
            "author": ["profile:eng:alice"]
        }
    issue["creator"]["displayName"] = "New name"
    issue["assignee"]["displayName"] = "New assignee name"
    if mode == "sync":
        reader = {**ISSUE, "creator": {"id": TEAM}, "assignee": {"id": OTHER}, "priority": 1}
        calls.clear()
        replies.extend([page(issue), page(reader)] * 2)
        [grant] = next(scan().permissions(None)).documents
        assert grant.readers == ("usr:profile:eng:alice",)
        for _, auth, req in calls:
            query = req["query"]
            if auth == "personal":
                assert "creator { id }" in query and "assignee { id }" in query
                assert "priority" in query and "priorityLabel" not in query
                assert "user { displayName }" in query
            else:
                assert "priorityLabel" in query
        replies.extend([page(issue), page({**reader, "priority": 2})] * 2)
        assert not next(scan().permissions(None)).documents[0].readers
    replies.append(page(issue))
    assert not list(scan().content(initial.cursor))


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

    for limit, personal, error in (
        ("_http.MAX_PAGES", page(ISSUE, more=True, cursor="a"), "request_limit"),
        ("_snapshot.MAX_ENTRIES", page(ISSUE, SECOND), "document_limit"),
    ):
        with monkeypatch.context() as patch:
            patch.setattr(f"fyrr_connectors.{limit}", 1)
            for kind in ("permissions", "members"):
                # Both passes would otherwise agree on an empty set of readers.
                replies.extend([page(ISSUE), personal, personal] * 2)
                with pytest.raises(ValueError, match=f"^{error}$"):
                    next(scan().run(kind, None))
                replies.clear()

    previous = revision
    cursor = content.cursor
    for nodes in (
        [REPLY, {**COMMENT, "body": "Oprava"}],
        [],
        [REPLY, COMMENT],
    ):
        changed = page({**ISSUE, "comments": comments(*nodes)})
        calls.clear()
        replies.extend([changed, changed])
        [batch] = scan(previous).content(cursor)
        [change] = batch.changes.to_pylist()
        assert change["source_revision"] != previous
        assert change["permission_revision"] == "fyrr:require-proof:v1"
        text = change["sections"][0]["text"]
        assert text.count("#comment-") == len(nodes)
        assert all(node["body"] in text for node in nodes)
        previous, cursor = change["source_revision"], batch.cursor
        assert not list(scan(previous).content(cursor))
        assert len(calls) == 2
    assert previous == revision

    with monkeypatch.context() as patch:
        patch.setitem(source["limits"], "document_max_bytes", 64)
        replies.append(page(ISSUE))
        [oversized] = scan("older").content(cursor)
        [held] = oversized.changes.to_pylist()
        assert held["sections"][0]["text"] == "\0"

    views = {
        "same": [page(ISSUE)],
        "absent": [page()],
        "different_assignee": [page({**ISSUE, "assignee": {"id": OTHER, "displayName": "Eve"}})],
        "hidden_reply": [page({**ISSUE, "comments": comments(COMMENT)})],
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

    # Bob's inaccessible team must not freeze Carol's revocation.
    with monkeypatch.context() as patch:
        patch.setenv("FYRR_TEST_LINEAR_MISSING", "carol")
        patch.setitem(profiles[2], "user_id", "carol")
        replies.extend([page(ISSUE)] * 8)
        assert len(next(scan().permissions(None)).documents[0].readers) == 3
        for denied in [400, {"errors": [{"extensions": {"code": "INPUT_ERROR"}}]}]:
            replies.extend([page(ISSUE), page(ISSUE), denied, page()] * 4)
            [grant] = next(scan().permissions(None)).documents
            assert grant.readers == ("usr:profile:eng:alice",)
            assert [user.id for user in next(scan().members(None)).users] == ["profile:eng:alice"]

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


def test_check_reads_only_team_ids_and_refuses_partial_data(linear):
    from fake_http import check_source

    _, calls, settings, replies = linear
    assert check_source("linear", settings, {"team_ids": [TEAM[:-1]]}) == {
        "t": "failed",
        "cause": "other",
        "code": "linear_team_ids_invalid",
    }
    assert not calls
    scope = {"team_ids": [TEAM]}
    replies.append(page())
    assert check_source("linear", settings, scope) == {"t": "done", "count": 1}
    assert calls[0][2]["variables"] == {"team": TEAM}
    assert "issues" not in calls[0][2]["query"]
    for code, cause in [
        ("FORBIDDEN", "permission_missing"),
        ("UNAUTHENTICATED", "credential_refused"),
        ("private-name", "other"),
    ]:
        replies.append({**page(), "errors": [{"extensions": {"code": code}}]})
        assert check_source("linear", settings, scope) == {
            "t": "failed",
            "cause": cause,
            "code": "linear_graphql_error" if cause == "other" else "http_failure",
        }
