"""YouTrack project scans through the installed provider and a loopback server."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.youtrack.config import Scope, Settings

ISSUE = {
    "id": "2-8",
    "idReadable": "ENG-8",
    "summary": "Hledání",
    "description": "修正 🦊",
    "updated": 1700000000123,
    "project": {"id": "0-7", "name": "Engineering"},
    "isDraft": False,
    "visibility": {"$type": "UnlimitedVisibility"},
}
LIMITED = {"$type": "LimitedVisibility"}


@pytest.fixture
def youtrack(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_YOUTRACK", "primary")
    views = {"Bearer primary": {}}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers.get("Authorization")
            calls.append(auth)
            pages = views.get(auth, {})
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            skip = query.pop("$skip", [])
            fields = "id,idReadable,summary,description,updated,project(id,name),isDraft,visibility"
            if (
                url.path != "/api/admin/projects/0-7/issues"
                or query != {"fields": [fields], "$top": ["100"]}
                or len(skip) != 1
                or skip[0] not in pages
            ):
                return self.send_json(400, {})
            self.send_json(200, pages[skip[0]])

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "token": {"env": "FYRR_TEST_YOUTRACK"}}

        def sync(kind):
            return testkit.run_sync(
                "youtrack",
                kind,
                settings=settings,
                scope={"project_id": "0-7"},
                readers=["grp:eng"],
            )

        yield sync, views, settings, calls


def test_project_issues(youtrack):
    sync, views, settings, _ = youtrack
    origin = settings["api_endpoint"]
    pages = views["Bearer primary"]
    pages["0"] = [
        {**ISSUE, "id": "2-1", "visibility": LIMITED},
        {**ISSUE, "id": "2-2", "isDraft": True},
    ]
    pages["2"] = [
        ISSUE,
        {**ISSUE, "id": "2-9", "idReadable": "ENG-9", "summary": None, "description": None},
    ]
    pages["4"] = []
    first, second = sync("content").documents[0]["body"]["changes"]
    assert first["root_id"] == "youtrack:issue:2-8"
    assert first["readers"] == ["grp:eng"]
    assert first["sections"][0]["text"] == "ENG-8 Hledání\n\n修正 🦊"
    assert first["metadata"] == {
        "source_type": "youtrack-issue",
        "source_uri": f"{origin}/issue/ENG-8",
        "title": "ENG-8 Hledání",
        "project": "Engineering",
        "updated_at": "2023-11-14T22:13:20.123Z",
        "labels": [],
    }
    assert second["sections"][0]["text"] == "ENG-9"
    pages["2"][0] = {**ISSUE, "visibility": LIMITED}
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == ["youtrack:issue:2-9"]


@pytest.mark.parametrize(
    ("page", "reason"),
    [
        ([{**ISSUE, "project": {"id": "0-8"}, "visibility": LIMITED}], "project_mismatch"),
        (
            [{key: value for key, value in ISSUE.items() if key != "visibility"}],
            "visibility_invalid",
        ),
        ([{**ISSUE, "visibility": None}], "visibility_invalid"),
        ([{**ISSUE, "visibility": {"$type": "Unknown"}}], "visibility_invalid"),
        (
            [{**ISSUE, "visibility": {**ISSUE["visibility"], "permittedUsers": ["a"]}}],
            "visibility_invalid",
        ),
        ([{**ISSUE, "isDraft": 0}], "visibility_invalid"),
        ([{**ISSUE, "summary": True}], "issue_invalid"),
        ([{**ISSUE, "id": "ENG-8"}], "issue_invalid"),
        ([{**ISSUE, "updated": True}], "timestamp_invalid"),
        ([{**ISSUE, "description": {}}], "issue_invalid"),
        ([{**ISSUE, "id": "2-1", "visibility": LIMITED}], "page_invalid"),
        ([{**ISSUE, "id": f"2-{i}"} for i in range(100, 201)], "page_invalid"),
        ({"error": "partial"}, "page_invalid"),
    ],
)
def test_incomplete_listing_fails(youtrack, page, reason):
    sync, views, *_ = youtrack
    pages = views["Bearer primary"]
    pages["0"] = [{**ISSUE, "id": "2-1", "visibility": LIMITED}]
    pages["1"] = page
    with pytest.raises(ValueError, match=f"^youtrack_{reason}$"):
        sync("reconcile")


def test_project_scope(youtrack):
    _, _, settings, _ = youtrack
    with pytest.raises(ConfigError, match="api_endpoint"):
        Settings.parse({**settings, "api_endpoint": settings["api_endpoint"] + "\n"})
    for project in ("ENG", "0-7/issues", "0-7,0-8", "0-7\n"):
        with pytest.raises(ConfigError, match="project_id"):
            Scope.parse({"project_id": project})


def test_delegated_issues(youtrack, monkeypatch):
    _, views, settings, calls = youtrack
    profiles = []
    for user in ("alice", "bob", "missing"):
        env = "FYRR_TEST_YOUTRACK_" + user.upper()
        if user == "missing":
            monkeypatch.delenv(env, raising=False)
        else:
            monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "token": {"env": env}})
    settings["profiles"] = profiles
    source = {
        "source_id": "eng",
        "provider": "youtrack",
        "permissions": "sync",
        "settings": settings,
        "scope": {"project_id": "0-7"},
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }
    states = {
        "same": {"0": [ISSUE], "1": []},
        "no summary": {"0": [{**ISSUE, "summary": None}], "1": []},
        "changed": {"0": [{**ISSUE, "description": None}], "1": []},
        "retimed": {"0": [{**ISSUE, "updated": ISSUE["updated"] + 1}], "1": []},
        "restricted": {"0": [{**ISSUE, "visibility": LIMITED}], "1": []},
        "draft": {"0": [{**ISSUE, "isDraft": True}], "1": []},
        "absent": {"0": []},
        "partial": {"0": [ISSUE], "1": [{"id": "2-9", "project": ISSUE["project"]}]},
    }
    revisions = {}
    for state in ("same", "no summary"):
        calls.clear()
        views["Bearer primary"] = states[state]
        [content] = runtime.open_connector(source).content(None)
        [row] = content.changes.to_pylist()
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        assert calls == ["Bearer primary"] * 2
        revisions[state] = row["source_revision"]
    assert revisions["same"] != revisions["no summary"]

    def scan(published=revisions["same"]):
        known = {row["root_id"]: published}
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(pages, []))
        )

    # Bob always sees the original issue. Alice's failed read must not revoke Bob.
    views["Bearer bob"] = states["same"]
    for primary, alice, published in product(
        sorted(states.keys() - {"partial"}), states, (*revisions.values(), "older")
    ):
        calls.clear()
        views["Bearer primary"] = states[primary]
        views["Bearer alice"] = states[alice]
        [grant] = next(scan(published).permissions(None)).documents
        expected = tuple(
            f"usr:profile:eng:{user}"
            for user, state in (("alice", alice), ("bob", "same"))
            if state == primary and published == revisions.get(state)
        )
        assert grant.root_id == row["root_id"]
        assert grant.readers == expected
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{published}:") == bool(expected)
        one_pass = (
            ["Bearer primary"] * len(states[primary])
            + ["Bearer alice"] * len(states[alice])
            + ["Bearer bob"] * 2
        )
        assert calls == one_pass * 2

    views["Bearer primary"] = states["partial"]
    with pytest.raises(ValueError, match="youtrack_visibility_invalid"):
        next(scan().permissions(None))
    views["Bearer primary"] = states["same"]
    views["Bearer alice"] = states["partial"]
    assert [user.id for user in next(scan().members(None)).users] == ["profile:eng:bob"]
    views["Bearer primary"] = states["restricted"]
    [change] = next(scan().content(None)).changes.to_pylist()
    assert change["root_id"] == row["root_id"] and change["op"] == "delete"

    calls.clear()
    with monkeypatch.context() as patch:
        patch.delitem(profiles[0], "token")
        with pytest.raises(ConfigError, match="token"):
            scan()
    for shared in ("FYRR_TEST_YOUTRACK", "FYRR_TEST_YOUTRACK_BOB"):
        with monkeypatch.context() as patch:
            patch.setitem(profiles[0]["token"], "env", shared)
            with pytest.raises(ConfigError, match="dedicated token"):
                scan()
    with monkeypatch.context() as patch:
        patch.setenv("FYRR_TEST_YOUTRACK_ALICE", "primary ")
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan().permissions(None))
    profiles[1]["user_id"] = "alice"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan()
    assert not calls
