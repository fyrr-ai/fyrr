"""GitBook space, revision tree and Markdown reads through local HTTP and Arrow."""

from dataclasses import asdict
from itertools import product

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.gitbook.config import Scope

PRIMARY = "Bearer test-token"
ALICE = "Bearer alice-token"
BOB = "Bearer bob-token"
SCOPE = {"space_id": "-s_1"}
SPACE = "/v1/spaces/-s_1"
BASE = SPACE + "/revisions/rev1"
TREE = BASE + "/pages"
PAGE = BASE + "/page/intro?format=markdown&dereferenced=false"
CHILD = BASE + "/page/setup?format=markdown&dereferenced=false"
SETUP_URL = "https://app.gitbook.com/o/org/s/-s_1/setup"
SETUP = {
    "type": "document",
    "id": "setup",
    "title": "Nastavení",
    "documentId": "body1",
    "urls": {"app": SETUP_URL},
    "description": "Příručka",
    "pages": [],
}
INTRO = {
    "type": "document",
    "id": "intro",
    "title": "Guide",
    "urls": {"app": "https://app.gitbook.com/s/-s_1/"},
    "pages": [SETUP],
}


@pytest.fixture
def gitbook(monkeypatch):
    monkeypatch.setenv("FYRR_GITBOOK_TOKEN", "test-token")
    responses = {
        SPACE: {"object": "space", "id": "-s_1", "revision": "rev1"},
        TREE: {
            "pages": [
                {"id": "docs", "type": "group", "pages": [INTRO]},
                {"id": "site", "type": "link", "url": "https://example.org"},
            ]
        },
        PAGE: {**INTRO, "markdown": ""},
        CHILD: {
            **SETUP,
            "markdown": "## 第一部\n\n**Úvod**",
            "updatedAt": "2026-03-01T10:00:00Z",
        },
    }
    views = {PRIMARY: responses}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers.get("Authorization")
            calls.append((auth, self.path))
            if auth not in views:
                return self.send_json(401, {})
            if self.path not in views[auth]:
                return self.send_json(404, {})
            self.send_json(200, views[auth][self.path])

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "access_token": {"env": "FYRR_GITBOOK_TOKEN"},
        }
        yield settings, views, calls


def fixed(settings, kind):
    return testkit.run_sync(
        "gitbook", kind, settings=settings, scope=SCOPE, readers=["grp:docs"]
    ).documents[0]["body"]


def test_active_revision(gitbook):
    settings, _, calls = gitbook
    intro, setup = fixed(settings, "content")["changes"]
    assert calls == [(PRIMARY, path) for path in (SPACE, TREE, PAGE, CHILD)]
    assert intro["sections"][0]["text"] == "Guide"
    assert setup["root_id"] == "gitbook:-s_1:setup"
    assert setup["readers"] == ["grp:docs"]
    assert setup["sections"][0]["text"] == "Nastavení\n\nPříručka\n\n## 第一部\n\n**Úvod**"
    assert setup["metadata"] == {
        "source_type": "gitbook-page",
        "source_uri": SETUP_URL,
        "title": "Nastavení",
        "project": "-s_1",
        "updated_at": "2026-03-01T10:00:00Z",
        "labels": [],
    }
    listing = fixed(settings, "reconcile")
    assert listing["complete"] and listing["root_ids"] == ["gitbook:-s_1:intro", setup["root_id"]]


@pytest.mark.parametrize(
    ("path", "changes", "error"),
    [
        (SPACE, {"id": "other"}, "space_invalid"),
        (SPACE, {"revision": "../changes/draft"}, "id_invalid"),
        (SPACE, {"deletedAt": "2026-03-01"}, "revision_invalid"),
        (SPACE, {"draft": True}, "revision_invalid"),
        (TREE, {"partial": True}, "revision_invalid"),
        (TREE, {"next": {"page": "more"}}, "revision_invalid"),
        (TREE, {"space": "other"}, "revision_invalid"),
        (TREE, {"pages": [{"type": "group", "id": "docs"}]}, "tree_invalid"),
        (TREE, {"pages": [SETUP, SETUP]}, "tree_invalid"),
        (TREE, {"pages": [{**SETUP, "type": "unknown"}]}, "tree_invalid"),
        (TREE, {"pages": [{**SETUP, "draft": True}]}, "revision_invalid"),
        (PAGE, {"pages": []}, "page_mismatch"),
        (CHILD, {"id": "other"}, "page_mismatch"),
        (CHILD, {"documentId": "other"}, "page_mismatch"),
        (CHILD, {"revision": "other"}, "revision_invalid"),
        (CHILD, {"draft": True}, "revision_invalid"),
        (CHILD, {"urls": {"app": "https://app.gitbook.com/s/other/setup"}}, "page_mismatch"),
        (CHILD, {"markdown": None}, "page_invalid"),
        (CHILD, {"truncated": True}, "revision_invalid"),
        (CHILD, {"updatedAt": "2026-03-01"}, "timestamp_invalid"),
    ],
)
def test_incomplete_revision_cannot_reconcile(gitbook, path, changes, error):
    settings, views, _ = gitbook
    responses = views[PRIMARY]
    responses[path] = {**responses[path], **changes}
    with pytest.raises(ValueError, match=f"^gitbook_{error}$"):
        fixed(settings, "reconcile")


def test_explicit_space():
    for invalid in ({}, {"space_id": "s1/changes/draft"}, {"space_id": "space\n"}):
        with pytest.raises(ConfigError, match="space_id"):
            Scope.parse(invalid)


@pytest.fixture
def delegated(gitbook, monkeypatch):
    settings, views, calls = gitbook
    settings["profiles"] = []
    for user in ("alice", "bob"):
        env = "FYRR_GITBOOK_" + user.upper()
        monkeypatch.setenv(env, user + "-token")
        settings["profiles"].append({"user_id": user, "access_token": {"env": env}})
    source = {
        "source_id": "docs",
        "provider": "gitbook",
        "permissions": "sync",
        "settings": settings,
        "scope": SCOPE,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known):
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(chunks, []))
        )

    return scan, settings, views, calls


def test_delegated_pages(delegated):
    scan, settings, views, calls = delegated
    full = views[PRIMARY]
    edited = {path.replace("rev1", "rev2"): data for path, data in full.items()}
    edited[SPACE] = {**full[SPACE], "revision": "rev2"}
    edited[CHILD.replace("rev1", "rev2")] = {**full[CHILD], "markdown": "New text"}
    limited = {
        SPACE: full[SPACE],
        TREE: {"pages": [{**INTRO, "pages": []}]},
        PAGE: {**full[PAGE], "pages": []},
    }
    states = {
        "full": full,
        "edited": edited,
        "limited": limited,
        "redacted": {**full, CHILD: {**full[CHILD], "markdown": ""}},
        "failed": {**full, CHILD: {**full[CHILD], "partial": True}},
    }
    intro, setup = "gitbook:-s_1:intro", "gitbook:-s_1:setup"
    # Model the rendered version of each page independently of the SDK digest.
    versions = {
        "full": {intro: 1, setup: 1},
        "edited": {intro: 1, setup: 2},
        "limited": {intro: 1},
        "redacted": {intro: 1, setup: 3},
        "failed": {},
    }
    revisions = {}
    for state in ("full", "edited", "limited"):
        views[PRIMARY] = states[state]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        revisions[state] = {r["root_id"]: r["source_revision"] for r in rows}
        assert revisions[state].keys() == versions[state].keys()
    assert revisions["full"][setup] != revisions["edited"][setup]
    assert {auth for auth, _ in calls} == {PRIMARY}

    views[BOB] = full
    for primary, alice, published in product(revisions, states, revisions):
        views[PRIMARY], views[ALICE] = states[primary], states[alice]
        known = revisions[published]
        grants = next(scan(known).permissions(None)).documents
        assert [g.root_id for g in grants] == sorted(known)
        for grant in grants:
            root = grant.root_id
            expected = tuple(
                f"usr:profile:docs:{user}"
                for user, personal in (("alice", alice), ("bob", "full"))
                if versions[personal].get(root)
                == versions[primary].get(root)
                == versions[published][root]
            )
            assert grant.readers == expected
            assert grant.permission_revision.startswith(f"fyrr:proof:v1:{known[root]}:") == bool(
                expected
            )

    known = revisions["full"]
    views[PRIMARY] = states["failed"]
    with pytest.raises(ValueError, match="gitbook_revision_invalid"):
        next(scan(known).permissions(None))
    views[PRIMARY], views[ALICE] = full, states["failed"]
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:docs:bob"]
    views[PRIMARY] = limited
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == setup
    settings["profiles"].clear()
    assert all(not g.readers for g in next(scan(known).permissions(None)).documents)


def test_profile_credentials(delegated, monkeypatch):
    scan, settings, views, calls = delegated
    views[BOB] = views[ALICE] = views[PRIMARY]
    rows = next(scan({}).content(None)).changes.to_pylist()
    known = {r["root_id"]: r["source_revision"] for r in rows}
    alice, bob = settings["profiles"]
    calls.clear()
    for field, value, error in (
        ("user_id", bob["user_id"], "duplicate user ID"),
        ("user_id", "alice\n", "whitespace"),
        ("access_token", settings["access_token"], "dedicated token"),
        ("access_token", bob["access_token"], "dedicated token"),
    ):
        with monkeypatch.context() as patch:
            patch.setitem(alice, field, value)
            with pytest.raises(ConfigError, match=error):
                scan(known)
    env = alice["access_token"]["env"]
    monkeypatch.setenv(env, "test-token")
    with pytest.raises(ConfigError, match="dedicated token"):
        next(scan(known).permissions(None))
    assert not calls
    for token in (None, "invalid\n"):
        if token is None:
            monkeypatch.delenv(env)
        else:
            monkeypatch.setenv(env, token)
        grants = next(scan(known).permissions(None)).documents
        assert [g.readers for g in grants] == [("usr:profile:docs:bob",)] * 2
        assert [auth for auth, _ in calls] == ([PRIMARY] * 4 + [BOB] * 4) * 2
        calls.clear()
