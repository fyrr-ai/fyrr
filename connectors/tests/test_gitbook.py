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
            response = views[auth][self.path]
            if callable(response):
                response = response()
            if isinstance(response, int):
                return self.send_json(response, {})
            self.send_json(200, response)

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
    assert [intro["source_revision"], setup["source_revision"]] == [
        "a14c3f78cd6d52071de9dc71d23fbc78888bd3d7b9e2f49397181106807ff84a",
        "82a94d5470758ae1876504edc0daed68adddc49d8e5c59d99e519770af546152",
    ]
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
    assert Scope.parse(ORG).spaces == ("*",)
    assert Scope.parse({**ORG, "spaces": ["s1", "s2"]}).spaces == ("s1", "s2")
    for invalid in ({}, {"space_id": "s1/changes/draft"}, {"space_id": "space\n"}):
        with pytest.raises(ConfigError, match="space_id"):
            Scope.parse(invalid)
    for invalid in (
        {**SCOPE, **ORG},
        {**SCOPE, "exclude": []},
        {**SCOPE, "organization_id": "org"},
        {"spaces": ["*"]},
        {"organization_id": "org", "exclude": ["hr"]},
        {**ORG, "organization_id": "org/"},
        {**ORG, "organization_id": "org\n"},
        *({**ORG, "spaces": ids} for ids in ([], [""], ["a", "a"], ["*", "a"], ["a/"])),
        *({**ORG, "exclude": ids} for ids in (["*"], ["a", "a"], ["a\n"])),
    ):
        with pytest.raises(ConfigError):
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

    def scan(known, scope=SCOPE, **kwargs):
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            {**source, "scope": scope, **kwargs},
            revision_view=(lambda roots: known, lambda: next(chunks, [])),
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


ORG = {"organization_id": "org", "spaces": ["*"], "exclude": ["hr"]}
FIRST = "/v1/orgs/org/spaces?limit=1000"
NEXT = FIRST + "&page=next%2B%2F%3D"
OTHER = "/v1/spaces/other/revisions/rev1"
OTHER_PAGE = OTHER + "/page/intro?format=markdown&dereferenced=false"


def add_space(data, space):
    data[NEXT]["items"].append({**data[SPACE], "id": space})
    page = {**INTRO, "pages": [], "urls": {"app": f"https://app.gitbook.com/s/{space}/"}}
    data[OTHER.replace("other", space) + "/pages"] = {"pages": [page]}
    data[OTHER_PAGE.replace("other", space)] = {**page, "markdown": "Druhý"}


@pytest.fixture
def organization(delegated):
    scan, settings, views, calls = delegated
    data = views[PRIMARY]
    data[FIRST] = {
        "items": [data[SPACE], {**data[SPACE], "id": "style", "type": "styleguide"}],
        "next": {"page": "next+/="},
    }
    data[NEXT] = {"items": []}
    add_space(data, "other")
    data[NEXT]["items"].append({**data[SPACE], "id": "hr"})
    return scan, settings, views, calls


def test_organization(organization):
    scan, settings, views, calls = organization
    data = views[PRIMARY]
    known = {}

    def read(cursor, **kwargs):
        calls.clear()
        batches = list(scan(known, ORG, **kwargs).content(cursor))
        changes = {}
        for batch in batches:
            for row in batch.changes.to_pylist():
                changes[row["root_id"]] = row
                if row["op"] == "upsert":
                    known[row["root_id"]] = row["source_revision"]
        return changes, batches[-1].cursor if batches else cursor

    rows, cursor = read(None)
    assert [path for _, path in calls] == [
        FIRST,
        NEXT,
        TREE,
        PAGE,
        CHILD,
        OTHER + "/pages",
        OTHER_PAGE,
    ]
    assert {root: r["project"] for root, r in rows.items()} == {
        "gitbook:-s_1:intro": "-s_1",
        "gitbook:-s_1:setup": "-s_1",
        "gitbook:other:intro": "other",
    }
    legacy = next(scan({}).content(None)).changes.to_pylist()
    assert all(known[r["root_id"]] == r["source_revision"] for r in legacy)
    views[ALICE] = {**data, FIRST: {"items": [data[SPACE]]}}
    [grants] = scan(known, {**ORG, "spaces": ["-s_1", "other"]}).permissions(None)
    assert {g.root_id for g in grants.documents if "usr:profile:docs:alice" in g.readers} == {
        "gitbook:-s_1:intro",
        "gitbook:-s_1:setup",
    }
    assert read(cursor) == ({}, cursor)
    assert calls == [(PRIMARY, FIRST), (PRIMARY, NEXT)]
    [listing] = scan(known, ORG).listing(None)
    calls.clear()
    [listing] = scan(known, ORG).listing(listing.cursor)
    assert listing.complete and set(listing.root_ids) == known.keys()
    assert [p for _, p in calls] == [FIRST, NEXT] * 2

    add_space(data, "new")
    changes, cursor = read(cursor)
    assert list(changes) == ["gitbook:new:intro"]
    assert len(calls) == 4
    data[SPACE]["revision"] = "rev2"
    for path in (TREE, PAGE, CHILD):
        data[path.replace("rev1", "rev2")] = data[path]
    data[CHILD.replace("rev1", "rev2")] = {**data[CHILD], "markdown": "Změna"}
    changes, cursor = read(cursor)
    assert list(changes) == ["gitbook:-s_1:setup"]
    assert [p for _, p in calls] == [
        FIRST,
        NEXT,
        *(p.replace("rev1", "rev2") for p in (TREE, PAGE, CHILD)),
    ]
    del known["gitbook:other:intro"]
    changes, cursor = read(cursor)
    assert list(changes) == ["gitbook:other:intro"]
    assert not read(cursor, full=True)[0] and len(calls) == 9

    present = data[NEXT]
    absent = {"items": present["items"][1:]}
    data[NEXT] = iter([absent, present]).__next__
    changes, cursor = read(cursor)
    assert not changes
    data[NEXT] = absent
    changes, cursor = read(cursor)
    assert [(root, r["op"]) for root, r in changes.items()] == [("gitbook:other:intro", "delete")]
    assert [p for _, p in calls] == [FIRST, NEXT] * 2

    def explicit(cursor=None):
        return testkit.run_sync(
            "gitbook", "content", settings=settings, scope={**ORG, "spaces": ["new"]}, cursor=cursor
        )

    result = explicit()
    assert [r["root_id"] for r in result.documents[0]["body"]["changes"]] == ["gitbook:new:intro"]
    calls.clear()
    assert not explicit(result.cursor).documents
    assert [p for _, p in calls] == [FIRST, NEXT]


@pytest.mark.parametrize(
    "status,reason", [(403, "forbidden"), (404, "not_found"), (500, "transient_failure")]
)
def test_unread_space(organization, status, reason, monkeypatch):
    monkeypatch.setattr("fyrr_connectors._http.time.sleep", lambda _: None)
    scan, _, views, _ = organization
    data = views[PRIMARY]
    first = list(scan({}, ORG).content(None))
    known = {r["root_id"]: r["source_revision"] for r in first[0].changes.to_pylist()}
    views[BOB] = data
    views[ALICE] = {**data, CHILD: status}
    [grants] = scan(known, ORG).permissions(None)
    assert {d.root_id: d.readers for d in grants.documents} == {
        root: ("usr:profile:docs:alice", "usr:profile:docs:bob")
        if "other" in root
        else ("usr:profile:docs:bob",)
        for root in known
    }
    data[SPACE]["revision"] = "rev2"
    data[TREE.replace("rev1", "rev2")] = {"pages": [SETUP]}
    failed = CHILD.replace("rev1", "rev2")
    data[failed] = status
    data[NEXT]["items"][0]["revision"] = "rev2"
    data[OTHER.replace("rev1", "rev2") + "/pages"] = data[OTHER + "/pages"]
    data[OTHER_PAGE.replace("rev1", "rev2")] = {**data[OTHER_PAGE], "markdown": "Updated"}
    source = scan(known, ORG)
    batches = list(source.content(first[-1].cursor))
    assert [(r["op"], r["root_id"]) for b in batches for r in b.changes.to_pylist()] == [
        ("upsert", "gitbook:other:intro")
    ]
    assert source._unread_counts() == {reason: 1}
    [listing] = scan(known, ORG).listing(None)
    assert listing.complete and set(listing.root_ids) == known.keys()
    [grants] = scan(known, ORG).permissions(None)
    by_root = {d.root_id: d.readers for d in grants.documents}
    for root in ("gitbook:-s_1:intro", "gitbook:-s_1:setup"):
        if status == 500:
            assert root not in by_root
        else:
            assert by_root[root] == ()
    data[failed] = data[CHILD]
    [deleted] = [
        r
        for b in scan(known, ORG).content(batches[-1].cursor)
        for r in b.changes.to_pylist()
        if r["op"] == "delete"
    ]
    assert deleted["root_id"] == "gitbook:-s_1:intro"


@pytest.mark.parametrize(
    "scope, empty",
    [
        ({**ORG, "spaces": ["-s_1", "typo"]}, False),
        ({**ORG, "spaces": ["typo"]}, False),
        ({**ORG, "exclude": ["typo"]}, False),
        ({**ORG, "exclude": ["-s_1", "other", "hr"]}, False),
        ({"organization_id": "org", "spaces": ["*"]}, True),
    ],
    ids=["missing-space", "unknown-space", "unknown-exclusion", "empty-selection", "empty-list"],
)
def test_incomplete_organization(organization, scope, empty):
    scan, settings, views, calls = organization
    if empty:
        views[PRIMARY][FIRST] = {"items": []}
    known = {"gitbook:other:intro": "old"}
    # Even a pending upsert can be published before a later listing error.
    with pytest.raises(ValueError, match=r"^gitbook_space_invalid$"):
        next(scan(known, scope, permissions="fixed", readers=["grp:docs"]).content(None))
    with pytest.raises(ValueError, match=r"^gitbook_space_invalid$"):
        next(scan(known, scope).listing(None))
    settings["profiles"].clear()
    with pytest.raises(ValueError, match=r"^gitbook_space_invalid$"):
        next(scan(known, scope).permissions(None))
    assert all(path in (FIRST, NEXT) for _, path in calls)


def test_incomplete_organization_page(organization):
    scan, _, views, _ = organization
    data = views[PRIMARY]
    for last, code in (
        ({"items": [data[SPACE]]}, "gitbook_space_invalid"),
        ({**data[NEXT], "next": data[FIRST]["next"]}, "invalid_page"),
        ({"items": [], "count": 3}, "invalid_page"),
        ({"items": [], "next": {}}, "invalid_page"),
        ({"items": [], "partial": True}, "invalid_page"),
    ):
        data[NEXT] = last
        with pytest.raises(ValueError, match=code):
            list(scan({"gitbook:old:intro": "old"}, ORG).listing(None))
