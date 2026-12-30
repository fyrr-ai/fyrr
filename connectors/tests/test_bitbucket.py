"""One real HTTP and Arrow scan of Bitbucket Cloud pull requests and comments."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from jsonschema import Draft202012Validator

from fyrr_connectors import runtime, testkit
from fyrr_connectors.bitbucket.config import Scope, Settings
from fyrr_connectors.config import ConfigError

_PATH = "/2.0/repositories/fyrr/docs/pullrequests"
_QUERY = "state=OPEN&state=MERGED&state=DECLINED&state=SUPERSEDED&pagelen=50"


@pytest.fixture
def bitbucket(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_BITBUCKET", "test-token")
    pr = {
        "id": 7,
        "title": "Čas",
        "summary": {"raw": "修正"},
        "state": "MERGED",
        "draft": False,
        "destination": {"repository": {"full_name": "fyrr/docs"}},
        "updated_on": "2026-03-01T10:00:00Z",
    }
    comment = {
        "id": 1,
        "pullrequest": {"id": 7},
        "content": {"raw": "řešení"},
        "deleted": False,
        "pending": False,
        "inline": {"path": "docs.md"},
        "updated_on": pr["updated_on"],
    }
    drafts = [{**pr, "id": i, "draft": True} for i in range(10, 60)]
    first = {"values": drafts, "page": 1, "pagelen": 50, "size": 51}
    second = {"values": [pr], "page": 2, "pagelen": 50, "size": 51}
    comments = {
        "values": [
            comment,
            {**comment, "id": 2, "pending": True},
            {"id": 3, "pullrequest": {"id": 7}, "deleted": True},
        ],
        "page": 1,
        "pagelen": 50,
        "size": 3,
    }

    views = {"Bearer test-token": (first, comments)}
    calls, routes = [], {}

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            token = self.headers["Authorization"].removeprefix("Bearer ")
            calls.append((token, self.path))
            if token in routes:
                result = routes[token].get(self.path, 400)
                if isinstance(result, int):
                    return self.send_json(result, {}, {"Retry-After": "0"})
                return self.send_json(200, result)
            if view := views.get(self.headers.get("Authorization")):
                if url.path == _PATH and query == parse_qs(_QUERY):
                    return self.send_json(200, view[0])
                if url.path == _PATH and query == parse_qs(_QUERY + "&page=2"):
                    return self.send_json(200, second)
                if url.path == _PATH + "/7/comments" and query == {"pagelen": ["50"]}:
                    return self.send_json(200, view[1])
            self.send_json(400, {})

    with Serving(Handler) as server:
        first["next"] = f"{server.endpoint}{_PATH}?{_QUERY}&page=2"

        settings = {
            "api_endpoint": server.endpoint,
            "access_token": {"env": "FYRR_TEST_BITBUCKET"},
        }
        scope = {"workspace": "fyrr", "repository": "docs"}

        def sync(kind):
            return testkit.run_sync(
                "bitbucket",
                kind,
                settings=settings,
                scope=scope,
                readers=["grp:dev"],
            )

        items = dict(first=first, second=second, pr=pr, comments=comments, comment=comment)
        items.update(calls=calls, routes=routes)
        yield sync, items, views, settings, scope


def test_pr_and_published_comments(bitbucket):
    sync, items, *_ = bitbucket
    pr, row = [r for part in sync("content").documents for r in part["body"]["changes"]]
    assert [path for _, path in items["calls"]] == [
        f"{_PATH}?{_QUERY}",
        f"{_PATH}?{_QUERY}&page=2",
        f"{_PATH}/7/comments?pagelen=50",
    ]
    assert (
        pr["source_revision"] == "821a3baa2b25ce9ca79de708f66807b62642cf494c8ea32b87afa5f7089b9598"
    )
    assert (
        row["source_revision"] == "7ead5b235e89f6ef9c74fc972c915dffda6bb77478dc5f04b2d914cb53a84f19"
    )
    assert pr["root_id"] == "bitbucket:fyrr/docs:pr:7"
    assert pr["sections"][0]["text"] == "Čas\n\n修正"
    assert pr["metadata"]["status"] == "MERGED"
    assert row["root_id"] == pr["root_id"] + ":comment:1"
    assert (
        row["metadata"]["source_uri"]
        == "https://bitbucket.org/fyrr/docs/pull-requests/7/_/diff#comment-1"
    )
    assert row["sections"][0]["text"] == "Čas\n\nřešení"
    assert pr["readers"] == row["readers"] == ["grp:dev"]

    # Only the integer 0 skips the comments request; its answer here would add a document.
    for count, roots in ((0, 1), (3, 2), (None, 2), (False, 2), ("0", 2)):
        items["pr"]["comment_count"] = count
        assert len(sync("reconcile").documents[-1]["body"]["root_ids"]) == roots
    del items["pr"]["comment_count"]

    items["comment"]["deleted"] = True
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [pr["root_id"]]


@pytest.mark.parametrize(
    ("target", "update", "reason"),
    [
        ("first", {"next": None}, "pagination"),
        ("first", {"next": "https://example.org" + _PATH + "?" + _QUERY + "&page=2"}, "pagination"),
        ("second", {"size": 52}, "pagination"),
        ("second", {"error": {}}, "pagination"),
        ("pr", {"id": 10}, "pagination"),
        ("pr", {"destination": {"repository": {"full_name": "fyrr/other"}}}, "repository"),
        ("pr", {"draft": None}, "draft"),
        ("pr", {"state": "unknown"}, "pull_request"),
        ("pr", {"summary": {}}, "text"),
        ("comments", {"size": 4}, "pagination"),
        ("comment", {"updated_on": "2026-03-01"}, "timestamp"),
        ("comment", {"pending": None}, "visibility"),
        ("comment", {"pullrequest": {"id": 8}}, "parent"),
    ],
)
def test_incomplete_listing_fails(bitbucket, target, update, reason):
    sync, items, *_ = bitbucket
    items[target].update(update)
    with pytest.raises(ValueError, match=f"bitbucket_{reason}"):
        sync("reconcile")


def test_delegated_revisions(bitbucket, monkeypatch):
    _, items, views, settings, scope = bitbucket
    profiles = []
    for user in ("alice", "bob", "missing"):
        env = "FYRR_TEST_BITBUCKET_" + user.upper()
        if user == "missing":
            monkeypatch.delenv(env, raising=False)
        else:
            monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "access_token": {"env": env}})
    settings["profiles"] = profiles
    source = {
        "source_id": "docs",
        "provider": "bitbucket",
        "permissions": "sync",
        "settings": settings,
        "scope": scope,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    pr, comment = items["pr"], items["comment"]
    edited_pr = {**pr, "summary": {"raw": "new"}}
    edited_comment = {**comment, "content": {"raw": "new"}}
    # Each pair models the PR and comment editions independently. A failed
    # comment listing also invalidates the PR that the profile already read.
    states = {
        "original": (_page(pr), _page(comment), (0, 0)),
        "edited": (_page(edited_pr), _page(edited_comment), (1, 1)),
        "summary": (_page(edited_pr), _page(comment), (1, 0)),
        "retimed": (_page(pr), _page({**comment, "updated_on": "2026-03-02T00:00Z"}), (0, 2)),
        "pending": (_page(pr), _page({**comment, "pending": True}), (0, None)),
        "draft": (_page({**pr, "draft": True}), _page(), (None, None)),
        "absent": (_page(), _page(), (None, None)),
        "partial": (_page(pr), {**_page(comment), "size": 2}, (None, None)),
    }
    revisions = []
    for state in ("original", "edited"):
        views["Bearer test-token"] = states[state][:2]
        [batch] = runtime.open_connector(source).content(None)
        rows = batch.changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        revisions.append({r["root_id"]: r["source_revision"] for r in rows})
    roots = list(revisions[0])
    assert len(roots) == 2 and all(revisions[0][r] != revisions[1][r] for r in roots)

    def scan(published=(0, 0)):
        known = {root: revisions[i][root] for root, i in zip(roots, published, strict=True)}
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda ids: known, lambda: next(pages, []))
        )

    views["Bearer bob"] = states["original"][:2]
    for primary, alice, published in product(
        sorted(states.keys() - {"partial"}), states, product(range(2), repeat=2)
    ):
        views["Bearer test-token"] = states[primary][:2]
        views["Bearer alice"] = states[alice][:2]
        [permissions] = scan(published).permissions(None)
        for i, grant in enumerate(permissions.documents):
            expected = tuple(
                f"usr:profile:docs:{user}"
                for user, state in (("alice", alice), ("bob", "original"))
                if states[state][2][i] == states[primary][2][i] == published[i]
            )
            assert grant.root_id == roots[i] and grant.readers == expected
            revision = revisions[published[i]][grant.root_id]
            assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(
                expected
            )
        assert len(permissions.documents) == 2

    views["Bearer test-token"] = states["partial"][:2]
    with pytest.raises(ValueError, match="bitbucket_pagination_invalid"):
        next(scan().permissions(None))
    views["Bearer test-token"] = states["original"][:2]
    views["Bearer alice"] = states["partial"][:2]
    assert [user.id for user in next(scan().members(None)).users] == ["profile:docs:bob"]
    views["Bearer test-token"] = states["pending"][:2]
    [change] = next(scan().content(None)).changes.to_pylist()
    assert change["op"] == "delete" and change["root_id"] == roots[1]


def test_account_and_scope_validation(bitbucket, monkeypatch):
    _, _, _, settings, scope = bitbucket

    schema = Draft202012Validator(Scope.json_schema())
    for fields in (
        {"repository": "docs"},
        {"repository": ".github"},
        {"repositories": [".git*"], "exclude": [".github"]},
        {"repositories": ["*", "docs-?"], "exclude": ["secret-*"], "comments": True},
    ):
        data = {"workspace": "fyrr", **fields}
        schema.validate(data)
        testkit.check_config(testkit.check_provider("bitbucket"), settings, data)
        Scope.parse(data)
    for fields in (
        {},
        {"repositories": []},
        {"repository": "docs", "repositories": ["*"]},
        {"repository": "docs", "exclude": []},
        {"repository": "docs", "comments": False},
        {"repositories": ["*"], "comments": 1},
        {"repositories": ["*"], "exclude": ["../x"]},
        {"repository": "."},
        {"repository": ".."},
        {"repositories": ["*"], "exclude": [".."]},
        *({"repositories": [bad]} for bad in ("", "a/b", ".", "..", "a\n", "[a]", "A", "a" * 101)),
    ):
        data = {"workspace": "fyrr", **fields}
        assert not schema.is_valid(data)
        with pytest.raises(ConfigError):
            Scope.parse(data)
    for key in scope:
        for suffix in ("/other", "\n"):
            with pytest.raises(ConfigError, match=key):
                Scope.parse({**scope, key: scope[key] + suffix})
    with pytest.raises(ConfigError, match="api_endpoint"):
        Settings.parse({**settings, "api_endpoint": settings["api_endpoint"] + "\n"})
    alice = {"user_id": "alice", "access_token": {"env": "FYRR_TEST_BITBUCKET_ALICE"}}
    bob = {"user_id": "bob", "access_token": {"env": "FYRR_TEST_BITBUCKET_BOB"}}
    settings["profiles"] = [alice, bob]
    for update, reason in [
        ({"user_id": "bob"}, "duplicate user ID"),
        ({"user_id": "alice\n"}, "user_id"),
        ({"access_token": settings["access_token"]}, "dedicated token"),
        ({"access_token": bob["access_token"]}, "dedicated token"),
    ]:
        with monkeypatch.context() as patch:
            for key, value in update.items():
                patch.setitem(alice, key, value)
            with pytest.raises(ConfigError, match=reason):
                Settings.parse(settings)


_LIST = "/2.0/repositories/fyrr?pagelen=50"
_DOCS = f"{_PATH}?{_QUERY}"
_GUIDE = _DOCS.replace("/docs/", "/docs-guide/")
_COMMENTS = _PATH + "/7/comments?pagelen=50"


def _repo(n, slug):
    return {
        "uuid": f"{{00000000-0000-0000-0000-{n:012d}}}",
        "slug": slug,
        "full_name": "fyrr/" + slug,
        "is_private": True,
    }


def _page(*rows):
    return {"values": list(rows), "page": 1, "pagelen": 50, "size": len(rows)}


@pytest.fixture
def workspace(bitbucket, monkeypatch):
    _, items, _, settings, scope = bitbucket
    monkeypatch.setattr("fyrr_connectors._http.time.sleep", lambda _: None)
    del scope["repository"]
    scope["repositories"] = ["*"]
    docs, guide = _repo(1, "docs"), _repo(2, "docs-guide")
    main = {
        _LIST: _page(docs, guide),
        _DOCS: _page({**items["pr"], "destination": {"repository": docs}}),
        _GUIDE: _page({**items["pr"], "destination": {"repository": guide}}),
        _COMMENTS: items["comments"],
    }
    routes = items["routes"]
    routes["test-token"] = main
    for name in ("alice", "bob"):
        monkeypatch.setenv(name.upper(), name)
        routes[name] = main.copy()

    def scan(known=None, *, mode="sync", users=("alice", "bob")):
        settings["profiles"] = [
            {"user_id": name, "access_token": {"env": name.upper()}} for name in users
        ]
        source = dict(
            source_id="docs",
            provider="bitbucket",
            permissions=mode,
            scope=scope,
            settings=settings,
            limits=asdict(testkit.DEFAULT_LIMITS),
            readers=["grp:dev"] if mode == "fixed" else [],
        )
        pages = iter([list((known or {}).items())])
        view = (lambda ids: known, lambda: next(pages, [])) if known is not None else None
        return runtime.open_connector(source, revision_view=view)

    return scan, main, routes, scope, items["calls"], settings["api_endpoint"]


def _changes(source):
    return {
        r["root_id"]: r["source_revision"]
        for b in source.content(None)
        for r in b.changes.to_pylist()
    }


def _grants(source):
    return {g.root_id: g.readers for b in source.permissions(None) for g in b.documents}


@pytest.mark.parametrize(
    ("include", "exclude", "selected"),
    [
        (["*"], [], ["docs", ".github"]),
        ([".github"], [], [".github"]),
        (["*"], [".github"], ["docs"]),
        (["docs"], [], ["docs"]),
    ],
)
def test_dot_repository(workspace, include, exclude, selected):
    scan, main, routes, scope, _, _ = workspace
    docs, dot = main[_LIST]["values"]
    dot.update(slug=".github", full_name="fyrr/.github")
    for view in routes.values():
        view[_DOCS.replace("/docs/", "/.github/")] = view.pop(_GUIDE)
    scope.update(repositories=include, exclude=exclude)
    known = _changes(scan())
    assert list(known) == [
        f"bitbucket:{repo['uuid']}:pr:7" for repo in (docs, dot) if repo["slug"] in selected
    ]
    # The reader can list .github even when the main account only sees docs.
    if include == ["docs"]:
        main[_LIST] = _page(docs)
    assert _grants(scan(known, users=("alice",))) == dict.fromkeys(
        known, ("usr:profile:docs:alice",)
    )


def test_workspace_walks(workspace):
    scan, main, routes, scope, calls, endpoint = workspace
    docs, guide = main[_LIST]["values"]
    main[_LIST] = _page(docs)
    known = _changes(scan())
    [root] = known
    assert root == f"bitbucket:{docs['uuid']}:pr:7"
    assert [path for _, path in calls] == [_LIST, _DOCS]

    # Excluded entries fill page one. A new match on page two joins the next scan.
    scope.update(repositories=["docs", "docs-*"], exclude=["secret-*"])
    main[_LIST] = dict(
        _page(docs, *[_repo(i, f"secret-{i}") for i in range(3, 52)]),
        size=51,
        next=endpoint + _LIST + "&page=2",
    )
    main[_LIST + "&page=2"] = dict(_page(guide), page=2, size=51)
    [new] = _changes(scan(known))
    assert new == f"bitbucket:{guide['uuid']}:pr:7"
    known.update(_changes(scan()))
    routes["alice"][_LIST] = _page(guide)
    routes["bob"][_LIST] = _page()
    assert _grants(scan(known)) == {root: (), new: ("usr:profile:docs:alice",)}

    for link in (None, "https://example.org" + _LIST + "&page=2", endpoint + _LIST + "&page=1"):
        main[_LIST]["next"] = link
        with pytest.raises(ValueError, match="bitbucket_pagination_invalid"):
            next(scan(known).content(None))
    main[_LIST]["next"] = endpoint + _LIST + "&page=2"
    main[_LIST + "&page=2"] = 500
    with pytest.raises(ValueError, match="transient_failure"):
        next(scan(known).content(None))

    scope.update(repositories=["*"], exclude=[], comments=True)
    main[_LIST] = _page(docs)
    calls.clear()
    changes = _changes(scan(known))
    assert set(changes) == {root + ":comment:1", new}
    assert changes[new] is None
    assert [path for _, path in calls] == [_LIST, _DOCS, _COMMENTS] * 2
    docs.update(slug="renamed", full_name="fyrr/renamed")
    main[_DOCS.replace("/docs/", "/renamed/")] = main[_DOCS]
    scope["comments"] = False
    assert list(_changes(scan())) == [root]


@pytest.mark.parametrize(
    ("include", "exclude"),
    [
        (["*"], []),
        (["*", "absent"], []),
        (["docs", "missing-*"], []),
        (["*"], ["secret-*"]),
        (["docs"], ["docs"]),
    ],
)
def test_uncertain_workspace(workspace, include, exclude):
    scan, main, _, scope, calls, _ = workspace
    known = _changes(scan())
    if include == ["*"] and not exclude:
        main[_LIST] = _page()
    scope.update(repositories=include, exclude=exclude)
    calls.clear()
    for kind in ("content", "listing", "permissions", "members"):
        with pytest.raises(ValueError, match="bitbucket_selection_invalid"):
            next(getattr(scan(known, users=()), kind)(None))
    assert [path for _, path in calls] == [_LIST] * 4


def _two_pages(view, endpoint):
    [pr] = view[_DOCS]["values"]
    view[_DOCS] = dict(
        _page(pr, *[{**pr, "id": i, "draft": True} for i in range(10, 59)]),
        size=51,
        next=endpoint + _DOCS + "&page=2",
    )
    view[_DOCS + "&page=2"] = dict(_page({**pr, "id": 8}), size=51, page=2)


@pytest.mark.parametrize(
    ("status", "code"), [(403, "forbidden"), (404, "not_found"), (500, "transient_failure")]
)
@pytest.mark.parametrize("suffix", ["", "&page=2"])
def test_unread_repository(workspace, status, code, suffix):
    scan, main, routes, _, _, endpoint = workspace
    for view in routes.values():
        _two_pages(view, endpoint)
    [pr] = main[_GUIDE]["values"]
    main[_GUIDE] = _page(pr, {**pr, "id": 8})
    known = _changes(scan())
    fixed = _changes(scan(mode="fixed"))
    first, last, healthy, gone = known
    main[_GUIDE] = _page(pr)
    main[_DOCS + suffix] = status
    routes["alice"][_GUIDE] = _page()
    for mode, published in (("fixed", fixed), ("sync", known)):
        source = scan(published, mode=mode)
        assert _changes(source) == {gone: None}
        assert source._unread_counts() == {code: 1}
        [listing] = scan(published, mode=mode).listing(None)
        assert listing.complete and set(listing.root_ids) == set(known) - {gone}
    assert not next(scan().listing(None)).complete
    grants = {healthy: ("usr:profile:docs:bob",), gone: ()}
    if status != 500:
        grants.update({first: (), last: ()})
    assert _grants(scan(known)) == grants
    if status == 500:
        assert not list(scan(known).members(None))
    main[_DOCS] = _page(routes["alice"][_DOCS]["values"][0])
    assert _changes(scan(known)) == {last: None, gone: None}


_INVALID_ROWS = {
    "bitbucket_draft_invalid": (_DOCS, {"draft": None}),
    "bitbucket_pull_request_invalid": (_DOCS, {"title": ""}),
    "bitbucket_text_invalid": (_DOCS, {"summary": {}}),
    "bitbucket_timestamp_invalid": (_DOCS, {"updated_on": "invalid"}),
    "bitbucket_parent_mismatch": (_COMMENTS, {"pullrequest": {"id": 8}}),
    "bitbucket_visibility_invalid": (_COMMENTS, {"pending": None}),
}


@pytest.mark.parametrize(
    "status", [401, 403, 404, 500, 429, "request_limit", "document_limit", *_INVALID_ROWS]
)
def test_reader_failure(workspace, status, monkeypatch):
    scan, _, routes, scope, _, endpoint = workspace
    alice = routes["alice"]
    if status in _INVALID_ROWS:
        scope.update(repositories=["docs"], comments=True)
        path, change = _INVALID_ROWS[status]
        alice[path] = _page({**alice[path]["values"][0], **change})
    else:
        routes["bob"][_GUIDE] = _page()
        _two_pages(alice, endpoint)
    known = _changes(scan())
    if status == "request_limit":
        monkeypatch.setattr("fyrr_connectors._http.MAX_PAGES", 3)
    elif status == "document_limit":
        monkeypatch.setattr("fyrr_connectors._snapshot.MAX_ENTRIES", 2)
    elif isinstance(status, int):
        alice[_DOCS + "&page=2"] = status
    bob = ("usr:profile:docs:bob",)
    if status in (401, 403, 404):
        docs, guide = known
        assert _grants(scan(known)) == {
            docs: bob,
            guide: () if status == 401 else ("usr:profile:docs:alice",),
        }
        alice[_LIST] = status
        assert _grants(scan(known)) == {docs: bob, guide: ()}
    else:
        reason = {500: "transient_failure", 429: "rate_limited"}.get(status, status)
        for kind in ("permissions", "members"):
            with pytest.raises(ValueError, match=reason):
                next(getattr(scan(known), kind)(None))

    # Legacy delegated scans exclude a failed reader even for an outage.
    if isinstance(status, int):
        del scope["repositories"]
        scope["repository"] = "docs"
        assert _grants(scan(_changes(scan()))) == {
            "bitbucket:fyrr/docs:pr:7": bob,
            "bitbucket:fyrr/docs:pr:7:comment:1": bob,
        }
