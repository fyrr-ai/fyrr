"""Confluence Data Center through the installed entry point and loopback REST API."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.confluence_dc.config import Scope

PATH = "/rest/api/space/DOCS/content/page"
SCOPE = {"space_key": "DOCS"}
PAGE = {
    "id": "7",
    "type": "page",
    "status": "current",
    "space": {"key": "DOCS"},
    "title": "Čas",
    "version": {"when": "2026-03-01T10:00:00.000+0100"},
    "body": {
        # Confluence 9.2.31 labels the rendered view "storage".
        "view": {
            "representation": "storage",
            "value": "<p>緑 &amp; 🦊</p><script>hidden</script><style>x</style>"
            "<script/>not visible</script><iframe>fallback</iframe><noscript>alt</noscript>"
            "<template><p>secret</p></template><p>Část <b>II</b></p>",
        }
    },
}
OTHER = {**PAGE, "id": "8"}
BROKEN = {**PAGE, "body": {"view": {"representation": "storage", "value": "<template>hidden"}}}


@pytest.fixture
def wiki(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_WIKI_TOKEN", "primary")
    calls = []
    headers = {}

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers.get("Authorization")
            calls.append(auth)
            url = urlsplit(self.path)
            params = parse_qs(url.query)
            start = params.pop("start", [])
            expected = {"limit": ["25"], "depth": ["all"], "expand": ["space,version,body.view"]}
            results = views.get(auth, [])
            if (
                url.path != settings.get("context_path", "") + PATH
                or params != expected
                or len(start) != 1
                or not start[0].isdigit()
                or int(start[0]) >= len(results)
            ):
                return self.send_json(400, {})
            self.send_json(200, results[int(start[0])], headers)

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "context_path": "/wiki",
            "api_token": {"env": "FYRR_TEST_WIKI_TOKEN"},
        }

        def pages(*items):
            site = server.endpoint + settings.get("context_path", "")
            links = {"self": site + PATH, "base": site, "context": settings.get("context_path", "")}
            first = {"start": 0, "limit": 25, "size": 0, "results": [], "_links": links}
            if not items:
                return [first]
            listing = f"{PATH}?expand=space%2Cversion%2Cbody.view&depth=all&limit=25&start="
            results = []
            for i, item in enumerate(items):
                near = dict(links)
                if i:
                    near["prev"] = f"{listing}{i - 1}"
                if i + 1 < len(items):
                    near["next"] = f"{listing}{i + 1}"
                results.append({**first, "start": i, "size": 1, "results": [item], "_links": near})
            return results

        views = {"Bearer primary": pages(PAGE, OTHER)}
        yield settings, views, pages, calls, headers


def fixed(settings, kind):
    return testkit.run_sync(
        "confluence-dc", kind, settings=settings, scope=SCOPE, readers=["grp:team"]
    ).documents[0]["body"]


def test_rendered_pages(wiki):
    settings, views, pages, *_ = wiki
    for part in views["Bearer primary"]:
        part["totalCount"] = 2
    one, two = fixed(settings, "content")["changes"]
    assert one["root_id"] == "confluence-dc:page:7"
    assert two["root_id"] == "confluence-dc:page:8"
    assert one["metadata"] == {
        "source_uri": settings["api_endpoint"] + "/wiki/pages/viewpage.action?pageId=7",
        "source_type": "confluence-dc-page",
        "project": "DOCS",
        "title": "Čas",
        "status": "current",
        "updated_at": "2026-03-01T09:00:00Z",
        "labels": [],
    }
    assert one["sections"][0]["text"] == "Čas\n\n緑 & 🦊\nČást II"
    assert two["readers"] == ["grp:team"]
    views["Bearer primary"] = pages(BROKEN, OTHER)
    broken, intact = fixed(settings, "content")["changes"]
    assert broken["sections"][0]["text"] == "\0" and intact == two
    del settings["context_path"]
    views["Bearer primary"] = pages()
    views["Bearer primary"][0]["totalCount"] = 0
    listing = fixed(settings, "reconcile")
    assert listing["complete"] and listing["root_ids"] == []


@pytest.mark.parametrize(
    "change",
    [
        {"space": {"key": "SECRET"}},
        {"status": "draft"},
        {"type": "blogpost"},
        {"id": "07"},
        {"id": str(2**63)},
        {"title": " "},
        {"version": {"when": "2026-03-01"}},
        {"version": {"when": "0001-01-01T00:00:00+0100"}},
        {"body": {"view": {"representation": "storage", "value": None}}},
    ],
)
def test_bad_page(wiki, change):
    settings, views, *_ = wiki
    views["Bearer primary"][1]["results"] = [{**OTHER, **change}]
    with pytest.raises(ValueError, match=r"^confluence_dc_page_invalid$"):
        fixed(settings, "reconcile")


def test_bad_space_listing(wiki):
    settings, views, pages, _, headers = wiki
    for change in (
        {"start": False},
        {"start": 1},
        {"size": True},
        {"size": 2},
        {"limit": 50},
        {"errors": ["partial"]},
        {"next": "?start=2"},
        {"results": [], "size": 0},
    ):
        views["Bearer primary"] = pages(PAGE, OTHER)
        views["Bearer primary"][0].update(change)
        with pytest.raises(ValueError, match=r"^confluence_dc_pagination_invalid$"):
            fixed(settings, "reconcile")
    for count in (None, True, -1, 0, 2):
        views["Bearer primary"] = pages(PAGE)
        views["Bearer primary"][0]["totalCount"] = count
        with pytest.raises(ValueError, match=r"^confluence_dc_pagination_invalid$"):
            fixed(settings, "reconcile")
    for first, last in ((3, 2), (1, 2), (2, None), (None, 2), (2, 2.0)):
        views["Bearer primary"] = pages(PAGE, OTHER)
        for part, count in zip(views["Bearer primary"], (first, last), strict=True):
            if count is not None:
                part["totalCount"] = count
        with pytest.raises(ValueError, match=r"^confluence_dc_pagination_invalid$"):
            fixed(settings, "reconcile")
    for link in (
        {"base": "https://example.org/wiki"},
        {"next": "https://example.org" + PATH + "?start=1"},
        {"next": PATH + "?start=2"},
        {"next": PATH + "?start=1&start=1"},
        {"next": PATH + "?start=1&depth=root"},
        {"next": PATH + "?start=1&bad"},
        {"next": None},
    ):
        views["Bearer primary"] = pages(PAGE, OTHER)
        views["Bearer primary"][0]["_links"].update(link)
        with pytest.raises(ValueError, match=r"^confluence_dc_pagination_invalid$"):
            fixed(settings, "reconcile")
    views["Bearer primary"] = pages(PAGE, PAGE)
    with pytest.raises(ValueError, match=r"^invalid_snapshot$"):
        fixed(settings, "reconcile")
    views["Bearer primary"] = pages(PAGE)
    headers["Link"] = '<?start=1>; rel="next"'
    with pytest.raises(ValueError, match=r"^confluence_dc_pagination_invalid$"):
        fixed(settings, "reconcile")


def test_delegated_pages(wiki, monkeypatch):
    settings, views, pages, calls, _ = wiki
    profiles = []
    for user in ("alice", "bob", "missing"):
        env = "FYRR_TEST_WIKI_" + user.upper()
        if user == "missing":
            monkeypatch.delenv(env, raising=False)
        else:
            monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "api_token": {"env": env}})
    settings["profiles"] = profiles
    source = {
        "source_id": "docs",
        "provider": "confluence-dc",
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

    redacted = {"view": {"representation": "storage", "value": "<p>Restricted</p>"}}
    states = {
        "full": pages(PAGE),
        "offset": pages({**PAGE, "version": {"when": "2026-03-01T03:30:00-0530"}}),
        "retimed": pages({**PAGE, "version": {"when": "2026-03-01T09:00:00.001Z"}}),
        "redacted": pages({**PAGE, "body": redacted}),
        "absent": pages(),
        "broken": pages(BROKEN),
        "partial": pages(PAGE, OTHER),
    }
    states["partial"][1]["results"] = []
    root = "confluence-dc:page:7"
    revisions = {}
    for state in ("full", "redacted"):
        views["Bearer primary"] = states[state]
        [content] = runtime.open_connector(source).content(None)
        [row] = content.changes.to_pylist()
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        revisions[state] = row["source_revision"]
    assert revisions["full"] != revisions["redacted"]
    assert calls == ["Bearer primary"] * 2

    # Intersect published, primary and personal views. A partial read proves nothing.
    published = (*revisions.values(), "stale")
    revisions["offset"] = revisions["full"]
    views["Bearer bob"] = states["full"]
    for primary, alice, revision in product(sorted(states.keys() - {"partial"}), states, published):
        calls.clear()
        views["Bearer primary"] = states[primary]
        views["Bearer alice"] = states[alice]
        [grant] = next(scan({root: revision}).permissions(None)).documents
        expected = tuple(
            f"usr:profile:docs:{user}"
            for user, state in (("alice", alice), ("bob", "full"))
            if revisions.get(state) == revision == revisions.get(primary)
        )
        assert grant.root_id == root and grant.readers == expected
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == bool(expected)
        assert (
            calls
            == (["Bearer primary"] + ["Bearer alice"] * len(states[alice]) + ["Bearer bob"]) * 2
        )

    known = {root: revisions["full"]}
    views["Bearer primary"] = states["offset"]
    assert not list(scan(known).content(None))
    views["Bearer primary"] = states["partial"]
    with pytest.raises(ValueError, match="confluence_dc_pagination_invalid"):
        next(scan(known).permissions(None))
    views["Bearer primary"] = states["full"]
    views["Bearer alice"] = states["partial"]
    assert [user.id for user in next(scan(known).members(None)).users] == ["profile:docs:bob"]
    views["Bearer primary"] = states["absent"]
    [change] = next(scan(known).content(None)).changes.to_pylist()
    assert change["root_id"] == root and change["op"] == "delete"

    # A complete read of a subset grants that subset, even across a page boundary.
    views["Bearer primary"] = pages(PAGE, OTHER)
    views["Bearer alice"] = pages(OTHER)
    [content] = runtime.open_connector(source).content(None)
    both = {row["root_id"]: row["source_revision"] for row in content.changes.to_pylist()}
    grants = next(scan(both).permissions(None)).documents
    assert {g.root_id: g.readers for g in grants} == {
        root: ("usr:profile:docs:bob",),
        "confluence-dc:page:8": ("usr:profile:docs:alice",),
    }

    views["Bearer primary"] = pages(BROKEN, OTHER)
    grants = next(scan(both).permissions(None)).documents
    assert {g.root_id: g.readers for g in grants} == {
        root: (),
        "confluence-dc:page:8": ("usr:profile:docs:alice",),
    }

    calls.clear()
    monkeypatch.setenv("FYRR_TEST_WIKI_ALICE", "primary ")
    with pytest.raises(ConfigError, match="dedicated token"):
        next(scan(known).permissions(None))
    profiles[0]["api_token"] = settings["api_token"]
    with pytest.raises(ConfigError, match="dedicated token"):
        scan(known)
    del profiles[0]["api_token"]
    with pytest.raises(ConfigError, match="api_token"):
        scan(known)
    assert not calls


def test_large_response_retries_the_same_offset(wiki, monkeypatch):
    settings, views, pages, *_ = wiki
    monkeypatch.setattr(_http, "MAX_RESPONSE", 2048)
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            params = parse_qs(urlsplit(self.path).query)
            start, limit = int(params["start"][0]), int(params["limit"][0])
            calls.append((start, limit))
            if start == 1 and limit > 12:
                return self.send_json(200, "x" * 2048)
            part = views["Bearer primary"][start]
            self.send_json(200, {**part, "limit": limit})

    with Serving(Handler) as server:
        settings["api_endpoint"] = server.endpoint
        views["Bearer primary"] = pages(PAGE, OTHER)
        for part in views["Bearer primary"]:
            part["_links"]["base"] = server.endpoint + "/wiki"
        changes = fixed(settings, "content")["changes"]
        assert [c["root_id"] for c in changes] == ["confluence-dc:page:7", "confluence-dc:page:8"]
        assert calls == [(0, 25), (1, 25), (1, 12)]
        calls.clear()
        monkeypatch.setattr(_http, "MAX_RESPONSE", 1)
        with pytest.raises(ValueError, match="response_limit"):
            fixed(settings, "reconcile")
        assert calls == [(0, size) for size in (25, 12, 6, 3, 1)]


def test_space_key():
    for value in ("~user", "", "../DOCS", "DOCS?x", "DOCS\n", "a" * 256):
        with pytest.raises(ConfigError, match="space_key"):
            Scope.parse({"space_key": value})
