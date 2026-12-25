"""Public MediaWiki reads over HTTP through the installed provider."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from snapshot_cases import SMALL_GROUP, oversized

from fyrr_connectors import SDK_VERSION, ConfigError, runtime, testkit
from fyrr_connectors.mediawiki.config import Scope, Settings

MAIN = {"contentmodel": "wikitext", "content": "Čas [[東京]]"}
REVISION = {"timestamp": "2026-03-01T10:00:00Z", "slots": {"main": MAIN}}
PAGE = {"pageid": 1, "ns": 0, "title": "Úvod", "revisions": [REVISION]}


def revised(**fields):
    return {**PAGE, "revisions": [{**REVISION, **fields}]}


def batch(*pages, **extra):
    return {"batchcomplete": True, "query": {"pages": pages}, **extra}


@pytest.fixture
def wiki():
    calls = []
    replies: list[dict] = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            calls.append(
                (
                    url.path,
                    parse_qs(url.query),
                    self.headers.get("User-Agent"),
                    self.headers.get("Authorization"),
                    self.headers.get("Cookie"),
                )
            )
            if replies:
                reply = replies.pop(0)
                if isinstance(reply, int):
                    return self.send_json(reply, {})
                self.send_json(200, reply, {"Set-Cookie": "session=test; Path=/"})
            else:
                self.send_json(400, {})

    with Serving(Handler) as server:

        def run(kind, *responses, ids=(1,), **settings):
            replies[:] = responses
            return testkit.run_sync(
                "mediawiki",
                kind,
                settings={
                    "api_endpoint": server.endpoint,
                    "contact_email": "ops@example.org",
                    **settings,
                },
                scope={"page_ids": list(ids)},
                limits=SMALL_GROUP,
                readers=["grp:research"],
            )

        yield run, calls, server.endpoint, replies


def test_selected_pages(wiki, monkeypatch):
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda url: ("user", "password"))
    run, calls, origin, _ = wiki
    ids = (1, 2, 3, 4)
    first = batch({"pageid": 3, "missing": True}, PAGE, {"pageid": 2, "missing": True})
    last = batch({**PAGE, "pageid": 4, "title": "Japonsko"})
    result = run("content", first, last, ids=ids)
    article, other = result.documents[0]["body"]["changes"]
    assert article["root_id"] == "mediawiki:page:1"
    assert article["readers"] == ["grp:research"]
    assert article["sections"][0]["text"] == "Úvod\n\nČas [[東京]]"
    assert article["metadata"] == {
        "source_uri": origin + "/w/index.php?curid=1",
        "source_type": "mediawiki-page",
        "title": "Úvod",
        "updated_at": REVISION["timestamp"],
        "labels": [],
    }
    assert other["root_id"] == "mediawiki:page:4"
    params = {
        "action": ["query"],
        "assert": ["anon"],
        "maxlag": ["5"],
        "format": ["json"],
        "formatversion": ["2"],
        "prop": ["revisions"],
        "rvprop": ["timestamp|contentmodel|content"],
        "rvslots": ["main"],
    }
    agent = f"FyrrBot/{SDK_VERSION} (ops@example.org)"
    assert calls == [
        ("/w/api.php", {**params, "pageids": [pages]}, agent, None, None)
        for pages in ("1|2|3", "4")
    ]

    renamed = batch({**PAGE, "title": "Přejmenováno"})
    listing = run("reconcile", renamed, renamed, script_path="").documents[-1]["body"]
    assert calls[-1][0] == "/api.php"
    assert listing["complete"] and listing["root_ids"] == [article["root_id"]]


@pytest.mark.parametrize(
    "reply",
    [
        batch(),
        batch(PAGE, PAGE),
        batch({**PAGE, "pageid": 2}),
        batch({**PAGE, "pageid": True}),
        batch({**PAGE, "missing": True}),
        batch(PAGE, batchcomplete=False),
        batch(PAGE, error={"code": "maxlag"}),
        batch(PAGE, warnings={"query": "truncated"}),
        batch(PAGE, **{"continue": {"rvcontinue": "1|2", "continue": "||"}}),
        {"batchcomplete": True, "query": {"pages": [PAGE], "truncated": True}},
        batch({**PAGE, "partial": True}),
        batch({**PAGE, "revisions": [REVISION, REVISION]}),
        batch(revised(texthidden=True)),
        batch(revised(suppressed=True)),
        batch(revised(slots={"main": {**MAIN, "suppressed": True}})),
        batch(revised(slots={"main": {**MAIN, "texthidden": True}})),
        batch(revised(slots={"main": {**MAIN, "contentmodel": "json"}})),
        batch(revised(slots={"main": {**MAIN, "truncated": True}})),
        batch(revised(slots={})),
        batch(revised(timestamp="2026-03-01")),
    ],
)
def test_incomplete_listing_fails(wiki, reply):
    run, _, _, _ = wiki
    with pytest.raises(ValueError, match=r"^mediawiki_(batch|revision)_invalid$"):
        run("reconcile", reply, reply)


def test_unreadable_page(wiki):
    run, _, _, _ = wiki
    ids = (1, 2, 3, 4)
    first = batch(PAGE, {**revised(suppressed=True), "pageid": 2}, {**PAGE, "pageid": 3})
    for status in (401, 403, 429):
        with pytest.raises(ValueError, match=r"^(http_failure|rate_header_invalid)$"):
            run("content", status, ids=ids)
    rows = run("content", first, 404, ids=ids).documents[0]["body"]["changes"]
    assert [r["sections"][0]["text"] == "\0" for r in rows] == [False, True, False, True]
    listing = run("reconcile", first, 404, first, 404, ids=ids).documents[0]["body"]
    assert listing["root_ids"] == [r["root_id"] for r in rows]
    with pytest.raises(ValueError, match=r"^mediawiki_revision_invalid$"):
        run("content", batch(revised(suppressed=True)))


@oversized
def test_all_quarantined(wiki, body):
    run, _, _, _ = wiki
    pages = batch({**PAGE, "title": body}, {**revised(suppressed=True), "pageid": 2})
    with pytest.raises(ValueError, match="mediawiki_revision_invalid"):
        run("reconcile", pages, pages, ids=(1, 2))


def test_scope_and_contact():
    with pytest.raises(ConfigError, match="api_endpoint"):
        Settings.parse(
            {"api_endpoint": "https://user:pass@example.org", "contact_email": "a@example.org"}
        )
    for ids in ([], [1, 1], [0], [True], [2**63], list(range(1, 258))):
        with pytest.raises(ConfigError, match="page_ids"):
            Scope.parse({"page_ids": ids})
    for contact in ("", "bot", "ops@example.org\r\nX-Foo: bar"):
        with pytest.raises(ConfigError, match="contact_email"):
            Settings.parse({"api_endpoint": "https://en.wikipedia.org", "contact_email": contact})


def test_public_revisions(wiki):
    _, calls, origin, replies = wiki

    def source(pages, known):
        replies[:] = pages
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            {
                "source_id": "wiki",
                "provider": "mediawiki",
                "permissions": "sync",
                "settings": {"api_endpoint": origin, "contact_email": "ops@example.org"},
                "scope": {"page_ids": [1, 2, 3, 4]},
                "limits": asdict(testkit.DEFAULT_LIMITS),
            },
            revision_view=(
                lambda roots: {key: known[key] for key in roots},
                lambda: next(chunks, []),
            ),
        )

    first = batch(PAGE, {"pageid": 2, "missing": True}, {"pageid": 3, "missing": True})
    page = {**PAGE, "pageid": 4}
    views = {
        "original": batch(page),
        "edited": batch({**revised(slots={"main": {**MAIN, "content": "Edited"}}), "pageid": 4}),
        "missing": batch({"pageid": 4, "missing": True}),
        "suppressed": batch({**revised(suppressed=True), "pageid": 4}),
        "partial": batch(),
    }
    one, four = "mediawiki:page:1", "mediawiki:page:4"
    indexed = {}
    for state in ("original", "edited"):
        rows = next(source([first, views[state]], {}).content(None)).changes.to_pylist()
        assert all(
            not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            for row in rows
        )
        indexed[state] = {row["root_id"]: row["source_revision"] for row in rows}

    def visible(view, published):
        if view == "partial":
            return set()
        return {one, four} if view == published else {one}

    for published, left, right in product(indexed, views, views):
        known = indexed[published]
        scan = source([first, views[left], first, views[right]], known)
        shown = visible(left, published), visible(right, published)
        # The visitor may have one document less, but not lose all of them in one pass.
        if any(shown) != all(shown):
            with pytest.raises(ValueError, match="unstable_permissions"):
                next(scan.permissions(None))
        else:
            grants = next(scan.permissions(None)).documents
            assert [grant.root_id for grant in grants] == [one, four]
            for grant in grants:
                allowed = grant.root_id in shown[0] & shown[1]
                assert grant.readers == (("usr:public:wiki",) if allowed else ())
                proof = f"fyrr:proof:v1:{known[grant.root_id]}:"
                assert grant.permission_revision.startswith(proof) == allowed
        assert not replies

    known = indexed["original"]
    for state, users in (("original", ["public:wiki"]), ("partial", [])):
        members = next(source([first, views[state]] * 2, known).members(None))
        assert [user.id for user in members.users] == users
    assert all(auth is None and cookie is None for _, _, _, auth, cookie in calls)

    missing = [first, views["missing"]] * 2
    [change] = next(source(missing, known).content(None)).changes.to_pylist()
    assert (change["op"], change["root_id"]) == ("delete", four)
