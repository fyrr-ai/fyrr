"""MediaWiki reads over HTTP through the installed provider."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import jsonschema
import pytest
import requests
from fake_http import JsonHandler, Serving
from snapshot_cases import SMALL_GROUP, oversized

from fyrr_connectors import SDK_VERSION, ConfigError, runtime, testkit
from fyrr_connectors.mediawiki.config import BotSettings, Scope, Settings

MAIN = {"contentmodel": "wikitext", "content": "Čas [[東京]]"}
REVISION = {"timestamp": "2026-03-01T10:00:00Z", "slots": {"main": MAIN}}
PAGE = {"pageid": 1, "ns": 0, "title": "Úvod", "revisions": [REVISION]}

BOT = {"username": "Čtenář@fyrr", "password": {"env": "FYRR_MEDIAWIKI_PASSWORD"}}
PASSWORD = "secret-marker+&=?"
TOKEN = {"query": {"tokens": {"logintoken": "token+\\"}}}
SUCCESS = {"login": {"result": "Success"}}


def revised(**fields):
    return {**PAGE, "revisions": [{**REVISION, **fields}]}


def batch(*pages, **extra):
    return {"batchcomplete": True, "query": {"pages": pages}, **extra}


def allpages(*pages, token=None, **extra):
    rows = [{key: page[key] for key in ("pageid", "ns", "title")} for page in pages]
    if token is not None:
        extra["continue"] = {"continue": "-||", "apcontinue": token}
    return {"batchcomplete": True, "query": {"allpages": rows}, **extra}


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

        def run(kind, *responses, ids=(1,), namespaces=None, **settings):
            replies[:] = responses
            return testkit.run_sync(
                "mediawiki",
                kind,
                settings={
                    "api_endpoint": server.endpoint,
                    "contact_email": "ops@example.org",
                    **settings,
                },
                scope={"page_ids": list(ids)} if namespaces is None else {"namespaces": namespaces},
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

    calls.clear()
    second = {**PAGE, "pageid": 4, "title": "東京"}
    talk = {**PAGE, "pageid": 5, "ns": 1, "title": "Talk:Tokyo"}
    result = run(
        "content",
        allpages(PAGE, token="日本"),
        allpages(token="東京"),
        allpages(second),
        allpages(talk),
        batch(PAGE, second, talk),
        namespaces=[0, 1],
    )
    found, _, discussion = result.documents[0]["body"]["changes"]
    assert found == article
    assert discussion["root_id"] == "mediawiki:page:5"
    common = {key: params[key] for key in ("action", "assert", "maxlag", "format", "formatversion")}
    listing = {
        **common,
        "list": ["allpages"],
        "apfilterredir": ["nonredirects"],
        "aplimit": ["500"],
    }
    assert calls == [
        ("/w/api.php", query, agent, None, None)
        for query in (
            {**listing, "apnamespace": ["0"]},
            {**listing, "apnamespace": ["0"], "continue": ["-||"], "apcontinue": ["日本"]},
            {**listing, "apnamespace": ["0"], "continue": ["-||"], "apcontinue": ["東京"]},
            {**listing, "apnamespace": ["1"]},
            {**params, "pageids": ["1|4|5"]},
        )
    ]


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


@pytest.fixture
def private_wiki(monkeypatch):
    monkeypatch.setenv("FYRR_MEDIAWIKI_PASSWORD", PASSWORD)
    calls, replies = [], []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            cookie = self.headers.get("Cookie")
            calls.append((self.command, self.path, cookie))
            if url.path != "/w/api.php" or not replies:
                return self.send_json(400, {})
            if query == {
                "action": ["query"],
                "meta": ["tokens"],
                "type": ["login"],
                "format": ["json"],
            }:
                if cookie or self.command != "GET":
                    return self.send_json(400, {})
                session = "pending"
            elif query == {"action": ["login"], "format": ["json"]}:
                form = {
                    "lgname": [BOT["username"]],
                    "lgpassword": [PASSWORD],
                    "lgtoken": ["token+\\"],
                }
                if (
                    self.command != "POST"
                    or cookie != "session=pending"
                    or self.headers.get_content_type() != "application/x-www-form-urlencoded"
                    or parse_qs(self.read_body().decode()) != form
                ):
                    return self.send_json(400, {})
                session = "authenticated"
            elif cookie != "session=authenticated" or query.get("assert") != ["user"]:
                return self.send_json(200, {"error": {"code": "readapidenied"}})
            else:
                session = "authenticated"
            reply = replies.pop(0)
            if reply is None:
                # Drop the connection after receiving the login form.
                self.close_connection = True
                return
            if reply == 307:
                return self.send_json(
                    307, {}, {"Location": f"http://localhost:{self.server.server_port}/other"}
                )
            if reply == 500:
                return self.send_json(500, {"error": PASSWORD})
            self.send_json(200, reply, {"Set-Cookie": f"session={session}; Path=/"})

        do_POST = do_GET

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "contact_email": "ops@example.org"}
        yield settings, calls, replies


def test_private_pages(private_wiki):
    settings, calls, replies = private_wiki
    for scope in ({"page_ids": [1]}, {"namespaces": [0]}):
        replies[:] = [TOKEN, SUCCESS]
        if "namespaces" in scope:
            replies.append(allpages(PAGE))
        replies.append(batch(PAGE))
        result = testkit.run_sync(
            "mediawiki-bot",
            "content",
            settings={**settings, **BOT},
            scope=scope,
            permissions="fixed",
            readers=["grp:research"],
        )
        [article] = result.documents[0]["body"]["changes"]
        assert article["root_id"] == "mediawiki:page:1"
        assert article["readers"] == ["grp:research"]
        assert article["sections"][0]["text"] == "Úvod\n\nČas [[東京]]"
        assert not replies
        replies.append(batch(PAGE))
        with pytest.raises(ValueError, match="mediawiki_batch_invalid"):
            testkit.run_sync("mediawiki", "content", settings=settings, scope=scope)
        assert calls[-1][0] == "GET" and calls[-1][2] is None
        assert parse_qs(urlsplit(calls[-1][1]).query)["assert"] == ["anon"]


@pytest.mark.parametrize(
    "failure",
    [
        [{}],
        [TOKEN, None],
        [TOKEN, 500],
        [TOKEN, 307],
        [TOKEN, {"login": {}}],
        *(
            [TOKEN, {"login": {"result": result, "reason": PASSWORD}}]
            for result in ("Failed", "WrongToken", "Aborted", "Throttled")
        ),
    ],
)
def test_failed_login_never_confirms_deletes(private_wiki, failure, caplog):
    settings, calls, replies = private_wiki
    # The first walk missed an indexed page. Confirmation needs its own login.
    replies[:] = [TOKEN, SUCCESS, allpages(), *failure]
    known = {"mediawiki:page:1": "published"}
    chunks = iter([list(known.items())])
    source = runtime.open_connector(
        {
            "source_id": "wiki",
            "provider": "mediawiki-bot",
            "permissions": "fixed",
            "settings": {**settings, **BOT},
            "readers": ["grp:research"],
            "scope": {"namespaces": [0]},
            "limits": asdict(testkit.DEFAULT_LIMITS),
        },
        revision_view=(lambda roots: known, lambda: next(chunks, [])),
    )
    emitted = []
    with pytest.raises(ValueError, match=r"^mediawiki_login_failed$") as caught:
        emitted.extend(source.content(None))
    if failure[-1] is None:
        assert isinstance(caught.value.__context__, requests.RequestException)
        assert caught.value.__suppress_context__
    assert not emitted and not replies
    assert len(calls) == 3 + len(failure)
    assert "secret-marker" not in repr(calls) + caplog.text


def test_scope_and_contact():
    settings = {"api_endpoint": "https://wiki.example.org", "contact_email": "ops@example.org"}
    login = {**settings, **BOT}
    assert not jsonschema.Draft202012Validator(Settings.json_schema()).is_valid(login)
    bot = testkit.check_provider("mediawiki-bot")
    assert bot["connection_types"] == ["fixed"]
    schema = jsonschema.Draft202012Validator(bot["config_schema"]["settings"])
    assert schema.is_valid(login)
    for invalid in (
        {**settings, "username": BOT["username"]},
        {**settings, "password": BOT["password"]},
        {**login, "password": PASSWORD},
        {**login, "username": "Reader"},
    ):
        assert not schema.is_valid(invalid)
        with pytest.raises(ConfigError):
            BotSettings.parse(invalid)
    with pytest.raises(ConfigError, match="permissions"):
        runtime.open_connector(
            {
                "source_id": "wiki",
                "provider": "mediawiki-bot",
                "permissions": "sync",
                "settings": login,
                "scope": {"page_ids": [1]},
                "limits": asdict(testkit.DEFAULT_LIMITS),
            }
        )

    with pytest.raises(ConfigError, match="api_endpoint"):
        Settings.parse(
            {"api_endpoint": "https://user:pass@example.org", "contact_email": "a@example.org"}
        )
    for ids in ([], [1, 1], [0], [True], [2**63], list(range(1, 258))):
        with pytest.raises(ConfigError, match="page_ids"):
            Scope.parse({"page_ids": ids})
    schema = jsonschema.Draft202012Validator(Scope.json_schema())
    assert "default" not in schema.schema["properties"]["namespaces"]
    assert schema.is_valid({"namespaces": [0, 1]}) and schema.is_valid({"page_ids": [1]})
    for scope in (
        {},
        {"page_ids": [1], "namespaces": [0]},
        *({"namespaces": ids} for ids in ([], [0, 0], [-1], [False], ["0"])),
    ):
        assert not schema.is_valid(scope)
        with pytest.raises(ConfigError, match="namespaces"):
            Scope.parse(scope)
    for contact in ("", "bot", "ops@example.org\r\nX-Foo: bar"):
        with pytest.raises(ConfigError, match="contact_email"):
            Settings.parse({"api_endpoint": "https://en.wikipedia.org", "contact_email": contact})


@pytest.fixture
def source(wiki):
    _, _, origin, replies = wiki

    def open_source(pages, known, namespaces=None):
        replies[:] = pages
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            {
                "source_id": "wiki",
                "provider": "mediawiki",
                "permissions": "sync",
                "settings": {"api_endpoint": origin, "contact_email": "ops@example.org"},
                "scope": {"page_ids": [1, 2, 3, 4]}
                if namespaces is None
                else {"namespaces": namespaces},
                "limits": asdict(testkit.DEFAULT_LIMITS),
            },
            revision_view=(
                lambda roots: {key: known[key] for key in roots},
                lambda: next(chunks, []),
            ),
        )

    return open_source


def test_namespace_lifecycle(source, wiki):
    _, _, _, replies = wiki
    first = [allpages(PAGE), batch(PAGE)]
    [original] = next(source(first, {}, [0]).content(None)).changes.to_pylist()
    known = {original["root_id"]: original["source_revision"]}
    renamed = {**PAGE, "title": "Přejmenováno"}
    new = {**PAGE, "pageid": 2, "title": "東京"}
    both = [allpages(renamed, token="東京"), allpages(new), batch(renamed, new)]
    rows = next(source(both, known, [0]).content(None)).changes.to_pylist()
    changed, added = rows
    assert changed["root_id"] == original["root_id"]
    assert changed["title"] == renamed["title"]
    assert changed["source_revision"] != original["source_revision"]
    assert added["root_id"] == "mediawiki:page:2"

    known = {row["root_id"]: row["source_revision"] for row in rows}
    moved = batch({**new, "ns": 1})
    with pytest.raises(ValueError, match="mediawiki_batch_invalid"):
        next(source([allpages(new), moved], known, [0]).content(None))
    left = [allpages(new), batch(new)]
    assert not list(source(left + both, known, [0]).content(None))
    assert not replies
    [deleted] = next(source(left * 2, known, [0]).content(None)).changes.to_pylist()
    assert (deleted["op"], deleted["root_id"]) == ("delete", original["root_id"])
    assert not replies


@pytest.mark.parametrize(
    "last, code",
    [
        (400, "http_failure"),
        (allpages(batchcomplete=False), "invalid_page"),
        (allpages(warnings={"query": "truncated"}), "invalid_page"),
        ({"batchcomplete": True, "query": {"allpages": [], "partial": True}}, "invalid_page"),
        (allpages(**{"continue": {"apcontinue": "B"}}), "invalid_page"),
        (
            allpages(**{"continue": {"continue": "-||", "apcontinue": "B", "assert": "user"}}),
            "invalid_page",
        ),
        (allpages(token=""), "invalid_page"),
        (allpages(token="A"), "invalid_page"),
        (allpages({**PAGE, "ns": False}), "invalid_page"),
        (allpages({**PAGE, "ns": 1}), "invalid_page"),
        (allpages({**PAGE, "pageid": True}), "invalid_page"),
        (allpages({**PAGE, "title": ""}), "invalid_page"),
        (allpages(PAGE), "invalid_snapshot"),
    ],
)
def test_incomplete_namespace_never_confirms_deletes(source, last, code):
    known = {"mediawiki:page:2": "published"}
    # A complete first walk missed the old page. Its confirmation must finish too.
    replies = [allpages(), allpages(PAGE, token="A"), allpages(token="B"), last]
    emitted = []
    for kind in ("content", "listing", "permissions"):
        scan = source(replies, known, [0])
        with pytest.raises(ValueError, match=rf"^{code}$"):
            emitted.extend(getattr(scan, kind)(None))
        assert not emitted


def test_namespace_limit_before_content(wiki, source):
    _, calls, _, _ = wiki
    replies = [
        allpages(
            *({"pageid": i, "ns": 0, "title": str(i)} for i in range(start, start + 500)),
            token=str(start + 500) if start < 99_501 else None,
        )
        for start in range(1, 100_001, 500)
    ]
    replies.append(allpages({"pageid": 100_001, "ns": 1, "title": "Talk:A"}))
    scan = source(replies, {"mediawiki:page:200000": "published"}, [0, 1])
    emitted = []
    with pytest.raises(ValueError, match=r"^document_limit$"):
        emitted.extend(scan.content(None))
    assert emitted == []
    assert len(calls) == 201 and calls[-1][1]["apnamespace"] == ["1"]
    assert all(query.get("list") == ["allpages"] for _, query, *_ in calls)


def test_namespace_request_limit_preserves_access(source, monkeypatch):
    # One listing and nine revision requests fit. Page 28 needs one more request.
    monkeypatch.setattr("fyrr_connectors._http.MAX_PAGES", 10)
    pages = [{**PAGE, "pageid": i, "title": str(i)} for i in range(1, 29)]
    revisions = [batch(*pages[i : i + 3]) for i in range(0, 27, 3)]
    walk = [allpages(*pages[:27]), *revisions]
    rows = next(source(walk, {}, [0]).content(None)).changes.to_pylist()
    known = {row["root_id"]: row["source_revision"] for row in rows}
    grants = next(source(walk * 2, known, [0]).permissions(None)).documents
    assert len(grants) == 27 and all(grant.readers for grant in grants)

    over = [allpages(*pages), *revisions]
    for kind in ("permissions", "members"):
        scan = source(over * 2, known, [0])
        emitted = []
        with pytest.raises(ValueError, match=r"^request_limit$"):
            emitted.extend(getattr(scan, kind)(None))
        assert not emitted


def test_public_revisions(wiki, source):
    _, calls, _, replies = wiki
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
    for refused in (
        [401],
        [403],
        [404],
        [{"error": {"code": "readapidenied"}}],
        [allpages(PAGE, page), 302],
    ):
        grants = next(source(refused * 2, known, [0]).permissions(None)).documents
        assert [(grant.root_id, grant.readers) for grant in grants] == [(one, ()), (four, ())]
        assert not replies
    for state, users in (("original", ["public:wiki"]), ("partial", [])):
        members = next(source([first, views[state]] * 2, known).members(None))
        assert [user.id for user in members.users] == users
    assert all(auth is None and cookie is None for _, _, _, auth, cookie in calls)

    missing = [first, views["missing"]] * 2
    [change] = next(source(missing, known).content(None)).changes.to_pylist()
    assert (change["op"], change["root_id"]) == ("delete", four)
