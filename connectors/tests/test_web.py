"""Anonymous page snapshots through the installed Web provider."""

import gzip
import socket
import time
from dataclasses import asdict
from itertools import permutations, product
from urllib.parse import quote

import pytest
import requests
import urllib3
from fake_http import Answer, JsonHandler, Serving, json_response

from fyrr_connectors import SDK_VERSION, ConfigError, runtime, testkit
from fyrr_connectors.web.config import Scope, Settings


def _serve(replies, calls):
    class Handler(JsonHandler):
        def do_GET(self):
            auth = ("Authorization", "Proxy-Authorization", "Cookie")
            calls.append(
                (self.path, self.headers["User-Agent"], any(h in self.headers for h in auth))
            )
            reply = replies.get(self.path, (404, b"", {}))
            if callable(reply):
                reply = reply(self.headers)
            status, body, headers = reply.pop(0) if isinstance(reply, list) else reply
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            for key, value in headers.items():
                self.send_header(key, value)
            self.end_headers()
            self.wfile.write(body)

    return Serving(Handler)


@pytest.fixture
def site():
    calls = []
    replies: dict[str, Answer | list[Answer]] = {}
    with _serve(replies, calls) as server:

        def run(*paths, kind="content"):
            return testkit.run_sync(
                "web",
                kind,
                settings={"api_endpoint": server.endpoint},
                scope={"paths": list(paths)},
                readers=["grp:research"],
            )

        yield run, replies, calls, server.endpoint


def test_selected_pages(site, monkeypatch):
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda url: ("user", "password"))
    monkeypatch.setattr(
        "requests.sessions.get_environ_proxies", lambda *a, **k: pytest.fail("proxy")
    )
    run, replies, calls, origin = site
    page = """<html><head><meta charset="utf-8"><title> Čas &amp; 東京 </title>
        <base href="https://elsewhere.example/"><style>hidden</style>
        <script>"<!-- <script></script> --> hidden"</script></head>
        <body><h1>Úvod</h1><p>🦊 <a href="/more">A&amp;B</a></p>
        <script>hidden</script><noscript>hidden</noscript><template>hidden</template>
        <div hidden><div>hidden</div>still hidden</div><img hidden src="/logo">
        <p aria-hidden="TRUE">hidden</p><p style="color:red; DISPLAY: none!important">hidden</p>
        <span data-nosnippet>hidden</span><div style="visibility:hidden">hidden</div>
        <div hidden/>hidden</div><iframe>hidden</iframe>
        <svg><title>hidden</title></svg><svg/><p>End</p></body></html>"""
    # Split the first UTF-8 character across the transport's 64 KiB reads.
    body = page.encode()
    padding = (64 << 10) - 1 - body.index("Č".encode())
    replies["/"] = (
        200,
        b" " * padding + body,
        {"Content-Type": 'Text/HTML; Charset="UTF-8"', "Set-Cookie": "id=1; Path=/"},
    )
    path = "/docs/%C4%8Das/"
    replies[path] = (
        200,
        b'<head><meta name="robots" content="nofollow, max-image-preview:none">\n<p>Notes</p>',
        {"Content-Type": "text/html"},
    )
    result = run("/", "/docs/čas/")
    first, second = result.documents[0]["body"]["changes"]
    assert first["root_id"] == "web:/"
    assert first["readers"] == ["grp:research"]
    assert first["metadata"] == {
        "title": "Čas & 東京",
        "source_uri": origin + "/",
        "source_type": "web-page",
        "labels": [],
    }
    assert first["sections"][0]["text"] == "Čas & 東京\n\nÚvod\n🦊 A&B\nEnd"
    assert second["metadata"]["source_uri"] == origin + path
    assert second["sections"][0]["text"] == "/docs/čas/\n\nNotes"
    assert calls == [(p, f"FyrrBot/{SDK_VERSION}", False) for p in ("/robots.txt", "/", path)]


def test_robots_exclude_pages_from_content_and_listing(site):
    run, replies, _, origin = site
    html = {"Content-Type": "text/html"}
    replies["/a"] = (200, b"private", {**html, "X-Robots-Tag": "index, FyrrBot: NoIndex"})
    replies["/b"] = (200, b'private<meta name="ROBOTS" content="none">', html)
    replies["/c"] = (200, b'<meta name="fyrrbot" content="follow, nosnippet">private', html)
    replies["/d"] = (200, b"<p>public</p>", html)
    replies["/e"] = (200, b"private", {**html, "x-robots-tag": "max-snippet: 0"})
    replies["/f"] = (200, b'<meta name="robots" content="noarchive">private', html)
    paths = list(replies)
    replies["/robots.txt"] = (301, b"", {"Location": "/rules"})
    replies["/rules"] = (200, b"# caf\xe9\nUser-agent: *\nDisallow: /blocked", {})
    paths.append("/blocked")
    (change,) = run(*paths).documents[0]["body"]["changes"]
    assert change["root_id"] == "web:/d"
    listing = run(*paths, kind="reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == ["web:/d"]
    entries = "".join(f"<url><loc>{origin}{path}</loc></url>" for path in ("/d", "/blocked"))
    replies["/map"] = 200, f"<urlset>{entries}</urlset>".encode(), {}
    source = _source(origin, {"sitemap": "/map", "prefixes": ["/d", "/blocked"]}, {})
    assert next(source.listing(None)).root_ids == ["web:/d"]


def test_robots_rules(site):
    run, replies, calls, _ = site
    for rules, denied in [
        ("User-agent: bot\nAllow: /\nUser-agent: *\nDisallow: /private/", "/private/x"),
        ("User-agent: *\nAllow: /\nDisallow: /private/", "/private/x"),
        ("User-agent: *\nDisallow: /*/private/", "/r/private/x"),
        ("User-agent: *\nDisallow: /private*", "/private-page"),
        ("User-agent: *\nAllow: /a\nDisallow: /a*", "/abc"),
        ("User-agent: *\nDisallow: /ok\nAllow: /ok*\nDisallow: /x", "/x"),
        ("User-agent: *\nDisallow: /*.php$", "/index.php"),
        ("User-agent: FyrrBot\nDisallow: /x\nUser-agent: FYRRBOT\nDisallow: /y", "/y"),
        ("User-agent: *\n\nDisallow: /private/", "/private/x"),
        ("User-agent: *\nDisallow: /\nAllow: /ok.php/doc", "/other"),
        ("User-agent: *\nDisallow: /ok\nAllow: /ok\nDisallow: /x", "/x"),
        ("User-agent: *\nDisallow: /\nUser-agent: FyrrBot\nDisallow: /x", "/x"),
    ]:
        replies["/robots.txt"] = 200, rules.encode(), {}
        replies["/ok.php/doc"] = 200, b"public", {"Content-Type": "text/html"}
        calls.clear()
        run(denied, "/ok.php/doc")
        assert [p for p, _, _ in calls] == ["/robots.txt", "/ok.php/doc"], rules


def test_sitemap_paths(site):
    _, replies, calls, origin = site
    names = (
        "cafe\u0301",
        "हिन्दी",
        "मुंबई",
        "العَرَبِيَّة",
        "ตัวอย่าง",
        "ภาษาไทยนี้",
        "c++",
        "a+b",
        "a%2Bb",
        "a%2Fb%3F%23%26%3D",
        "Foo_(bar)",
        "a:b",
        "a,b",
        "@scope",
        "it's",
        "ê",
    )
    urls = [origin + "/docs/" + name for name in ("old", "cafe%CC%81", *names[1:-1])]
    urls.append("https://other.example/caf%E9")
    urls.extend(origin + "/docs/" + x for x in ("%5c", "%25", "%00", "%2e%2e/x", "..%2Fx"))
    urls.extend(origin + "/docs/" + x for x in ("a%2bb", "%61+b"))
    entries = "".join(f"<url><loc>{url}</loc></url>" for url in urls)
    replies["/map"] = 200, f"<urlset>{entries}</urlset>".encode(), {}
    replies["/docs/old"] = 302, b"", {"Location": "/docs/ê".encode().decode("latin1")}
    for name in names:
        replies["/docs/" + quote(name, safe="%:@!$&'()*+,;=")] = (
            200,
            b"page",
            {"Content-Type": "text/html"},
        )
    source = _source(origin, {"sitemap": "/map", "prefixes": ["/docs/"]}, {})
    rows = next(source.content(None)).changes.to_pylist()
    assert {row["root_id"] for row in rows} == {"web:/docs/" + name for name in names}
    assert {row["source_uri"] for row in rows} == {
        origin + p for p in replies if p not in ("/map", "/docs/old")
    }
    assert {p for p, _, _ in calls} == {"/robots.txt", *replies}


def test_sitemap_redirect_limit_is_per_entry(site):
    _, replies, calls, origin = site
    scope = {"sitemap": "/map", "prefixes": ["/docs/"]}
    for i in range(7):
        replies[f"/docs/{i}"] = 301, b"", {"Location": f"/docs/{i + 1}"}
    replies["/docs/7"] = 200, b"final", {"Content-Type": "text/html"}
    for order in permutations((0, 1, 2)):
        calls.clear()
        entries = "".join(f"<url><loc>{origin}/docs/{i}</loc></url>" for i in order)
        replies["/map"] = 200, f"<urlset>{entries}</urlset>".encode(), {}
        batches = _source(origin, scope, {}).content(None)
        rows = [r for batch in batches for r in batch.changes.to_pylist()]
        assert {r["root_id"]: r["sections"][0]["text"] for r in rows} == {
            "web:/docs/0": "\0",
            "web:/docs/1": "\0",
            "web:/docs/7": "/docs/7\n\nfinal",
        }
        assert [p for p, _, _ in calls].count("/docs/5") == 1
        [listing] = _source(origin, scope, {}).listing(None)
        assert listing.root_ids == ["web:/docs/0", "web:/docs/1", "web:/docs/7"]


def test_sitemap_refresh(site, monkeypatch):
    _, replies, calls, origin = site
    scope = {"sitemap": "/map", "prefixes": ["/docs/"]}
    changed = "Wed, 21 Oct 2015 07:28:00 GMT"
    html = {"Content-Type": "text/html"}
    replies["/docs/dated"] = 200, b"dated", html
    downloads = []

    def conditional(field, header, value):
        def answer(headers):
            if headers.get(field) == value:
                return 304, b"", {}
            downloads.append(field)
            return 200, b"page", {**html, header: value}

        return answer

    replies["/docs/date"] = conditional("If-Modified-Since", "Last-Modified", changed)
    replies["/docs/tag"] = conditional("If-None-Match", "ETag", '"v1"')

    def sitemap(stamp):
        entries = "".join(
            f"<url><loc>{origin}/docs/{name}</loc>{date}</url>"
            for name, date in (("dated", f"<lastmod>{stamp}</lastmod>"), ("tag", ""), ("date", ""))
        )
        replies["/map"] = 200, f"<urlset>{entries}</urlset>".encode(), {}

    now = start = 1767225600
    monkeypatch.setattr(time, "time", lambda: now)
    sitemap("2024-01-01")
    batches = list(_source(origin, scope, {}).content(None))
    known = {row["root_id"]: row["source_revision"] for row in batches[0].changes.to_pylist()}
    cursor = batches[-1].cursor
    calls.clear()
    downloads.clear()
    assert not list(_source(origin, scope, known).content(cursor))
    assert [p for p, _, _ in calls] == ["/robots.txt", "/map", "/docs/tag", "/docs/date"]
    assert not downloads
    # A failed pass publishes two edits. Both revert before the next scan,
    # restoring the old lastmod and ETag along with the original text.
    original = replies.copy()
    sitemap("2026-01-01")
    replies["/docs/dated"] = 200, b"temporary", html
    replies["/docs/tag"] = 200, b"temporary", {**html, "ETag": '"v2"'}
    replies["/docs/date"] = 401, b"", {}
    interrupted = _source(origin, scope, known).content(cursor)
    partial = next(interrupted)
    with pytest.raises(ValueError, match="http_failure"):
        next(interrupted)
    edits = {row["root_id"]: row["source_revision"] for row in partial.changes.to_pylist()}
    assert set(edits) == {"web:/docs/dated", "web:/docs/tag"}
    replies.update(original)
    recovery = _source(origin, scope, known | edits).content(partial.cursor)
    restored = {r["root_id"]: r["source_revision"] for b in recovery for r in b.changes.to_pylist()}
    assert restored == {root: known[root] for root in edits}
    downloads.clear()
    # Even with a published revision and an old lastmod, a failed replacement
    # needs an unconditional read. The other pages answer 304.
    sitemap("2026-01-01")
    replies["/docs/dated"] = 200, b"<svg>", html
    failed = list(_source(origin, scope, known).content(cursor))
    [bad] = failed[0].changes.to_pylist()
    assert bad["root_id"] == "web:/docs/dated" and bad["sections"][0]["text"] == "\0"
    replies.update(original)
    calls.clear()
    list(_source(origin, scope, known).content(failed[-1].cursor))
    assert "/docs/dated" in [p for p, _, _ in calls]
    assert not downloads
    # If the retry does not fit, the partial cursor forces a full read.
    with monkeypatch.context() as patch:
        patch.setattr("fyrr_connectors.web.connector.MAX_CURSOR_BYTES", len(cursor.splitlines()[0]))
        sitemap("2026-01-01")
        replies["/docs/dated"] = 200, b"<svg>", html
        [partial] = _source(origin, scope, known).content(cursor)
        replies.update(original)
        calls.clear()
        list(_source(origin, scope, known).content(partial.cursor))
        assert "/docs/dated" in [p for p, _, _ in calls]
    downloads.clear()
    # A cached page still needs two fresh anonymous reads before a grant.
    grants = next(_source(origin, scope, known).permissions(None)).documents
    assert len(grants) == 3 and all(g.readers for g in grants)
    assert len(downloads) == 4
    downloads.clear()
    for stamp in ("2026-01-01T00:00:00Z", "unknown"):
        sitemap(stamp)
        calls.clear()
        assert not list(_source(origin, scope, known).content(cursor))
        assert "/docs/dated" in [p for p, _, _ in calls]
    sitemap("2024-01-01T01:00:00+01:00")
    calls.clear()
    assert not list(_source(origin, scope, known).content(cursor))
    assert "/docs/dated" not in [p for p, _, _ in calls]
    # A newer date with identical text needs just one check.
    sitemap("2026-01-01T00:00:01Z")
    now += 2
    [checkpoint] = _source(origin, scope, known).content(cursor)
    cursor = checkpoint.cursor
    calls.clear()
    assert not list(_source(origin, scope, known).content(cursor))
    assert "/docs/dated" not in [p for p, _, _ in calls]
    sitemap("2026-01-01")
    now += 3600
    replies["/docs/dated"] = 200, b"edited today", html
    [edit] = next(_source(origin, scope, known).content(cursor)).changes.to_pylist()
    assert edit["root_id"] == "web:/docs/dated"
    sitemap("2024-01-01")
    now = start + 86400
    calls.clear()
    list(_source(origin, scope, known).content(cursor))
    assert "/docs/dated" in [p for p, _, _ in calls]
    assert downloads == ["If-None-Match", "If-Modified-Since"]


def test_sitemap_validators_preserve_grants(site):
    _, replies, _, origin = site
    scope = {"sitemap": "/map", "prefixes": ["/"]}
    replies["/map"] = 200, f"<urlset><url><loc>{origin}/</loc></url></urlset>".encode(), {}
    for header, before, after in (
        ("ETag", '"a"', '"b"'),
        ("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT", "Wed, 21 Oct 2015 07:29:00 GMT"),
    ):
        replies["/"] = 200, b"page", {"Content-Type": "text/html", header: before}
        first, checkpoint = _source(origin, scope, {}).content(None)
        known = {"web:/": first.changes.to_pylist()[0]["source_revision"]}
        replies["/"] = 200, b"page", {"Content-Type": "text/html", header: after}
        [grant] = next(_source(origin, scope, known).permissions(None)).documents
        assert grant.readers == ("usr:public:docs",)
        [updated] = _source(origin, scope, known).content(checkpoint.cursor)
        assert not len(updated.changes) and updated.cursor != checkpoint.cursor


def test_unreadable_pages(site, monkeypatch):
    run, replies, calls, _ = site
    html = {"Content-Type": "text/html"}
    replies["/a"] = replies["/c"] = 200, b"good", html
    for answer, error in [
        ((301, b"", {}), "http_failure"),
        ((403, b"", {}), "http_failure"),
        ((410, b"", {}), "http_failure"),
        ((200, b"hi<svg>", html), "web_page_invalid"),
        ((200, b"", html), "web_page_invalid"),
        ((302, b"", {"Location": "/other"}), "http_failure"),
        ((307, b"", {"Location": "//127.0.0.1:1/other"}), "http_failure"),
        ((404, b"", {}), "http_failure"),
        ((206, b"page", html), "http_failure"),
        ((200, b"page", {**html, "Content-Range": "bytes 0-3/8"}), "web_page_invalid"),
        ((200, b"page", {**html, "Content-Encoding": "unknown"}), "web_page_invalid"),
        ((200, b"a\0b", html), "web_page_invalid"),
        ((200, b"page", {"Content-Type": "text/htmlx"}), "web_content_type_invalid"),
        ((200, b"page", {"Content-Type": "text/html; charset=latin1"}), "web_content_type_invalid"),
        ((200, b'<meta charset="latin1">page', html), "web_charset_invalid"),
        (
            (
                200,
                b'<meta http-equiv="Content-Type" content="text/html; charset=utf-16">page',
                html,
            ),
            "web_content_type_invalid",
        ),
        ((200, b"\xff", html), "web_charset_invalid"),
        ((200, b"hi<div hidden>text", html), "web_page_invalid"),
        ((200, b"hi<template/>hidden", html), "web_page_invalid"),
        ((200, b"hi<div hidden/>hidden", html), "web_page_invalid"),
        ((200, b"<title>Title</title>", html), "web_page_invalid"),
    ]:
        replies["/"] = answer
        with pytest.raises(ValueError, match=f"^{error}$"):
            run("/", kind="reconcile")
        calls.clear()
        rows = run("/a", "/", "/c").documents[0]["body"]["changes"]
        assert [r["sections"][0]["text"] for r in rows] == ["/a\n\ngood", "\0", "/c\n\ngood"]
        assert [p for p, _, _ in calls] == ["/robots.txt", "/a", "/", "/c"]
    assert run("/a", "/", "/c", kind="reconcile").documents[-1]["body"]["root_ids"] == [
        "web:/",
        "web:/a",
        "web:/c",
    ]
    monkeypatch.setattr(time, "sleep", lambda _: None)
    replies["/"] = 200, b"page", html
    for status, error in ((429, "rate_header_invalid"), (500, "transient_failure")):
        replies["/robots.txt"] = status, b"", {}
        with pytest.raises(ValueError, match=error):
            run("/")
    for status in (401, 403):
        replies["/robots.txt"] = status, b"", {}
        assert run("/").documents[0]["body"]["changes"][0]["root_id"] == "web:/"


@pytest.mark.parametrize(
    ("status", "code"),
    [
        (403, "http_failure"),
        (401, "http_failure"),
        (429, "rate_header_invalid"),
        (503, "transient_failure"),
    ],
)
def test_failed_scan(site, monkeypatch, status, code):
    run, replies, calls, _ = site
    replies["/"] = status, b"", {}
    replies["/good"] = 200, b"good", {"Content-Type": "text/html"}
    paths = ["/missing", "/"] if status == 403 else ["/good", "/missing", "/"]
    monkeypatch.setattr(time, "sleep", lambda _: None)
    with pytest.raises(ValueError, match=code):
        run(*paths)
    assert calls[-1][0] == "/"


def test_one_origin_and_unique_absolute_paths():
    Settings.parse({"api_endpoint": "https://docs.example.org:8443"})
    for origin in (
        "http://example.org",
        "http://127.0.0.1",
        "https://docs.localhost",
        "https://example.org:0",
        "https://user@example.org",
        "https://example.org/",
        "https://example.org:65536",
        "https://example.org\n",
        "https://example.org?x",
        "https://example.org#x",
        "https://example.org\\other",
        "https://127.0.0.1",
    ):
        with pytest.raises(ConfigError, match="api_endpoint"):
            Settings.parse({"api_endpoint": origin})
    Scope.parse({"paths": ["/a" + "č" * 253]})
    for scope in (
        {"sitemap": "/index.xml"},
        {"paths": ["/"], "sitemap": "/map", "prefixes": ["/"]},
        {"sitemap": "/map", "prefixes": ["/../"]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(scope)
    Scope.parse({"sitemap": "/index.xml", "prefixes": ["/docs/"]})
    for paths in (
        [],
        ["/", "/"],
        [f"/{n}" for n in range(257)],
        ["https://other.example"],
        ["//other.example"],
        ["/\\other"],
        ["/%2e%2e/page"],
        ["/a/../b"],
        ["/."],
        ["/?x"],
        ["/#x"],
        ["/\n"],
        ["/" + "č" * 254],
    ):
        with pytest.raises(ConfigError, match="paths"):
            Scope.parse({"paths": paths})


def _source(origin, scope, known):
    chunks = iter([list(known.items())])
    return runtime.open_connector(
        {
            "source_id": "docs",
            "provider": "web",
            "permissions": "sync",
            "settings": {"api_endpoint": origin},
            "scope": scope,
            "limits": asdict(testkit.DEFAULT_LIMITS),
        },
        revision_view=(
            lambda roots: {key: known[key] for key in roots},
            lambda: next(chunks, []),
        ),
    )


def test_public_revisions(site):
    _, replies, calls, origin = site
    html = {"Content-Type": "text/html"}
    views = {
        "original": (200, b"One", html),
        "edited": (200, b"Two", html),
        "excluded": (200, b"One", {**html, "X-Robots-Tag": "noindex"}),
        "failed": (401, b"", {}),
        "denied": (403, b"", {}),
        "malformed": (200, b"One<div hidden>", html),
    }
    replies["/"] = (200, b"Home", html)

    def source(known, *states):
        replies["/page"] = [views[state] for state in states]
        return _source(origin, {"paths": ["/", "/page"]}, known)

    home, page = "web:/", "web:/page"
    indexed = {}
    for state in ("original", "edited"):
        rows = next(source({}, state).content(None)).changes.to_pylist()
        assert all(
            not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            for row in rows
        )
        indexed[state] = {row["root_id"]: row["source_revision"] for row in rows}

    partial = source({page: "old"}, "failed").content(None)
    [row] = next(partial).changes.to_pylist()
    assert row["root_id"] == home
    assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
    with pytest.raises(ValueError, match="http_failure"):
        next(partial)

    def visible(view, published):
        if view == "failed":
            return set()
        return {home, page} if view == published else {home}

    for published, left, right in product(indexed, views, views):
        known = indexed[published]
        scan = source(known, left, right)
        shown = visible(left, published), visible(right, published)
        # The visitor may have one document less, but not lose all of them in one pass.
        if any(shown) != all(shown):
            with pytest.raises(ValueError, match="unstable_permissions"):
                next(scan.permissions(None))
        else:
            grants = next(scan.permissions(None)).documents
            assert [grant.root_id for grant in grants] == [home, page]
            for grant in grants:
                allowed = grant.root_id in shown[0] & shown[1]
                assert grant.readers == (("usr:public:docs",) if allowed else ())
                proof = f"fyrr:proof:v1:{known[grant.root_id]}:"
                assert grant.permission_revision.startswith(proof) == allowed
        assert not replies["/page"]

    known = indexed["original"]
    for state, users in (("original", ["public:docs"]), ("failed", [])):
        members = next(source(known, state, state).members(None))
        assert [user.id for user in members.users] == users
    assert not any(auth for _, _, auth in calls)
    for rules, state in ((b"", "excluded"), (b"User-agent: FyrrBot\nDisallow: /page", "original")):
        replies["/robots.txt"] = 200, rules, {}
        [change] = next(source(known, state, state).content(None)).changes.to_pylist()
        assert (change["op"], change["root_id"]) == ("delete", page)


def test_sitemap_snapshots(site, monkeypatch):
    _, replies, calls, origin = site
    index, child = "/index.xml", "/docs/map.xml.gz?page=1"
    escaped = "/docs/%C4%8Das%20dnes"
    root = "web:/docs/čas dnes"
    html = {"Content-Type": "text/html"}
    replies["/robots.txt"] = (200, b"User-agent: *\nDisallow: /docs/private", {})
    replies[index] = (
        200,
        f"<sitemapindex><sitemap><loc>{origin}{child}</loc></sitemap></sitemapindex>".encode(),
        {},
    )
    replies["/docs/old"] = (302, b"", {"Location": escaped})
    replies[escaped] = (200, b'News<img src="/docs/embed">', html)
    for path in ("gone", "missing", "removed", "new"):
        replies["/docs/" + path] = (200, path.encode(), html)

    def sitemap(*paths):
        entries = "".join(f"<url><loc>{origin}/docs/{path}</loc></url>" for path in paths)
        if paths:
            entries += f"<url><loc>{origin}/old/%FCmlat.html</loc></url>"
            entries += "<url><loc>https://other.example/docs/private</loc></url>"
        xml = f'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{entries}</urlset>'
        return 200, gzip.compress(xml.encode()), {}

    known = {}
    cursor = None

    def scan():
        return _source(origin, {"sitemap": index, "prefixes": ["/docs/"]}, known)

    def sync():
        nonlocal cursor
        changes = []
        for batch in scan().content(cursor):
            changes.extend(batch.changes.to_pylist())
            cursor = batch.cursor
        for row in changes:
            if row["op"] == "delete":
                del known[row["root_id"]]
            else:
                assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
                known[row["root_id"]] = row["source_revision"]
        return changes

    replies[child] = sitemap("old", "čas dnes", "old", "private", "gone", "missing", "removed")
    first = sync()
    assert first[0]["source_uri"] == origin + escaped
    assert set(known) == {root, "web:/docs/gone", "web:/docs/missing", "web:/docs/removed"}
    assert [p for p, _, _ in calls] == [
        "/robots.txt",
        index,
        child,
        "/docs/old",
        escaped,
        "/docs/gone",
        "/docs/missing",
        "/docs/removed",
    ]
    assert len(first) == 4 and all(g.readers for g in next(scan().permissions(None)).documents)
    calls.clear()
    downloads = []

    def unchanged(headers):
        if "If-Modified-Since" in headers:
            return 304, b"", {}
        downloads.append(True)
        return 200, b"News", html

    replies[escaped] = unchanged
    replies["/docs/gone"] = (410, b"", {})
    del replies["/docs/missing"]
    # An unreadable new entry cannot cancel direct evidence of removal.
    replies["/docs/pdf"] = 403, b"", {}
    for body, headers in (
        (b'<meta name="robots" content="noindex">', html),
        (b"page", {**html, "X-Robots-Tag": "noindex"}),
    ):
        replies["/docs/removed"] = 200, body, headers
        replies[child] = sitemap("old", "pdf", "gone", "missing", "removed")
        rows = [r for b in scan().content(cursor) for r in b.changes.to_pylist()]
        assert {r["root_id"] for r in rows if r["op"] == "delete"} == known.keys() - {root}
    # A page that answered without readable text hides no redirect: what is not listed is gone.
    replies[child] = sitemap("old", "pdf")
    for body, headers in ((b"pdf", {"Content-Type": "application/pdf"}), (b"\0", html)):
        replies["/docs/pdf"] = 200, body, headers
        rows = [r for b in scan().content(cursor) for r in b.changes.to_pylist()]
        assert {r["root_id"] for r in rows if r["op"] == "delete"} == known.keys() - {root}
        assert next(scan().listing(None)).complete
    calls.clear()
    downloads.clear()
    replies[child] = sitemap("old", "new", "gone", "missing")
    sync()
    assert set(known) == {root, "web:/docs/new"}
    assert [p for p, _, _ in calls].count(escaped) == 2 and not downloads
    assert not any(auth for _, _, auth in calls)
    replies[escaped] = (200, b"Changed", html)
    grants = next(scan().permissions(None)).documents
    assert {g.root_id for g in grants if g.readers} == {"web:/docs/new"}
    replies[escaped] = unchanged
    now = time.time()
    monkeypatch.setattr(time, "time", lambda: now + 86401)
    assert sync() == [] and downloads == [True]

    for broken in [
        sitemap(),
        (404, b"", {}),
        (200, b"<urlset>", {}),
        sitemap(*(str(i) for i in range(2049))),
        [sitemap("new"), (200, b"cut", {})],
    ]:
        replies[child] = broken
        with pytest.raises(ValueError):
            next(scan().content(cursor))

    replies[child] = sitemap("new")
    xml_size = len(replies[index][1]) + len(gzip.decompress(replies[child][1]))
    for budget in ("remaining", "xml_left", "requests_left", "deadline"):
        limited = scan()
        setattr(limited._site, budget, xml_size - 1 if budget == "xml_left" else 1)
        code = "request_limit" if budget == "requests_left" else "web_run_limit"
        with pytest.raises(ValueError, match=code):
            next(limited.content(cursor))

    for xml, code in [
        (b"<urlset>", "web_xml_invalid"),
        (b"<urlset><url><loc>http://[bad</loc></url></urlset>", "web_sitemap_invalid"),
        (b"<!DOCTYPE urlset><urlset/>", "web_doctype"),
        (b"<urlset>" + b"<url/>" * 100_000 + b"</urlset>", "web_xml_limit"),
    ]:
        replies[child] = 200, gzip.compress(xml), {}
        with pytest.raises(ValueError) as failure:
            next(scan().content(cursor))
        assert runtime.failure_code(failure.value) == code

    replies[child] = (200, gzip.compress(b" " * ((16 << 20) + 1)), {})
    with pytest.raises(ValueError, match="response_limit"):
        next(scan().content(cursor))
    replies[child] = sitemap("old")
    for destination in (
        "/docs/old",
        "http://[bad",
        "/docs/ÿ",
        "/docs-other",
        "/docs/%2e%2e/out",
        "//other.example/docs/a",
        "http://169.254.169.254/docs/a",
    ):
        replies["/docs/old"] = (302, b"", {"Location": destination})
        calls.clear()
        with pytest.raises(ValueError):
            next(scan().listing(None))
        assert [p for p, _, _ in calls] == ["/robots.txt", index, child, "/docs/old"]
        replies[child] = sitemap("old", "new")
        assert next(scan().listing(None)).root_ids == ["web:/docs/new", "web:/docs/old"]
        replies[child] = sitemap("old")

    # Rules match the query however either side spells it, and an escaped delimiter is no delimiter.
    replies["/docs/old"] = 200, b"old", html
    listed = replies[index][1]
    for rule, query, refused in (
        ("č", "%c4%8d", True),
        ("a?b", "a?b", True),
        ("a?b", "a%3Fb", False),
        ("a?b", "a-b", False),
        ("a%2Fb", "a%252Fb", False),
        ("", "č%", False),
    ):
        replies["/robots.txt"] = 200, f"User-agent: *\nDisallow: /*?page={rule}$".encode(), {}
        replies[index] = 200, listed.replace(b"?page=1", f"?page={query}".encode()), {}
        sent = child.replace("1", query.replace("č%", "%C4%8D%25"))
        replies[sent] = replies[child]
        calls.clear()
        if refused:
            with pytest.raises(ValueError, match="web_sitemap_invalid"):
                next(scan().content(cursor))
            assert [p for p, _, _ in calls] == ["/robots.txt", index]
        else:
            list(scan().content(cursor))
            assert sent in [p for p, _, _ in calls]


def test_page_found_only_by_the_confirming_walk_is_read_again(site, monkeypatch):
    _, replies, _, origin = site
    now = 1767225600
    monkeypatch.setattr(time, "time", lambda: now)
    html = {"Content-Type": "text/html"}
    entries = "".join(f"<url><loc>{origin}/{name}</loc></url>" for name in ("news", "alias"))
    replies["/map"] = 200, f"<urlset>{entries}</urlset>".encode(), {}
    replies["/news"] = 200, b"news", html
    replies["/alias"] = redirect = 302, b"", {"Location": "/target"}
    known, cursor, text = {}, None, b"first"
    # The server compares only dates, and the edit is older than the scan that missed it.
    replies["/target"] = lambda headers: (
        (304, b"", {}) if "If-Modified-Since" in headers else (200, text, html)
    )

    def sync():
        nonlocal cursor
        texts = {}
        for batch in _source(origin, {"sitemap": "/map", "prefixes": ["/"]}, known).content(cursor):
            cursor = batch.cursor
            for row in batch.changes.to_pylist():
                assert row["op"] == "upsert"
                texts[row["root_id"]] = row["sections"][0]["text"]
                if texts[row["root_id"]] != "\0":
                    known[row["root_id"]] = row["source_revision"]
        return texts

    assert sync() == {"web:/news": "/news\n\nnews", "web:/target": "/target\n\nfirst"}
    now, text = now + 3600, b"edited"
    replies["/alias"] = [(200, b"pdf", {"Content-Type": "application/pdf"}), redirect]
    assert sync() == {"web:/alias": "\0"}
    now += 3600
    replies["/alias"] = redirect
    assert sync() == {"web:/target": "/target\n\nedited"}


@pytest.mark.parametrize(
    ("destination", "indexed_alias"),
    [("http://[bad", False), ("/login", False), (None, False), (None, True)],
)
def test_failed_sitemap_redirect_keeps_indexed_page(site, destination, indexed_alias):
    _, replies, _, origin = site
    scope = {"sitemap": "/map", "prefixes": ["/docs/"]}
    entries = "".join(
        f"<url><loc>{origin}/docs/{name}</loc></url>" for name in ("guide", "prior", "news")
    )
    replies["/map"] = 200, f"<urlset>{entries}</urlset>".encode(), {}
    html = {"Content-Type": "text/html"}
    replies["/docs/guide"] = 301, b"", {"Location": "/docs/guide/"}
    replies["/docs/guide/"] = replies["/docs/news"] = 200, b"original", html
    replies["/docs/prior"] = 200, b"prior", html
    first, checkpoint = _source(origin, scope, {}).content(None)
    known = {row["root_id"]: row["source_revision"] for row in first.changes.to_pylist()}
    assert set(known) == {"web:/docs/guide/", "web:/docs/prior", "web:/docs/news"}

    if indexed_alias:
        # A previous incomplete walk may have retained both addresses.
        known["web:/docs/guide"] = "previous"
    replies["/docs/news"] = 200, b"updated", html
    if destination:
        # A previously indexed path now redirects to the same failed destination.
        replies["/docs/prior"] = replies["/docs/guide"]
        replies["/docs/guide/"] = 302, b"", {"Location": destination}
    else:
        replies["/docs/guide"] = 403, b"", {}
    batches = _source(origin, scope, known).content(checkpoint.cursor)
    changes = [r for batch in batches for r in batch.changes.to_pylist()]
    failed = "web:/docs/guide/" if destination else "web:/docs/guide"
    assert [(r["op"], r["root_id"]) for r in changes] == [
        ("upsert", failed),
        ("upsert", "web:/docs/news"),
    ]
    assert changes[0]["sections"][0]["text"] == "\0"
    [listing] = _source(origin, scope, known).listing(None)
    assert not listing.complete
    assert {failed, "web:/docs/prior"} <= set(listing.root_ids)


def test_public_destination_checked_for_each_request(monkeypatch):
    calls = []

    def send(self, request, **kwargs):
        calls.append((request.url, request.headers.get("Host")))
        if request.url.startswith("https://["):
            reason = urllib3.exceptions.NewConnectionError(None, "refused")
            raise requests.ConnectionError(urllib3.exceptions.MaxRetryError(None, "/", reason))
        if request.url.endswith("/"):
            response = json_response(request, 200, b"page", {"Content-Type": "text/html"})
            response.raw = urllib3.HTTPResponse(body=response.raw, preload_content=False)
            return response
        return json_response(request, 404, b"", {})

    def run():
        return testkit.run_sync(
            "web",
            "content",
            settings={"api_endpoint": "https://docs.example.org"},
            scope={"paths": ["/"]},
        )

    monkeypatch.setattr("requests.adapters.HTTPAdapter.send", send)
    for blocked in ("10.0.0.1", "169.254.169.254", "::1", "fe80::1", "::ffff:127.0.0.1"):
        addresses = iter(["93.184.216.34", blocked])
        monkeypatch.setattr(
            socket,
            "getaddrinfo",
            lambda *a, addresses=addresses, **k: [(0, 0, 0, "", (next(addresses), 443))],
        )
        calls.clear()
        with pytest.raises(ValueError, match="web_destination"):
            run()
        assert calls == [("https://93.184.216.34/robots.txt", "docs.example.org")]

    calls.clear()
    monkeypatch.setattr(time, "sleep", lambda _: None)
    addresses = ["2606:2800:220:1:248:1893:25c8:1946", "93.184.216.34"]
    monkeypatch.setattr(
        socket, "getaddrinfo", lambda *a, **k: [(0, 0, 0, "", (ip, 443)) for ip in addresses]
    )
    assert run().documents[0]["body"]["changes"][0]["root_id"] == "web:/"
    assert calls == [
        (f"https://{host}{path}", "docs.example.org")
        for path in ("/robots.txt", "/")
        for host in (f"[{addresses[0]}]", addresses[1])
    ]
    calls.clear()
    addresses.append("10.0.0.1")
    with pytest.raises(ValueError, match="web_destination"):
        run()
    assert not calls


if __name__ == "__main__":
    # A 404 between two pages for scripts/diff-vs-main.
    import json
    import sys

    page = (200, b"<p>First page</p>", {"Content-Type": "text/html"})
    with _serve({"/first": page, "/last": (200, b"Last page", page[2])}, []) as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
