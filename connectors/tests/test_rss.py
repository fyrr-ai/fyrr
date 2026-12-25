"""Public feeds through the installed provider and a loopback origin."""

from dataclasses import asdict, replace
from hashlib import sha256
from itertools import product

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import ConfigError, runtime, testkit
from fyrr_connectors.rss.config import Scope, Settings

PATH = "/news.xml?lang=cs"
RSS = """<rss version="2.0" xmlns:content="http://purl.org/rss/1.0/modules/content/">
<channel><title>News</title><link>https://example.org/</link><description>News feed</description>
{}</channel></rss>"""
ITEM = """<item><guid isPermaLink="false">42</guid><title>Úvod</title>
<link>https://example.org/42</link><description>Short</description>
<content:encoded><![CDATA[<p>Čas &amp; 東京</p><script>hidden</script><p>🦊</p>]]></content:encoded>
<pubDate>Sun, 01 Mar 2026 10:00:00 GMT</pubDate><enclosure url="/audio"/></item>"""
ATOM = """<feed xmlns="http://www.w3.org/2005/Atom" xml:base="https://example.org/">
<title>News</title><id>urn:news</id><updated>2026-03-01T10:00:00Z</updated>
<link rel="next" href="/older"/>
<entry xml:base="news/"><id>urn:1</id><title type="html">&lt;b&gt;Úvod&lt;/b&gt;</title>
<link rel="self" href="/other.xml"/><link href="one"/>
<updated>2026-03-01T11:00:00+01:00</updated>
<content type="xhtml"><div xmlns="http://www.w3.org/1999/xhtml">
<p>東京</p><style>hidden</style><script><![CDATA[</script>hidden]]></script><p>🦊</p></div></content></entry>
<entry><id>urn:2</id><title>Next</title><content src="/external"/>
<summary>&lt;literal&gt;</summary></entry></feed>"""


@pytest.fixture
def feed():
    calls = []
    replies = []

    class Handler(JsonHandler):
        def do_GET(self):
            calls.append((self.path, self.headers.get("Authorization"), self.headers.get("Cookie")))
            if self.path != PATH or not replies:
                return self.send_json(400, {})
            reply = replies.pop(0)
            if isinstance(reply, tuple):
                return self.send_json(*reply)
            self.send_json(200, reply)

    with Serving(Handler) as server:

        def run(body, kind="content", limits=testkit.DEFAULT_LIMITS):
            if isinstance(body, str):
                body = body.replace("https://example.org", server.endpoint).encode()
            replies.extend([body] * (2 if kind == "reconcile" else 1))
            return testkit.run_sync(
                "rss",
                kind,
                settings={"api_endpoint": server.endpoint},
                scope={"feed_path": PATH},
                limits=limits,
            )

        yield run, calls, server.endpoint, replies


def test_current_window(feed, monkeypatch):
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda url: ("user", "password"))
    run, calls, origin, replies = feed
    replies.append((429, b"", {"Set-Cookie": "session=test; Path=/", "Retry-After": "0"}))
    other = "<item><link>https://example.org/43</link><description>Next</description></item>"
    first, second = run(RSS.format(ITEM + other)).documents[0]["body"]["changes"]
    assert first["root_id"] == "rss:42"
    assert first["readers"] == ["grp:testkit"]
    assert first["sections"][0]["text"] == "Úvod\n\nČas & 東京\n🦊"
    assert first["metadata"] == {
        "source_type": "rss-item",
        "source_uri": origin + "/42",
        "title": "Úvod",
        "updated_at": "2026-03-01T10:00:00Z",
        "labels": [],
    }
    assert second["root_id"] == f"rss:{origin}/43"
    assert second["sections"][0]["text"].endswith("\n\nNext")
    for remaining, roots in [(other, [second["root_id"]]), ("", [])]:
        listing = run(RSS.format(remaining), "reconcile").documents[-1]["body"]
        assert listing["complete"] and listing["root_ids"] == roots

    one, two = run(ATOM).documents[0]["body"]["changes"]
    assert one["root_id"] == "rss:urn:1"
    assert one["metadata"]["source_uri"] == origin + "/news/one"
    assert one["metadata"]["updated_at"] == "2026-03-01T10:00:00Z"
    assert one["sections"][0]["text"] == "Úvod\n\n東京\n🦊"
    assert two["metadata"]["source_uri"] == origin + PATH
    assert two["sections"][0]["text"] == "Next\n\n<literal>"
    assert calls == [(PATH, None, None)] * 7


@pytest.mark.parametrize(
    ("body", "error"),
    [
        ("<!DOCTYPE rss>" + RSS.format(ITEM), "rss_doctype"),
        (
            ('<!DOCTYPE rss SYSTEM "https://example.org/dtd">' + RSS.format(ITEM)).encode("utf-16"),
            "rss_doctype",
        ),
        (
            '<!DOCTYPE rss [<!ENTITY x "expanded">]>' + RSS.format(ITEM.replace("Úvod", "&x;")),
            "rss_doctype",
        ),
        (RSS.format("<x>" * 63 + "</x>" * 63), "rss_xml_limit"),
        pytest.param(RSS.format("<x/>" * 100_000), "rss_xml_limit", id="too-many-elements"),
        pytest.param(RSS.format('<x xmlns="' + "a" * 513 + '"/>'), "rss_xml_limit", id="namespace"),
        (RSS.format(ITEM)[:-1], "rss_xml_invalid"),
        ((302, b"", {"Location": "/other"}), "http_failure"),
        ((206, RSS.format("").encode(), {}), "http_failure"),
        ((200, RSS.format("").encode(), {"Content-Range": "bytes 0-5/12"}), "rss_feed_invalid"),
        ("<html/>", "rss_feed_invalid"),
        ('<rss version="2.0"><channel/></rss>', "rss_feed_invalid"),
        (RSS.format("<wrapper>" + ITEM + "</wrapper>"), "rss_feed_invalid"),
        (ATOM.replace("<entry>", '<entry xmlns="">'), "rss_feed_invalid"),
        (RSS.format(ITEM + ITEM), "invalid_snapshot"),
        (RSS.format(ITEM.replace("</guid>", "</guid><guid>43</guid>")), "rss_item_invalid"),
        (RSS.format("<item><guid>43</guid></item>"), "rss_item_invalid"),
        (RSS.format("<item><title>Missing ID</title></item>"), "rss_item_invalid"),
        (
            RSS.format(ITEM.replace("https://example.org/42", "javascript:void(0)")),
            "rss_item_invalid",
        ),
        (ATOM.replace("urn:1", "urn:1<id>nested</id>"), "rss_item_invalid"),
    ],
)
def test_incomplete_listing_fails(feed, body, error):
    run, calls, _, _ = feed
    with pytest.raises(ValueError, match=f"^{error}$"):
        run(body, "reconcile")
    assert len(calls) == 1


def test_quarantine_in_feed(feed):
    run, _, _, _ = feed
    bad = "<item><guid>43</guid></item>"
    body = RSS.format(ITEM + bad + ITEM.replace(">42<", ">44<"))
    changes = run(body).documents[0]["body"]["changes"]
    assert [row["root_id"] for row in changes] == ["rss:42", "rss:43", "rss:44"]
    assert changes[1]["sections"] == [{"text": "\0"}]
    assert run(body, "reconcile").documents[0]["body"]["root_ids"] == [
        row["root_id"] for row in changes
    ]
    with pytest.raises(ValueError, match=r"^rss_item_invalid$"):
        run(RSS.format(bad))
    with pytest.raises(ValueError, match=r"^no_readable_items$"):
        run(RSS.format(ITEM.replace("</script>", "")))
    with pytest.raises(ValueError, match=r"^no_readable_items$"):
        run(
            RSS.format(ITEM.replace("東京", "猫" * 2048)),
            limits=replace(testkit.DEFAULT_LIMITS, max_bytes=4096),
        )
    with pytest.raises(ValueError, match=r"^http_failure$"):
        run((403, b"", {}))


def test_unusable_dates_and_long_ids(feed):
    run, _, origin, _ = feed
    pub_date, updated = "Sun, 01 Mar 2026 10:00:00 GMT", "11:00:00+01:00"
    for body, expected in [
        (RSS.format(ITEM).replace(pub_date, "Sun, 01 Mar 2026 10:00:00 -0000"), True),
        (RSS.format(ITEM).replace(pub_date, "Sun, 01 Mar 2026 10:00:00 -0000 (UTC)"), True),
        (RSS.format(ITEM).replace(pub_date, "Sun, 01 Mar 2026 10:00:00 CET"), False),
        (RSS.format(ITEM).replace(pub_date, "Sun, 01 Mar 2026 10:00:00 CET (x -0000 (y))"), False),
        (RSS.format(ITEM).replace(pub_date, "Sun, 01 Mar 2026 10:00:00 -0000x"), False),
        (RSS.format(ITEM).replace(pub_date, "1. března 2026"), False),
        (ATOM.replace(updated, "11:00:00"), False),
        (ATOM.replace("2026-03-01T" + updated, "0001-01-01T" + updated.replace("11", "00")), False),
    ]:
        item = run(body).documents[0]["body"]["changes"][0]
        assert item["metadata"].get("updated_at") == ("2026-03-01T10:00:00Z" if expected else None)
    guids = ["ž" * 254, "ž" * 255, "4\n2"]
    digests = ["sha256:" + sha256(guid.encode()).hexdigest() for guid in guids]
    # The last one is an ID that a feed may use itself.
    body = RSS.format("".join(ITEM.replace(">42<", f">{g}<") for g in [*guids, digests[1]]))
    changes = run(body).documents[0]["body"]["changes"]
    expected = ["rss:" + guids[0], "rss-" + digests[1], "rss-" + digests[2], "rss:" + digests[1]]
    assert [item["root_id"] for item in changes] == expected
    short = ITEM.replace('<guid isPermaLink="false">42</guid>', "")
    for length in (4096, 4097):
        link = f"{origin}/".ljust(length, "a")
        [item] = run(RSS.format(short.replace("https://example.org/42", link))).documents[0][
            "body"
        ]["changes"]
        assert item["root_id"] == "rss-sha256:" + sha256(link.encode()).hexdigest()
        assert item["metadata"]["source_uri"] == (link if length == 4096 else origin + PATH)


def test_single_origin():
    for path in [
        "news",
        "//elsewhere/feed",
        "/\\elsewhere",
        "/feed#fragment",
        "/foo/%2e%2e/feed",
        "/feed\x00",
    ]:
        with pytest.raises(ConfigError, match="feed_path"):
            Scope.parse({"feed_path": path})
    for origin in ["https://user@example.org", "https://example.org/path", "https://example.org?x"]:
        with pytest.raises(ConfigError, match="api_endpoint"):
            Settings.parse({"api_endpoint": origin})


def test_public_revisions(feed):
    _, calls, origin, replies = feed

    def source(pages, known):
        replies[:] = [page.encode() for page in pages]
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            {
                "source_id": "news",
                "provider": "rss",
                "permissions": "sync",
                "settings": {"api_endpoint": origin},
                "scope": {"feed_path": PATH},
                "limits": asdict(testkit.DEFAULT_LIMITS),
            },
            revision_view=(
                lambda roots: {key: known[key] for key in roots},
                lambda: next(chunks, []),
            ),
        )

    original = RSS.format(ITEM)
    edited = original.replace("東京", "京都")
    empty = RSS.format("")
    views = [original, edited, empty, original[:-1], original.replace("</script>", "")]
    for published in (original, edited):
        [row] = next(source([published], {}).content(None)).changes.to_pylist()
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        known = {"rss:42": row["source_revision"]}
        for left, right in product(views, repeat=2):
            scan = source([left, right], known)
            if (left == published) != (right == published):
                with pytest.raises(ValueError, match="unstable_permissions"):
                    next(scan.permissions(None))
            else:
                [grant] = next(scan.permissions(None)).documents
                assert grant.root_id == "rss:42"
                assert grant.readers == (("usr:public:news",) if left == published else ())
                proof = f"fyrr:proof:v1:{row['source_revision']}:"
                assert grant.permission_revision.startswith(proof) == (left == published)
            assert not replies

        for page, users in [(published, ["public:news"]), (empty, [])]:
            members = next(source([page, page], known).members(None))
            assert [user.id for user in members.users] == users

    damaged = RSS.format("<item><guid>42</guid></item>" + ITEM.replace(">42<", ">43<"))
    known["rss:43"] = next(source([damaged], {}).content(None)).changes.to_pylist()[1][
        "source_revision"
    ]
    for _ in range(2):
        [batch] = source([damaged], known).content(None)
        [bad] = batch.changes.to_pylist()
        assert bad["root_id"] == "rss:42" and bad["sections"][0]["text"] == "\0"
    grants = next(source([damaged, damaged], known).permissions(None)).documents
    assert [grant.readers for grant in grants] == [(), ("usr:public:news",)]
    del known["rss:43"]
    missing = ATOM.replace("<id>urn:1</id>", "")
    content = source([missing], known).content(None)
    [row] = next(content).changes.to_pylist()
    assert (row["op"], row["root_id"]) == ("upsert", "rss:urn:2")
    with pytest.raises(ValueError, match=r"^rss_item_invalid$"):
        next(content)
    for method in ("listing", "permissions", "members"):
        with pytest.raises(ValueError, match=r"^rss_item_invalid$"):
            next(getattr(source([missing, missing], known), method)(None))
    [change] = next(source([empty, empty], known).content(None)).changes.to_pylist()
    assert (change["op"], change["root_id"]) == ("delete", "rss:42")
    assert all(call == (PATH, None, None) for call in calls)
