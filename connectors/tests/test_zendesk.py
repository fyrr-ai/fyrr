"""Help Center articles and Support tickets over HTTP through the installed provider."""

from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.zendesk.config import Scope, Settings

ARTICLE = {
    "id": 7,
    "section_id": 42,
    "locale": "en-us",
    "draft": False,
    "user_segment_id": None,
    "title": "Čas",
    "body": "<p>dé<b>jà</b> &amp; 東京</p><script>hidden</script><p>🦊</p>",
    "updated_at": "2026-03-01T10:00:00Z",
}

GONE = (404, {"error": "RecordNotFound", "description": "Not found"})


def page(*articles, more=False, cursor=None):
    return {"articles": articles, "meta": {"has_more": more, "after_cursor": cursor}}


@pytest.fixture
def zendesk(monkeypatch):
    # A worker may have credentials for the origin. The scan must stay anonymous.
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda url: ("user", "password"))
    monkeypatch.setenv("FYRR_ZENDESK_ACCESS_TOKEN", "test-bearer")
    replies: dict = {}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            calls.append((url.path, parse_qs(url.query)))
            pages = replies.get(self.headers.get("Authorization"))
            if not pages:
                return self.send_json(400, {})
            reply = pages.pop(0)
            self.send_json(*(reply if isinstance(reply, tuple) else (200, reply)))

    with Serving(Handler) as server:

        def run(kind, *pages, sections=(42,), tickets=None, token=False):
            replies["Bearer test-bearer" if tickets else None] = list(pages)
            settings: dict = {"api_endpoint": server.endpoint}
            if token:
                settings["access_token"] = {"env": "FYRR_ZENDESK_ACCESS_TOKEN"}
            if tickets is not None:
                scope = {"ticket_ids": tickets}
            elif sections == "*":
                scope = {"locale": "en-us", "sections": ["*"]}
            else:
                scope = {"locale": "en-us", "section_ids": list(sections)}
            return testkit.run_sync(
                "zendesk",
                kind,
                settings=settings,
                scope=scope,
                readers=["grp:support"],
                permissions="fixed",
            )

        yield run, calls, server.endpoint, replies


def synced(settings, scope, known):
    chunks = iter([list(known.items())])
    return runtime.open_connector(
        {
            "source_id": "desk",
            "provider": "zendesk",
            "permissions": "sync",
            "settings": settings,
            "scope": scope,
            "limits": asdict(testkit.DEFAULT_LIMITS),
        },
        revision_view=(lambda roots: known, lambda: next(chunks, [])),
    )


def test_public_articles(zendesk):
    run, calls, origin, _ = zendesk
    restricted = [
        {**ARTICLE, "id": 8, "draft": True},
        {**ARTICLE, "id": 9, "user_segment_id": 1},
        {**ARTICLE, "id": 10, "user_segment_ids": [5, 6]},
    ]
    second = {**ARTICLE, "section_id": 43, "id": 11, "user_segment_ids": []}
    del second["user_segment_id"]
    pages = [
        page(*restricted, more=True, cursor="a+/="),
        page(ARTICLE, cursor="end"),
        page(second | {"body": ""}, more=True, cursor="a+/="),
        page(),
    ]
    result = run("content", *pages, sections=(42, 43))
    first, other = result.documents[0]["body"]["changes"]
    assert first["root_id"] == "zendesk:article:en-us:7"
    assert first["sections"][0]["text"] == "Čas\n\ndéjà & 東京\n🦊"
    assert first["metadata"] == {
        "source_uri": f"{origin}/hc/en-us/articles/7",
        "source_type": "zendesk-article",
        "title": "Čas",
        "project": "42",
        "updated_at": ARTICLE["updated_at"],
        "labels": [],
    }
    assert other["root_id"] == "zendesk:article:en-us:11"
    assert other["sections"][0]["text"] == second["title"]
    assert first["readers"] == other["readers"] == ["grp:support"]
    assert calls == [
        (f"/api/v2/help_center/en-us/sections/{section}/articles.json", params)
        for section in (42, 43)
        for params in ({"page[size]": ["100"]}, {"page[size]": ["100"], "page[after]": ["a+/="]})
    ]

    calls.clear()
    start = page(ARTICLE, *restricted, more=True, cursor="a+/=")
    start["links"] = {"next": "https://other.invalid/articles"}
    title_only = page(second | {"body": None})
    result = run("content", start, title_only, sections="*", token=True)
    assert result.documents[0]["body"]["changes"] == [first, other]
    path = "/api/v2/help_center/en-us/articles"
    assert calls == [
        (path, {"page[size]": ["100"]}),
        (path, {"page[size]": ["100"], "page[after]": ["a+/="]}),
    ]

    listing = run("reconcile", title_only, title_only, sections="*").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [other["root_id"]]

    pages[1] = page({**ARTICLE, "user_segment_ids": [4]})
    listing = run("reconcile", *pages, *pages, sections=(42, 43)).documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [other["root_id"]]
    pages = [GONE, page(second)]
    listing = run("reconcile", *pages, *pages, sections=(42, 43)).documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [other["root_id"]]


def test_all_sections_changes(zendesk):
    _, _, origin, replies = zendesk
    settings = {"api_endpoint": origin}
    scope = {"locale": "en-us", "sections": ["*"]}
    replies[None] = [page(ARTICLE)]
    [original] = next(synced(settings, scope, {}).content(None)).changes.to_pylist()
    known = {original["root_id"]: original["source_revision"]}

    new = ARTICLE | {"id": 8, "section_id": 43}
    replies[None] = [page(ARTICLE, new)]
    [added] = next(synced(settings, scope, known).content(None)).changes.to_pylist()
    assert (added["op"], added["root_id"]) == ("upsert", "zendesk:article:en-us:8")
    assert added["project"] == "43"
    known[added["root_id"]] = added["source_revision"]

    # Neither a failed first walk nor a truncated confirmation can emit a delete.
    for pages, error in (
        ([GONE, GONE], "http_failure"),
        ([page(new, more=True, cursor="a"), GONE], "http_failure"),
        ([page(new), page(new, more=True)], "zendesk_pagination_invalid"),
        ([page(new | {"section_id": 0})], "zendesk_scope_mismatch"),
        ([page(new | {"locale": "fr"})], "zendesk_scope_mismatch"),
    ):
        replies[None] = pages
        with pytest.raises(ValueError, match=error):
            next(synced(settings, scope, known).content(None))

    replies[None] = [page(new), page(new)]
    [deleted] = next(synced(settings, scope, known).content(None)).changes.to_pylist()
    assert (deleted["op"], deleted["root_id"]) == ("delete", original["root_id"])
    assert not replies[None]


def test_anonymous_access(zendesk):
    _, _, origin, replies = zendesk
    settings = {"api_endpoint": origin, "access_token": {"env": "FYRR_ZENDESK_ACCESS_TOKEN"}}
    scope = {"locale": "en-us", "section_ids": [42]}
    replies[None] = [page(ARTICLE)]
    [row] = next(synced(settings, scope, {}).content(None)).changes.to_pylist()
    known = {row["root_id"]: row["source_revision"]}
    for pages, expected in (
        ([page(ARTICLE)], ("usr:public:desk",)),
        ([page(ARTICLE | {"body": "edited"})], ()),
        ([page(ARTICLE | {"user_segment_id": 1})], ()),
        ([page(ARTICLE, ARTICLE | {"draft": True})], ()),
        ([page(ARTICLE, more=True, cursor="a"), page() | {"errors": ["partial"]}], ()),
    ):
        replies[None] = pages * 2
        [grant] = next(synced(settings, scope, known).permissions(None)).documents
        assert grant.readers == expected
        assert not replies[None]
    # A deleted section leaves the grants of the others.
    replies[None] = [GONE, page(ARTICLE)] * 2
    both = scope | {"section_ids": [43, 42]}
    [grant] = next(synced(settings, both, known).permissions(None)).documents
    assert grant.readers == ("usr:public:desk",)
    replies[None] = [page(ARTICLE), page()]
    with pytest.raises(ValueError, match="unstable_permissions"):
        next(synced(settings, scope, known).permissions(None))


@pytest.mark.parametrize(
    ("pages", "reason"),
    [
        ([page({**ARTICLE, "section_id": 43})], "scope_mismatch"),
        ([page({**ARTICLE, "locale": "fr"})], "scope_mismatch"),
        ([page({**ARTICLE, "draft": 0})], "visibility_invalid"),
        (
            [page({k: v for k, v in ARTICLE.items() if k != "user_segment_id"})],
            "visibility_invalid",
        ),
        ([page({**ARTICLE, "user_segment_ids": None})], "visibility_invalid"),
        ([page({k: v for k, v in ARTICLE.items() if k != "body"})], "article_invalid"),
        ([page({**ARTICLE, "body": 123})], "article_invalid"),
        ([page(ARTICLE, more=0)], "pagination_invalid"),
        ([page(ARTICLE, more=True)], "pagination_invalid"),
        ([page(more=True, cursor="a"), page()], "pagination_invalid"),
        (
            [
                page(ARTICLE, more=True, cursor="a"),
                page({**ARTICLE, "id": 8}, more=True, cursor="a"),
                page(),
            ],
            "pagination_invalid",
        ),
        ([None], "pagination_invalid"),
        # Only Zendesk's own answer to the first request means that the section is gone.
        ([page(ARTICLE, more=True, cursor="a"), GONE], "http_failure"),
        ([(404, {"error": "InvalidEndpoint"})], "http_failure"),
        ([(404, b"No help desk")], "http_failure"),
        ([(403, GONE[1])], "http_failure"),
    ],
)
def test_incomplete_listing_fails(zendesk, pages, reason):
    run, _, _, _ = zendesk
    with pytest.raises(ValueError, match=f"^(zendesk_)?{reason}$"):
        run("reconcile", *pages, *pages)


def test_section_scope():
    for sections in ([42, 42], [0], []):
        with pytest.raises(ConfigError, match="section_ids"):
            Scope.parse({"locale": "en-us", "section_ids": sections})
    with pytest.raises(ConfigError, match="locale"):
        Scope.parse({"locale": "../fr", "section_ids": [42]})
    for invalid in ([], ["42"], ["*", "*"], [42], "*"):
        with pytest.raises(ConfigError, match="sections"):
            Scope.parse({"locale": "en-us", "sections": invalid})
    with pytest.raises(ConfigError, match="locale"):
        Scope.parse({"sections": ["*"]})
    with pytest.raises(ConfigError, match="section_ids"):
        Scope.parse({"locale": "en-us", "sections": ["*"], "section_ids": [42]})
    with pytest.raises(ConfigError, match="ticket_ids"):
        Scope.parse({"sections": ["*"], "ticket_ids": [42]})


TICKET = {
    "id": 42,
    "is_public": True,
    "subject": "Přístup",
    "description": "internal",
    "status": "open",
}
COMMENT = {"id": 7, "public": True, "plain_body": "東京 🦊"}


def test_public_comments(zendesk, monkeypatch):
    run, calls, origin, _ = zendesk
    tickets = {"tickets": [TICKET, {"id": 43, "is_public": False}]}
    private = {"id": 8, "public": False, "plain_body": "internal"}
    result = run(
        "content",
        tickets,
        {"comments": [private], "meta": {"has_more": True, "after_cursor": "a+b"}},
        {"comments": [COMMENT], "meta": {"has_more": False}},
        tickets=[42, 43],
        token=True,
    )
    issue, comment = result.documents[0]["body"]["changes"]
    assert issue["root_id"] == "zendesk:ticket:42"
    assert issue["sections"][0]["text"] == "Přístup"
    assert issue["metadata"]["source_uri"] == f"{origin}/agent/tickets/42"
    assert issue["metadata"]["status"] == "open"
    assert comment["root_id"] == "zendesk:ticket:42:comment:7"
    assert comment["sections"][0]["text"] == "Přístup\n\n東京 🦊"
    assert issue["readers"] == comment["readers"] == ["grp:support"]
    assert calls == [
        ("/api/v2/tickets/show_many", {"ids": ["42,43"]}),
        ("/api/v2/tickets/42/comments", {"page[size]": ["100"]}),
        ("/api/v2/tickets/42/comments", {"page[size]": ["100"], "page[after]": ["a+b"]}),
    ]
    for subject in (None, "", "  "):
        untitled = run(
            "content",
            {"tickets": [TICKET | {"subject": subject}]},
            {"comments": [private, COMMENT], "meta": {"has_more": False}},
            tickets=[42],
            token=True,
        )
        issue, comment = untitled.documents[0]["body"]["changes"]
        assert issue["sections"][0]["text"] == "Ticket #42"
        assert comment["sections"][0]["text"] == "Ticket #42\n\n東京 🦊"
    with monkeypatch.context() as patch:
        patch.setattr("fyrr_connectors.zendesk.connector.MAX_ENTRIES", 1)
        page = {"comments": [private, COMMENT], "meta": {"has_more": False}}
        with pytest.raises(ValueError, match="document_limit"):
            run("content", {"tickets": [TICKET]}, page, tickets=[42], token=True)
    removed = {"tickets": [{"id": 42, "status": "deleted"}]}
    assert (
        run("reconcile", removed, removed, tickets=[42], token=True).documents[0]["body"][
            "root_ids"
        ]
        == []
    )


@pytest.mark.parametrize(
    ("ticket", "comments", "error"),
    [
        ({"id": 43}, [COMMENT], "ticket"),
        ({"subject": False}, [COMMENT], "ticket"),
        ({"is_public": 1}, [COMMENT], "ticket"),
        ({}, [COMMENT | {"public": 1}], "comment"),
        ({}, [COMMENT | {"ticket_id": 43}], "comment"),
        ({}, [COMMENT, COMMENT | {"public": False}], "comment"),
        ({}, [COMMENT | {"public": False}], "visibility"),
    ],
)
def test_unsafe_ticket(zendesk, ticket, comments, error):
    run, _, _, _ = zendesk
    pages = [{"tickets": [TICKET | ticket]}, {"comments": comments, "meta": {"has_more": False}}]
    with pytest.raises(ValueError, match=f"^zendesk_{error}_invalid$"):
        run("reconcile", *pages, *pages, tickets=[42], token=True)


def test_ticket_configuration(zendesk, monkeypatch):
    run, calls, origin, _ = zendesk
    with pytest.raises(ConfigError, match="access_token"):
        run("content", tickets=[42])
    for scope in (
        {"ticket_ids": [42], "locale": "en-us"},
        {"section_ids": [42]},
        {"ticket_ids": [42, 42]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(scope)

    monkeypatch.setenv("FYRR_ZENDESK_ACCESS_TOKEN", " ")
    with pytest.raises(ValueError, match="zendesk_token_invalid"):
        run("content", tickets=[42], token=True)
    assert not calls
    settings = {"api_endpoint": origin, "access_token": {"env": "PRIMARY"}}
    alice = {"user_id": "alice", "access_token": {"env": "ALICE"}}
    for profile in (
        alice | {"user_id": "bob"},
        alice | {"access_token": {"env": "BOB"}},
        {"user_id": "bob", "access_token": {"env": "PRIMARY"}},
    ):
        with pytest.raises(ConfigError, match="profiles"):
            Settings.parse(settings | {"profiles": [alice, profile]})


def test_ticket_access(zendesk, monkeypatch):
    _, _, origin, replies = zendesk
    profiles = []
    for user in ("alice", "bob"):
        env = f"FYRR_TEST_{user.upper()}"
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "access_token": {"env": env}})
    settings = {
        "api_endpoint": origin,
        "access_token": {"env": "FYRR_ZENDESK_ACCESS_TOKEN"},
        "profiles": profiles,
    }
    scope = {"ticket_ids": [42]}
    tickets = {"tickets": [TICKET]}
    last = {"comments": [], "meta": {"has_more": False}}
    first = {"comments": [COMMENT], "meta": {"has_more": True, "after_cursor": "next"}}
    views = {
        "full": [tickets, first, last],
        "edited": [tickets, first | {"comments": [COMMENT | {"plain_body": "edited"}]}, last],
        "absent": [{"tickets": []}],
        "partial": [tickets, first, last | {"errors": ["partial"]}],
        "truncated": [tickets | {"count": 2}, first, last],
        "error": [tickets, first | {"comments": [COMMENT | {"partial": True}]}, last],
        "private": [tickets, first | {"comments": [COMMENT | {"public": False}]}, last],
    }
    primary = "Bearer test-bearer"
    published = {}
    for state in ("full", "edited"):
        replies[primary] = views[state].copy()
        rows = next(synced(settings, scope, {}).content(None)).changes.to_pylist()
        assert all(
            not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            for row in rows
        )
        published[state] = {row["root_id"]: row["source_revision"] for row in rows}

    ticket = "zendesk:ticket:42"
    comment = ticket + ":comment:7"
    # Model the ticket and reply separately. Only the reply changes on edit.
    for current, personal, indexed in product(("full", "edited", "absent"), views, published):
        replies[primary] = views[current] * 2
        replies["Bearer alice"] = views[personal] * 2
        replies["Bearer bob"] = views["full"] * 2
        known = published[indexed]
        grants = next(synced(settings, scope, known).permissions(None)).documents
        assert [grant.root_id for grant in grants] == [ticket, comment]
        for grant in grants:
            expected = tuple(
                f"usr:profile:desk:{user}"
                for user, state in (("alice", personal), ("bob", "full"))
                if state in published
                and current in published
                and (grant.root_id == ticket or state == current == indexed)
            )
            assert grant.readers == expected
            proof = f"fyrr:proof:v1:{known[grant.root_id]}:"
            assert grant.permission_revision.startswith(proof) == bool(expected)

    replies[primary] = views["full"] * 2
    replies["Bearer alice"] = views["partial"] * 2
    replies["Bearer bob"] = views["full"] * 2
    members = next(synced(settings, scope, known).members(None))
    assert [user.id for user in members.users] == ["profile:desk:bob"]
    replies[primary] = views["private"].copy()
    with pytest.raises(ValueError, match="zendesk_visibility_invalid"):
        next(synced(settings, scope, known).permissions(None))
    replies[primary] = views["partial"].copy()
    with pytest.raises(ValueError, match="zendesk_pagination_invalid"):
        next(synced(settings, scope, known).permissions(None))
