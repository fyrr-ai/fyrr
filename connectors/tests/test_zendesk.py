"""Help Center articles and Support tickets over HTTP through the installed provider."""

import json
from dataclasses import asdict, replace
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving, check_source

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


def synced(settings, scope, known, *, fixed=False, limits=testkit.DEFAULT_LIMITS):
    chunks = iter([list(known.items())])
    return runtime.open_connector(
        {
            "source_id": "desk",
            "provider": "zendesk",
            "permissions": "fixed" if fixed else "sync",
            "readers": ["grp:support"] if fixed else [],
            "settings": settings,
            "scope": scope,
            "limits": asdict(limits),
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

    scope = {"tickets": ["*"]}
    Scope.parse(scope | {"since_days": 365})
    for invalid in (
        {"since_days": 1, "ticket_ids": [42]},
        {"tickets": []},
        {"tickets": ["42"]},
        {"tickets": ["*", "*"]},
        scope | {"ticket_ids": [42]},
        scope | {"locale": "en-us", "sections": ["*"]},
        scope | {"section_ids": [42]},
        scope | {"locale": "en-us"},
        scope | {"since_days": 0},
        scope | {"since_days": True},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(invalid)
    settings = {"api_endpoint": origin, "access_token": {"env": "FYRR_ZENDESK_ACCESS_TOKEN"}}
    with pytest.raises(ConfigError, match="fixed"):
        synced(settings, scope, {})
    assert check_source("zendesk", settings, scope, "sync")["code"] == "source_config_invalid"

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


def export(after, *tickets, end=True):
    return {"tickets": tickets, "after_cursor": after, "end_of_stream": end}


def comments(*items):
    return {"comments": items, "meta": {"has_more": False}}


def edited_comments(body):
    return comments(COMMENT | {"public": False}, {"id": 8, "public": True, "plain_body": body})


@pytest.mark.parametrize("refresh", [False, True], ids=["export", "refresh"])
@pytest.mark.parametrize(
    ("subject", "pages", "limits"),
    [
        pytest.param("A\ud83e", [edited_comments("東京\ud83e")], {}, id="surrogate"),
        pytest.param("A", [edited_comments("B\0")], {}, id="nul-reply"),
        pytest.param("A\0", [], {}, id="nul-subject"),
        pytest.param("A", [edited_comments("🦊" * 8)], {"document_max_bytes": 32}, id="document"),
        pytest.param("A", [edited_comments("B" * 4096)], {"max_bytes": 4096}, id="batch"),
        pytest.param(
            "A",
            [edited_comments("B" * 4096)],
            {"change_max_bytes": 4096, "record_bytes": 64},
            id="prepare",
        ),
        pytest.param("A", [comments(COMMENT | {"html_body": "x" * 8192})] * 7, {}, id="response"),
    ],
)
def test_ticket_export_removals(zendesk, monkeypatch, refresh, subject, pages, limits):
    _, calls, origin, replies = zendesk
    settings = {"api_endpoint": origin, "access_token": {"env": "FYRR_ZENDESK_ACCESS_TOKEN"}}
    token = "Bearer test-bearer"
    now = 1_800_000_000
    monkeypatch.setattr("fyrr_connectors.zendesk.connector.time", lambda: now)
    monkeypatch.setattr("fyrr_connectors._http.MAX_RESPONSE", 8192)

    def read(cursor, known, *pages):
        replies[token] = list(pages)
        bounds = replace(testkit.DEFAULT_LIMITS, **limits)
        source = synced(settings, {"tickets": ["*"]}, known, fixed=True, limits=bounds)
        [batch] = source.content(cursor)
        assert not replies[token]
        return batch

    tickets = [TICKET | {"id": i} for i in (42, 43, 44)]
    old = comments(COMMENT)
    first = read(None, {}, export("a", *tickets), old, old, old)
    known = {r["root_id"]: r["source_revision"] for r in first.changes.to_pylist()}
    tickets[0] = TICKET | {"subject": subject}
    tickets[1] = {"id": 43, "status": "deleted"}
    updates = [export("b", *tickets)]
    if refresh:
        now += 900
        updates = [export("a"), {"tickets": tickets}]
    changed = read(first.cursor, known, *updates, *pages, edited_comments("Answer"))
    if len(pages) > 1:
        assert calls[-2][1] == {"page[size]": ["1"]}
    after, _, marker = json.loads(changed.cursor.split(":", 1)[1])
    assert (after, marker) == (("a", 44) if refresh else ("b", 0))
    unusual, deleted, edited = changed.changes.to_pylist()
    assert unusual["root_id"] == "zendesk:ticket:42"
    if "\ud83e" in subject:
        assert unusual["title"] == "A?"
        assert [s["text"] for s in unusual["sections"]] == ["A?", "東京?"]
    else:
        assert unusual["op"] == "delete"
    assert (deleted["op"], deleted["root_id"]) == ("delete", "zendesk:ticket:43")
    assert (edited["op"], edited["root_id"]) == ("upsert", "zendesk:ticket:44")
    assert [s["text"] for s in edited["sections"]] == ["Přístup", "Answer"]


@pytest.mark.parametrize("refresh", [False, True], ids=["export", "refresh"])
def test_oversized_ticket_pages(zendesk, monkeypatch, refresh):
    _, calls, origin, replies = zendesk
    settings = {"api_endpoint": origin, "access_token": {"env": "FYRR_ZENDESK_ACCESS_TOKEN"}}
    monkeypatch.setattr("fyrr_connectors._http.MAX_RESPONSE", 1024)
    now = 1_800_000_000
    monkeypatch.setattr("fyrr_connectors.zendesk.connector.time", lambda: now)
    known = {}

    def read(cursor, *pages):
        calls.clear()
        replies["Bearer test-bearer"] = list(pages)
        [batch] = synced(settings, {"tickets": ["*"]}, known, fixed=True).content(cursor)
        return batch

    other = TICKET | {"id": 43}
    first = read(None, export("a", TICKET, other), comments(COMMENT), comments(COMMENT))
    known.update((r["root_id"], r["source_revision"]) for r in first.changes.to_pylist())
    large = TICKET | {"description": "x" * 1024}
    if refresh:
        now += 900
        big = {"tickets": [large, other]}
        with pytest.raises(ValueError, match="response_limit"):
            read(first.cursor, export("a"), big, {"tickets": [large]})
        pages = [export("a"), big, {"tickets": []}, {"tickets": []}, {"tickets": [other]}]
    else:
        big = export("b", large)
        with pytest.raises(ValueError, match="response_limit"):
            read(first.cursor, *[big] * 10)
        assert calls[-1][1]["per_page"] == ["1"]
        pages = [big, export("b", {"id": 42, "status": "deleted"}, other)]
    changed = read(first.cursor, *pages, edited_comments("Answer"))
    if refresh:
        assert [q["ids"] for _, q in calls[1:-1]] == [["42,43"], ["42"], ["42"], ["43"]]
    else:
        assert calls[1][1] == {**calls[0][1], "cursor": ["a"], "per_page": ["500"]}
    after, _, marker = json.loads(changed.cursor.split(":", 1)[1])
    assert (after, marker) == (("a", 43) if refresh else ("b", 0))
    deleted, edited = changed.changes.to_pylist()
    assert (deleted["op"], deleted["root_id"]) == ("delete", "zendesk:ticket:42")
    assert [s["text"] for s in edited["sections"]] == ["Přístup", "Answer"]


@pytest.mark.parametrize("path", ["export", "refresh", "unordered"])
def test_ticket_request_budget(zendesk, monkeypatch, path):
    _, calls, origin, replies = zendesk
    settings = {"api_endpoint": origin, "access_token": {"env": "FYRR_ZENDESK_ACCESS_TOKEN"}}
    now = 1_800_000_000
    monkeypatch.setattr("fyrr_connectors.zendesk.connector.time", lambda: now)
    monkeypatch.setattr("fyrr_connectors.zendesk.connector._REFRESH_SIZE", 2)
    refresh = path != "export"
    budget = 5 if refresh else 4
    monkeypatch.setattr("fyrr_connectors._http.MAX_PAGES", budget)
    known = {}

    def read(cursor, *pages):
        calls.clear()
        replies["Bearer test-bearer"] = list(pages)
        batches = list(synced(settings, {"tickets": ["*"]}, known, fixed=True).content(cursor))
        assert len(calls) == len(pages) <= budget
        rows = [r for batch in batches for r in batch.changes.to_pylist()]
        known.update((r["root_id"], r["source_revision"]) for r in rows if r["op"] == "upsert")
        return batches[-1].cursor if batches else cursor, rows

    other = TICKET | {"id": 43}
    start, _ = read(None, export("a", TICKET, other), comments(COMMENT), comments(COMMENT))
    private = COMMENT | {"public": False}
    more = {"comments": [private], "meta": {"has_more": True, "after_cursor": "more"}}
    edit = comments(COMMENT | {"id": 8, "plain_body": "Updated"})
    hidden = comments(private | {"id": 8})
    pages = [export("b", TICKET, other)]
    if refresh:
        now += 900
        tickets = [other, TICKET] if path == "unordered" else [TICKET, other]
        pages = [export("a"), {"tickets": tickets}]
    saved, [changed] = read(start, *pages, more, edit, more)
    if path == "unordered":
        # Ticket 43 was complete but 42 was not. Advancing past 43 would skip 42.
        assert changed["root_id"] == "zendesk:ticket:43"
        saved, [changed] = read(
            saved, export("a"), {"tickets": [TICKET]}, more, edit, {"tickets": [other]}
        )
        assert calls[1][1] == {"ids": ["42"]}
    assert saved != start and changed["root_id"] == "zendesk:ticket:42"
    if refresh:
        done, rows = read(saved, export("a"), {"tickets": [other]}, more, hidden)
        assert calls[1][1] == {"ids": ["43"]}
    else:
        saved, rows = read(saved, export("half", TICKET, end=False), more, edit)
        assert not rows and calls[0][1]["cursor"] == ["a"] and calls[0][1]["per_page"] == ["1"]
        done, rows = read(saved, export("b", other), more, hidden)
        assert calls[0][1]["cursor"] == ["half"]
    assert [(r["op"], r["root_id"]) for r in rows] == [("delete", "zendesk:ticket:43")]
    assert read(done, export("a" if refresh else "b")) == (done, [])


def test_ticket_export(zendesk, monkeypatch):
    _, calls, origin, replies = zendesk
    settings = {"api_endpoint": origin, "access_token": {"env": "FYRR_ZENDESK_ACCESS_TOKEN"}}
    scope = {"tickets": ["*"], "since_days": 30}
    known = {}
    now = 1_800_000_000
    token = "Bearer test-bearer"
    path = "/api/v2/incremental/tickets/cursor"

    def read(cursor, *pages):
        calls.clear()
        replies[token] = list(pages)
        return synced(settings, scope, known, fixed=True).content(cursor)

    closed = TICKET | {"id": 43, "status": "closed"}
    archived = closed | {"id": 44, "archived": True}
    private = COMMENT | {"public": False, "plain_body": "internal"}
    reply = {
        "id": 8,
        "public": True,
        "plain_body": "Answer",
        "attachments": [{"file_name": "secret"}],
    }
    for status in (401, 403):
        with pytest.raises(ValueError, match="http_failure"):
            next(read(None, (status, {})))
    monkeypatch.setattr("fyrr_connectors.zendesk.connector.time", lambda: now)
    monkeypatch.setattr("fyrr_connectors._http.MAX_RESPONSE", 4096)
    notes = [private | {"id": i} for i in range(9, 108)]
    stream = read(
        None,
        export("large", TICKET | {"description": "x" * 4096}),
        export("a+/=", TICKET, end=False),
        {"comments": [COMMENT], "meta": {"has_more": True, "after_cursor": "more"}},
        comments(*notes, reply),
        {"comments": notes[:50], "meta": {"has_more": True, "after_cursor": "next"}},
        comments(*notes[50:], reply),
        (403, {}),
    )
    first = next(stream)
    assert [query for _, query in calls[-2:]] == [
        {"page[size]": ["50"], "page[after]": [cursor]} for cursor in ("more", "next")
    ]
    [opened] = first.changes.to_pylist()
    assert opened["root_id"] == "zendesk:ticket:42"
    assert [s["text"] for s in opened["sections"]] == ["Přístup", "東京 🦊", "Answer"]
    assert "secret" not in str(opened) and "internal" not in str(opened)
    known[opened["root_id"]] = opened["source_revision"]
    with pytest.raises(ValueError, match="http_failure"):
        next(stream)
    assert calls[0] == (
        path,
        {"support_type_scope": ["all"], "start_time": [str(now - 30 * 86400)]},
    )
    assert calls[1] == (path, {**calls[0][1], "per_page": ["500"]})
    assert calls[-1] == (
        path,
        {"support_type_scope": ["all"], "cursor": ["a+/="], "per_page": ["500"]},
    )

    for broken in (
        export("a+/=", closed, end=False),
        export("b", closed, end=1),
        export("", closed),
        export("b", closed) | {"partial": True},
        export("b", closed, closed),
    ):
        with pytest.raises(ValueError, match="invalid"):
            next(read(first.cursor, broken))
    [last] = read(
        first.cursor,
        export("b", closed, archived, {"id": 45, "is_public": False}),
        comments(COMMENT, reply),
        comments(COMMENT),
    )
    assert calls[0] == (path, {"support_type_scope": ["all"], "cursor": ["a+/="]})
    assert len(calls) == 3
    rows = last.changes.to_pylist()
    assert [(r["root_id"], r["status"]) for r in rows] == [
        ("zendesk:ticket:43", "closed"),
        ("zendesk:ticket:44", "closed"),
    ]
    known.update((r["root_id"], r["source_revision"]) for r in rows)
    assert not list(read(last.cursor, export("b")))
    assert calls == [(path, {"support_type_scope": ["all"], "cursor": ["b"]})]

    [changed] = read(
        last.cursor, export("c", TICKET, {"id": 44, "status": "deleted"}), comments(private, reply)
    )
    updated, deleted = changed.changes.to_pylist()
    assert updated["source_revision"] != opened["source_revision"]
    assert [s["text"] for s in updated["sections"]] == ["Přístup", "Answer"]
    assert (deleted["op"], deleted["root_id"]) == ("delete", "zendesk:ticket:44")
    known[updated["root_id"]] = updated["source_revision"]
    del known[deleted["root_id"]]

    # Zendesk did not repeat either ticket after the last reply went private or was redacted.
    monkeypatch.setattr("fyrr_connectors.zendesk.connector._REFRESH_SIZE", 1)
    now += 900
    [sweep] = read(changed.cursor, export("c"), {"tickets": [TICKET]}, comments(private))
    [removed] = sweep.changes.to_pylist()
    assert (removed["op"], removed["root_id"]) == ("delete", opened["root_id"])
    assert not list(read(sweep.cursor, export("c")))
    assert calls == [(path, {"support_type_scope": ["all"], "cursor": ["c"]})]
    now += 900
    [sweep] = read(
        sweep.cursor,
        export("c"),
        {"tickets": [closed]},
        comments(COMMENT | {"plain_body": "redacted"}),
    )
    assert calls[1] == ("/api/v2/tickets/show_many", {"ids": ["43"]})
    [edited] = sweep.changes.to_pylist()
    assert [s["text"] for s in edited["sections"]] == ["Přístup", "redacted"]
    del known[removed["root_id"]]
    known[edited["root_id"]] = edited["source_revision"]

    # Reserve enough requests for the next export page. A scope change starts over,
    # retaining the earlier layout until the last page has been processed.
    del scope["since_days"]
    with monkeypatch.context() as patch:
        patch.setattr("fyrr_connectors._http.MAX_PAGES", 2)
        [partial] = read(sweep.cursor, export("d", closed, end=False), comments(COMMENT))
    assert calls[0] == (path, {"support_type_scope": ["all"], "start_time": ["0"]})
    [saved] = partial.changes.to_pylist()
    known[saved["root_id"]] = saved["source_revision"]
    known["zendesk:ticket:43:comment:7"] = "old layout"
    known["zendesk:ticket:42"] = "old scope"
    [complete] = read(partial.cursor, export("e"))
    assert calls == [(path, {"support_type_scope": ["all"], "cursor": ["d"]})]
    assert {r["root_id"] for r in complete.changes.to_pylist() if r["op"] == "delete"} == {
        "zendesk:ticket:42",
        "zendesk:ticket:43:comment:7",
    }
