"""Knowledge and incident table scans through provider discovery, HTTP and Arrow."""

from dataclasses import asdict
from datetime import UTC, datetime
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from snapshot_cases import SMALL_GROUP, oversized

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.servicenow.config import Scope

BASE = "a" * 32
ARTICLE = {
    "sys_id": "b" * 32,
    "kb_knowledge_base": BASE,
    "active": "true",
    "workflow_state": "published",
    "valid_to": "2100-01-01",
    "short_description": "Přístup",
    "text": "<p>dé<b>jà</b> &amp; 東京</p><script>hidden</script><p>🦊</p>",
}
FULL = [{**ARTICLE, "sys_id": f"{i:032x}"} for i in range(1, 101)]


def page(rows, total):
    return {"result": rows}, {"X-Total-Count": str(total)}


@pytest.fixture
def servicenow(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_SERVICENOW", "test-token")
    responses: list[tuple] = []
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            calls.append(parse_qs(url.query))
            query = calls[-1]["sysparm_query"][0]
            table = "kb_knowledge"
            if query.startswith("sys_idIN"):
                table = "incident"
            elif query.startswith("element_id="):
                table = "sys_journal_field"
            if (
                url.path != f"/api/now/table/{table}"
                or self.headers.get("Authorization") != "Bearer test-token"
                or self.headers.get("Accept") != "application/json"
                or not responses
            ):
                return self.send_json(400, {})
            response = responses.pop(0)
            if isinstance(response, int):
                return self.send_json(response, {})
            self.send_json(200, *response)

    with Serving(Handler) as server:

        def run(kind, *pages, incidents=()):
            responses[:] = pages
            return testkit.run_sync(
                "servicenow",
                kind,
                settings={
                    "api_endpoint": server.endpoint,
                    "access_token": {"env": "FYRR_TEST_SERVICENOW"},
                },
                scope={"incident_ids": list(incidents)}
                if incidents
                else {"knowledge_base_id": BASE},
                limits=SMALL_GROUP,
                readers=["grp:support"],
            )

        yield run, calls, server.endpoint


def test_published_articles(servicenow):
    run, calls, origin = servicenow
    start = datetime.now(UTC).date()
    # The second count covers only the rows after the first page. One of them joined since.
    joined = {**ARTICLE, "sys_id": "a" * 32}
    result = run("content", page(FULL, 101), page([joined, ARTICLE], 2))
    rows = result.documents[0]["body"]["changes"]
    assert [row["root_id"] for row in rows] == [
        f"servicenow:{a['sys_id']}" for a in [*FULL, joined, ARTICLE]
    ]
    assert rows[-1]["readers"] == ["grp:support"]
    assert rows[-1]["sections"][0]["text"] == "Přístup\n\ndéjà & 東京\n🦊"
    assert rows[-1]["metadata"] == {
        "source_uri": f"{origin}/kb_view.do?sys_kb_id={ARTICLE['sys_id']}",
        "source_type": "servicenow-article",
        "project": BASE,
        "title": "Přístup",
        "status": "published",
        "labels": [],
    }
    assert [call["sysparm_query"] for call in calls] in [
        [
            [
                f"kb_knowledge_base={BASE}^active=true^workflow_state=published"
                f"^valid_to>={day}{after}^ORDERBYsys_id"
            ]
            for after in ("", f"^sys_id>{FULL[-1]['sys_id']}")
        ]
        for day in (start, datetime.now(UTC).date())
    ]
    for call in calls:
        assert "sysparm_offset" not in call
        assert call["sysparm_limit"] == ["100"]
        assert set(call["sysparm_fields"][0].split(",")) == ARTICLE.keys()
        assert call["sysparm_exclude_reference_link"] == ["true"]
        assert call["sysparm_suppress_pagination_header"] == ["true"]
    listing = run("reconcile", page([], 0), page([], 0)).documents[0]["body"]
    assert listing["complete"] and listing["root_ids"] == []


@pytest.mark.parametrize(
    ("pages", "reason"),
    [
        ([page([{**ARTICLE, "kb_knowledge_base": "c" * 32}], 1)], "visibility"),
        ([page([{**ARTICLE, "active": "false"}], 1)], "visibility"),
        ([page([{**ARTICLE, "workflow_state": "draft"}], 1)], "visibility"),
        ([page([{k: v for k, v in ARTICLE.items() if k != "workflow_state"}], 1)], "visibility"),
        ([page([{**ARTICLE, "valid_to": "2000-01-01"}], 1)], "visibility"),
        ([page([{**ARTICLE, "valid_to": "2099-02-29"}], 1)], "visibility"),
        ([page([{**ARTICLE, "sys_id": "bad&id"}], 1)], "article"),
        ([page([{**ARTICLE, "text": None}], 1)], "article"),
        ([({"result": []}, {})], "pagination"),
        (
            [({"result": []}, {"X-Total-Count": "0", "Link": '<https://bad.invalid/>;rel="next"'})],
            "pagination",
        ),
        ([page([], "1.5")], "pagination"),
        ([({"result": [], "partial": True}, {"X-Total-Count": "0"})], "pagination"),
        ([page([{**ARTICLE, "errors": ["partial"]}], 1)], "pagination"),
        ([page([ARTICLE], 2)], "pagination"),
        ([page([ARTICLE], 0)], "pagination"),
        ([page(FULL, 101), page([ARTICLE], 2)], "pagination"),
        ([page(FULL, 101), page([FULL[0]], 1)], "pagination"),
        ([page(FULL, 102), page([ARTICLE], 1)], "pagination"),
        ([page(FULL, 101), page([], 0)], "pagination"),
    ],
)
def test_incomplete_listing_fails(servicenow, pages, reason):
    run, _, _ = servicenow
    with pytest.raises(ValueError, match=f"^servicenow_{reason}_invalid$"):
        run("reconcile", *pages, *pages)


def test_unreadable_article(servicenow):
    run, _, _ = servicenow
    for status in (401, 403, 429):
        with pytest.raises(ValueError, match=r"^(http_failure|rate_header_invalid)$"):
            run("content", status)
    for body in (None, "<script>"):
        bad = dict(FULL[1], text=body)
        data = page([FULL[0], bad, FULL[2]], 3)
        rows = run("content", data).documents[0]["body"]["changes"]
        assert [r["sections"][0]["text"] == "\0" for r in rows] == [False, True, False]
        listing = run("reconcile", data, data).documents[0]["body"]
        assert listing["root_ids"] == [r["root_id"] for r in rows]
        with pytest.raises(ValueError, match=r"^servicenow_article_invalid$"):
            run("content", page([bad], 1))


@oversized
def test_all_quarantined(servicenow, body):
    run, _, _ = servicenow
    data = page([dict(FULL[0], text=body), dict(FULL[1], text=None)], 2)
    for kind in ("content", "reconcile"):
        with pytest.raises(ValueError, match="servicenow_article_invalid"):
            run(kind, data, data)


def test_knowledge_base_scope():
    for value in ("", "b" * 31, "z" * 32, BASE + "^ORactive=false", BASE + "\n"):
        with pytest.raises(ConfigError, match="knowledge_base_id"):
            Scope.parse({"knowledge_base_id": value})


INCIDENT = {
    "sys_id": BASE,
    "number": "INC001",
    "short_description": "Výpadek",
    "description": "東京",
    "state": "2",
    "comments": "never index this field",
}
COMMENT = {
    "name": "incident",
    "sys_id": "c" * 32,
    "element_id": BASE,
    "element": "comments",
    "value": "Opraveno 🦊",
}


def test_incident_comments(servicenow):
    run, calls, origin = servicenow
    first = page([{**INCIDENT, "work_notes": "internal"}], 1)
    result = run(
        "content", first, page([{**COMMENT, "sys_created_by": "internal"}], 1), incidents=(BASE,)
    )
    assert "internal" not in str(result.documents) and "never index" not in str(result.documents)
    issue, comment = result.documents[0]["body"]["changes"]
    assert issue["root_id"] == f"servicenow:incident:{BASE}"
    assert issue["sections"][0]["text"] == "INC001 Výpadek\n\n東京"
    assert issue["metadata"]["status"] == "2"
    assert comment["root_id"] == f"servicenow:comment:{COMMENT['sys_id']}"
    assert comment["sections"][0]["text"] == "INC001 comment\n\nOpraveno 🦊"
    for row in (issue, comment):
        assert row["metadata"]["source_uri"] == f"{origin}/incident.do?sys_id={BASE}"
        assert row["readers"] == ["grp:support"]
    assert [call["sysparm_query"] for call in calls] == [
        [f"sys_idIN{BASE}^ORDERBYsys_id"],
        [f"element_id={BASE}^name=incident^element=comments^ORDERBYsys_id"],
    ]
    for call, entry in zip(calls, (INCIDENT, COMMENT), strict=True):
        assert set(call["sysparm_fields"][0].split(",")) == entry.keys()
    malformed = page([{**COMMENT, "value": None}], 1)
    rows = run("content", first, malformed, incidents=(BASE,)).documents[0]["body"]["changes"]
    assert rows[1]["root_id"] == comment["root_id"] and rows[1]["sections"][0]["text"] == "\0"
    pages = [first, page([], 0)]
    listing = run("reconcile", *pages, *pages, incidents=(BASE,)).documents[0]["body"]
    assert listing["complete"] and listing["root_ids"] == [issue["root_id"]]


@oversized
def test_oversized_incident_comments(servicenow, body):
    run, calls, _ = servicenow
    bad = dict(INCIDENT, description=body)
    good = dict(INCIDENT, sys_id="1" * 32)
    journal = page([COMMENT], 1)
    result = run(
        "content",
        page([good, bad], 2),
        page([], 0),
        journal,
        incidents=(good["sys_id"], BASE),
    )
    assert "value" not in calls[-1]["sysparm_fields"][0].split(",")
    rows = [row for batch in result.documents for row in batch["body"]["changes"]]
    assert [row["sections"][0]["text"] == "\0" for row in rows] == [False, True, True]
    assert rows[-1]["root_id"] == f"servicenow:comment:{COMMENT['sys_id']}"
    with pytest.raises(ValueError, match="servicenow_incident_invalid"):
        run("content", page([bad], 1), journal, incidents=(BASE,))


@pytest.mark.parametrize(
    ("incident", "comment", "error"),
    [
        ({"sys_id": "d" * 32}, {}, "incident"),
        ({}, {"element_id": "d" * 32}, "comment"),
        ({"comments": None}, {}, "incident"),
        ({}, {"name": "problem"}, "comment"),
        ({}, {"element": "work_notes"}, "comment"),
    ],
)
def test_incident_scope_mismatch(servicenow, incident, comment, error):
    run, _, _ = servicenow
    pages = [page([INCIDENT | incident], 1), page([COMMENT | comment], 1)]
    with pytest.raises(ValueError, match=f"^servicenow_{error}_invalid$"):
        run("reconcile", *pages, *pages, incidents=(BASE,))


def test_select_incidents_or_knowledge():
    invalid: dict
    for invalid in (
        {},
        {"knowledge_base_id": BASE, "incident_ids": [BASE]},
        {"incident_ids": []},
        {"incident_ids": [BASE, BASE]},
        {"incident_ids": [BASE + "^ORactive=true"]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(invalid)


@pytest.fixture
def delegated(monkeypatch):
    users = {"primary": "0" * 32, "alice": "1" * 32, "bob": "2" * 32}
    calls = []
    views = {}
    profiles = []
    for user, key in users.items():
        env = f"FYRR_TEST_{user.upper()}"
        monkeypatch.setenv(env, user)
        if user != "primary":
            profiles.append({"user_id": key, "access_token": {"env": env}})
        views[user] = {
            "sys_user": page([{"sys_id": key, "active": "true"}], 1),
            "incident": page([INCIDENT], 1),
            "sys_journal_field": page([COMMENT], 1),
            "kb_knowledge": page([ARTICLE], 1),
            ARTICLE["sys_id"]: (
                {
                    "result": {
                        "sys_id": ARTICLE["sys_id"],
                        "short_description": ARTICLE["short_description"],
                        "content": ARTICLE["text"],
                    }
                },
                {},
            ),
        }

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            user = self.headers["Authorization"].removeprefix("Bearer ")
            path = url.path.split("/")[-1]
            calls.append((user, path))
            if "^sys_id>" in parse_qs(url.query).get("sysparm_query", [""])[0]:
                calls.append((user, "unexpected page"))
            if path == "sys_user":
                assert parse_qs(url.query)["sysparm_query"] == [
                    "sys_id=javascript:gs.getUserID()^active=true^ORDERBYsys_id"
                ]
            if path == ARTICLE["sys_id"]:
                assert url.path == f"/api/sn_km_api/knowledge/articles/{path}"
            if user not in views or path not in views[user]:
                return self.send_json(403, {})
            self.send_json(200, *views[user][path])

    with Serving(Handler) as server:
        source = {
            "source_id": "support",
            "provider": "servicenow",
            "permissions": "sync",
            "settings": {
                "api_endpoint": server.endpoint,
                "profiles": profiles,
                "access_token": {"env": "FYRR_TEST_PRIMARY"},
            },
            "scope": {"incident_ids": [BASE]},
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }

        def scan(known):
            chunks = iter([list(known.items())])
            return runtime.open_connector(
                source, revision_view=(lambda roots: known, lambda: next(chunks, []))
            )

        yield scan, source, views, calls


def test_personal_incidents(delegated):
    scan, source, views, calls = delegated
    issue, comment = f"servicenow:incident:{BASE}", f"servicenow:comment:{COMMENT['sys_id']}"
    pages = {
        "full": {},
        "redacted": {"incident": page([{**INCIDENT, "description": "short"}], 1)},
        "changed": {"sys_journal_field": page([{**COMMENT, "value": "changed"}], 1)},
        "absent": {"incident": page([], 0)},
        "partial": {"sys_journal_field": page([COMMENT], 2)},
        "hidden": {"incident": page([{k: v for k, v in INCIDENT.items() if k != "comments"}], 1)},
        "internal": {"sys_journal_field": page([{**COMMENT, "element": "work_notes"}], 1)},
    }
    # Model the two rendered documents independently of the connector's revision hashes.
    visible = {
        "full": {issue: "full", comment: "original"},
        "redacted": {issue: "short", comment: "original"},
        "changed": {issue: "full", comment: "changed"},
        "absent": {},
        "partial": {},
        "hidden": {},
        "internal": {},
    }
    primary, alice = views["primary"], views["alice"]
    published = {}
    for state in ("full", "redacted", "changed"):
        views["primary"] = primary | pages[state]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        published[state] = {r["root_id"]: r["source_revision"] for r in rows}
    assert {user for user, _ in calls} == {"primary"}
    for current, personal, indexed in product((*published, "absent"), pages, published):
        views["primary"], views["alice"] = primary | pages[current], alice | pages[personal]
        revisions = published[indexed]
        grants = next(scan(revisions).permissions(None)).documents
        assert [grant.root_id for grant in grants] == [comment, issue]
        for grant in grants:
            root = grant.root_id
            expected = tuple(
                f"usr:profile:support:{user_id}"
                for user_id, state in (("1" * 32, personal), ("2" * 32, "full"))
                if visible[state].get(root) == visible[current].get(root) == visible[indexed][root]
            )
            assert grant.readers == expected
            proof = f"fyrr:proof:v1:{revisions[root]}:"
            assert grant.permission_revision.startswith(proof) == bool(expected)

    assert ("alice", "unexpected page") not in calls
    known = published["full"]
    views["primary"] = primary | pages["partial"]
    with pytest.raises(ValueError, match="servicenow_pagination_invalid"):
        next(scan(known).permissions(None))
    views["primary"] = primary
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:support:" + "2" * 32]
    source["settings"]["profiles"].clear()
    assert all(not g.readers for g in next(scan(known).permissions(None)).documents)
    views["primary"] = primary | pages["absent"]
    deleted = next(scan(known).content(None)).changes.to_pylist()
    assert {r["root_id"] for r in deleted if r["op"] == "delete"} == {comment, issue}


def test_knowledge_criteria(delegated):
    scan, source, views, calls = delegated
    source["scope"] = {"knowledge_base_id": BASE}
    [row] = next(scan({}).content(None)).changes.to_pylist()
    known = {row["root_id"]: row["source_revision"]}
    key = ARTICLE["sys_id"]
    result = views["alice"][key][0]["result"]
    alice, bob = ("usr:profile:support:" + digit * 32 for digit in "12")

    def readers():
        [grant] = next(scan(known).permissions(None)).documents
        return grant.readers

    assert readers() == (alice, bob)
    assert ("primary", key) not in calls
    for change in (
        {"sys_id": BASE},
        {"short_description": "other"},
        {"content": "short"},
        {"partial": True},
    ):
        views["alice"][key] = ({"result": result | change}, {})
        assert readers() == (bob,)
    del views["alice"][key]
    assert readers() == (bob,)
    views["alice"][key] = views["bob"][key]
    # The Knowledge API returns 403 for one more article. The first is still proved.
    views["alice"]["kb_knowledge"] = page([FULL[0], ARTICLE], 2)
    assert readers() == (alice, bob)
    views["alice"]["kb_knowledge"] = page([{**ARTICLE, "text": "short"}], 1)
    assert readers() == (bob,)


def test_profile_bindings(delegated, monkeypatch):
    scan, source, views, calls = delegated
    settings = source["settings"]
    alice, bob = settings["profiles"]
    for account in (settings, bob):
        with monkeypatch.context() as patch:
            patch.setitem(alice, "access_token", account["access_token"])
            with pytest.raises(ConfigError, match="dedicated token"):
                scan({})
    for value in (bob["user_id"], "alice", alice["user_id"] + "\n"):
        with monkeypatch.context() as patch:
            patch.setitem(alice, "user_id", value)
            with pytest.raises(ConfigError):
                scan({})
    for token in ("primary ", "bob\t"):
        monkeypatch.setenv("FYRR_TEST_ALICE", token)
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan({}).permissions(None))
    assert not calls
    monkeypatch.setenv("FYRR_TEST_ALICE", "alice")
    rows = next(scan({}).content(None)).changes.to_pylist()
    known = {r["root_id"]: r["source_revision"] for r in rows}
    for identity in (
        views["primary"]["sys_user"],
        views["bob"]["sys_user"],
        page([{"sys_id": alice["user_id"], "active": "false"}], 1),
        page([], 0),
    ):
        views["alice"]["sys_user"] = identity
        grants = next(scan(known).permissions(None)).documents
        assert all(g.readers == ("usr:profile:support:" + "2" * 32,) for g in grants)
    views["primary"]["sys_user"] = views["bob"]["sys_user"]
    with pytest.raises(ValueError, match="servicenow_identity_invalid"):
        next(scan(known).permissions(None))
