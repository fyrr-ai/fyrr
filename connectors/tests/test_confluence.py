"""Confluence Cloud pagination and effective page access over loopback HTTP."""

import json
from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.confluence.config import Scope, Settings
from fyrr_connectors.confluence.connector import PermissionCheckLimit

CLOUD = "11111111-1111-4111-8111-111111111111"
BASE = "https://example.atlassian.net/wiki"
PATH = "/wiki/api/v2/spaces/42/pages"
NEXT = PATH + "?status=current&limit=25&cursor=a%2Bb%3D"
GATEWAY = f"/ex/confluence/{CLOUD}"


def page(number, space=42):
    body = {
        "type": "doc",
        "version": 1,
        "content": [
            {"type": "paragraph", "content": [{"type": "text", "text": "Příliš 🦊"}]},
            {"type": "mediaSingle"},
        ],
    }
    return {
        "id": str(number),
        "spaceId": str(space),
        "status": "current",
        "title": "Návod",
        "version": {"createdAt": "2026-03-01T12:34:56Z"},
        "body": {"atlas_doc_format": {"value": json.dumps(body)}},
    }


@pytest.fixture
def sync(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_CONFLUENCE", "synthetic")
    requests = []
    replies = []
    checks = []

    class Handler(JsonHandler):
        def do_POST(self):
            if (
                self.path != GATEWAY + "/wiki/rest/api/content/1/permission/check"
                or self.headers.get("Authorization") != "Bearer synthetic"
                or json.loads(self.read_body())
                != {
                    "subject": {"type": "user", "identifier": "account:123"},
                    "operation": "read",
                }
                or not checks
            ):
                return self.send_json(400, {})
            self.send_json(*checks.pop(0))

        def do_GET(self):
            url = urlsplit(self.path)
            requests.append((url.path, parse_qs(url.query), self.headers.get("Authorization")))
            if not replies:
                return self.send_json(400, {})
            results, links, headers = replies.pop(0)
            self.send_json(200, {"results": results, "_links": {"base": BASE, **links}}, headers)

    with Serving(Handler) as server:
        settings = {
            "site_url": "https://example.atlassian.net",
            "cloud_id": CLOUD,
            "api_token": {"env": "FYRR_TEST_CONFLUENCE"},
            "api_endpoint": server.endpoint,
        }
        yield settings, replies, requests, checks


def test_confluence_pages(sync):
    settings, replies, requests, _ = sync
    scope = {"spaces": [42, 73]}

    def run(kind):
        return testkit.run_sync("confluence", kind, settings=settings, scope=scope)

    responses = [
        ([page(1)], {"next": NEXT}, {"Link": f'<{NEXT}>; rel="next", <{BASE}>; rel="base"'}),
        ([page(2)], {}, {"Link": f'<{BASE}>; rel="base"'}),
        ([page(3, 73)], {}, {}),
    ]
    replies.extend(responses * 3)
    content = run("content")
    query = {"status": ["current"], "body-format": ["atlas_doc_format"], "limit": ["25"]}
    assert requests == [
        (GATEWAY + PATH, query, "Bearer synthetic"),
        (GATEWAY + PATH, {**query, "cursor": ["a+b="]}, "Bearer synthetic"),
        (GATEWAY + "/wiki/api/v2/spaces/73/pages", query, "Bearer synthetic"),
    ]
    changes = content.documents[0]["body"]["changes"]
    roots = [f"confluence:{CLOUD}:page:{i}" for i in (1, 2, 3)]
    assert [row["root_id"] for row in changes] == roots
    assert [row["metadata"]["project"] for row in changes] == ["42", "42", "73"]
    assert changes[0]["readers"] == ["grp:testkit"]
    assert changes[0]["sections"][0]["text"] == "Návod\n\nPříliš 🦊"
    assert changes[0]["metadata"]["source_uri"] == BASE + "/pages/viewpage.action?pageId=1"
    assert changes[0]["metadata"]["updated_at"] == "2026-03-01T12:34:56Z"
    listing = run("reconcile")
    body = listing.documents[0]["body"]
    assert body["complete"] and body["root_ids"] == roots


@pytest.mark.parametrize(
    ("response", "error"),
    [
        (([page(1, 73)], {}, {}), "page_out_of_scope"),
        (([{**page(1), "status": "archived"}], {}, {}), "page_out_of_scope"),
        (([{**page(1), "body": {"atlas_doc_format": {"value": "null"}}}], {}, {}), "page_invalid"),
        (([{**page(1), "body": {"atlas_doc_format": {"value": ""}}}], {}, {}), "page_invalid"),
        (([], {"base": "https://other.atlassian.net/wiki"}, {}), "site_mismatch"),
        (([], {}, {"Link": '<https://other.atlassian.net/wiki>; rel="base"'}), "link_invalid"),
        (([], {}, {"Link": f'<{BASE}>; rel="other"'}), "link_invalid"),
        (([], {}, {"Link": f'<{NEXT}>; rel="next"; rel="prev"'}), "link_invalid"),
        ((None, {}, {}), "pages_invalid"),
        (([], {"next": NEXT.replace("42", "73")}, {}), "link_invalid"),
        (([], {"next": NEXT.replace("current", "archived")}, {}), "link_invalid"),
        (([], {"next": PATH + "?cursor=%GG"}, {}), "link_invalid"),
        (([], {"next": NEXT + "&cursor=other"}, {}), "link_invalid"),
        (([], {"next": NEXT}, {"Link": f'<{PATH}?cursor=other>; rel="next"'}), "link_invalid"),
        (([], {}, {"Link": f'<https://other.invalid{NEXT}>; rel="next"'}), "link_invalid"),
        (([], {}, {"Link": f'<{NEXT}>; rel="next"'}), "cursor_repeated"),
    ],
)
def test_confluence_refuses_incomplete_listing(sync, response, error):
    settings, replies, requests, _ = sync
    replies.extend([response, response])
    with pytest.raises(ValueError, match=f"^confluence_{error}$"):
        testkit.run_sync(
            "confluence",
            "reconcile",
            settings=settings,
            scope={"spaces": [42]},
            permissions="fixed",
        )
    assert len(requests) == (2 if error == "cursor_repeated" else 1)


def test_confluence_scope(sync):
    settings, *_ = sync
    for field in ("cloud_id", "site_url", "api_endpoint"):
        with pytest.raises(ConfigError):
            Settings.parse({**settings, field: settings[field] + "\n"})
    for ids in ([], [0], [42, 42], [2**63]):
        with pytest.raises(ConfigError):
            Scope.parse({"spaces": ids})
    for accounts in (["bad id"], ["a", "a"], [""]):
        with pytest.raises(ConfigError):
            Scope.parse({"spaces": [42], "account_ids": accounts})


def test_effective_page_access_requires_two_matching_checks(sync, monkeypatch):
    settings, replies, _, checks = sync
    response = ([page(1)], {}, {})
    scope = {"spaces": [42], "account_ids": ["account:123"]}
    replies.append(response)
    content = testkit.run_sync(
        "confluence", "content", settings=settings, scope=scope, permissions="sync", readers=[]
    )
    [change] = content.documents[0]["body"]["changes"]
    assert not change.get("readers") and change["permission_revision"] == "fyrr:require-proof:v1"
    root, revision = change["root_id"], change["source_revision"]

    def open_source(known):
        pages = iter([[(root, known)]] if known else [])
        return runtime.open_connector(
            dict(
                source_id="docs",
                provider="confluence",
                settings=settings,
                scope=scope,
                permissions="sync",
                limits=asdict(testkit.DEFAULT_LIMITS),
            ),
            revision_view=(None, lambda: next(pages, [])),
        )

    yes = (200, {"hasPermission": True})
    no = (200, {"hasPermission": False, "errors": [{"translation": "restricted"}]})
    user = f"atlassian.net:{CLOUD}:account:123"
    for known, first, second in product((revision, "stale", None), (yes, no), (yes, no)):
        replies.extend([response, response])
        if known == revision:
            checks.extend([first, second])
        scan = open_source(known)
        if known == revision and first != second:
            with pytest.raises(ValueError, match="unstable_permissions"):
                list(scan.permissions(None))
        else:
            grants = [g for batch in scan.permissions(None) for g in batch.documents]
            assert [g.root_id for g in grants] == ([root] if known else [])
            if grants:
                allowed = known == revision and first == second == yes
                assert grants[0].readers == (("usr:" + user,) if allowed else ())
                assert (
                    grants[0].permission_revision.startswith(f"fyrr:proof:v1:{revision}:")
                    == allowed
                )
        assert not checks and not replies

    # Permission decisions alone can agree while the page is being replaced.
    replies.extend([response, ([{**page(1), "title": "Changed"}], {}, {})])
    checks.append(yes)
    with pytest.raises(ValueError, match="unstable_permissions"):
        list(open_source(revision).permissions(None))

    for bad in (
        {"hasPermission": "true"},
        {"hasPermission": True, "errors": ["restricted"]},
        {"hasPermission": True, "error": {}},
    ):
        replies.append(response)
        checks.append((200, bad))
        with pytest.raises(ValueError, match="confluence_permission_invalid"):
            list(open_source(revision).permissions(None))

    replies.extend([response, response])
    checks.extend([yes, (403, {"hasPermission": True})])
    with pytest.raises(ValueError, match="http_failure"):
        list(open_source(revision).permissions(None))

    for known in (revision, "stale", None):
        replies.extend([response, response])
        if known == revision:
            checks.extend([(429, {}, {"Retry-After": "0"}), yes, yes])
        users = [u.id for batch in open_source(known).members(None) for u in batch.users]
        assert users == ([user] if known == revision else [])
        assert not checks and not replies

    # Only the matching page counts. At the limit both passes can finish.
    monkeypatch.setattr(_http, "MAX_PAGES", 1)
    replies.extend([([page(1), page(2)], {}, {})] * 2)
    checks.extend([yes, yes])
    [batch] = open_source(revision).permissions(None)
    assert batch.documents[0].readers == ("usr:" + user,)
    assert not checks and not replies

    # A second account would exceed the limit. Spend no permission requests.
    scope["account_ids"].append("account:456")
    replies.append(response)
    checks.append(yes)
    with pytest.raises(PermissionCheckLimit):
        list(open_source(revision).permissions(None))
    assert checks == [yes] and not replies

    scope["account_ids"] = []
    [batch] = open_source(revision).permissions(None)
    assert not batch.documents[0].readers
