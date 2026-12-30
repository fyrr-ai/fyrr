"""Confluence Cloud pagination and effective page access over loopback HTTP."""

import json
import sys
from contextlib import contextmanager
from dataclasses import asdict, replace
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
import requests as http
from documents import pdf, word
from fake_http import JsonHandler, Serving

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors.arrow import rows_to_json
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


ATTACHMENTS = "/wiki/api/v2/pages/1/attachments"


def attachment(number, title="notes.txt", size=3, media="text/plain", version=1):
    return dict(
        id=f"att{number}",
        pageId="1",
        status="current",
        title=title,
        version={"number": version},
        fileSize=size,
        mediaType=media,
    )


@contextmanager
def server_fixture():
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
            if __name__ == "__main__" and url.path == GATEWAY + ATTACHMENTS:
                files = [
                    attachment(1, size=1 << 25),
                    attachment(2, "image.bmp"),
                    attachment(3, size=0),
                ]
                return self.send_json(200, {"results": files, "_links": {"base": BASE}})
            if not replies:
                return self.send_json(400, {})
            result = replies.pop(0)
            if isinstance(result, int):
                return self.send_json(result, {})
            if isinstance(result, bytes):
                return self.send_json(200, result)
            if isinstance(result, str):
                return self.send_json(
                    302, b"", {"Location": result, "Set-Cookie": "secret=test; Path=/"}
                )
            if isinstance(result, dict):
                return self.send_json(200, result)
            results, links, headers = result
            self.send_json(200, {"results": results, "_links": {"base": BASE, **links}}, headers)

    with Serving(Handler) as server:
        settings = {
            "site_url": "https://example.atlassian.net",
            "cloud_id": CLOUD,
            "api_token": {"env": "FYRR_TEST_CONFLUENCE"},
            "api_endpoint": server.endpoint,
        }
        yield settings, replies, requests, checks


if __name__ == "__main__":
    with server_fixture() as (settings, replies, _, checks):
        replies.extend([([page(1)], {}, {})] * 12)
        checks.extend([(200, {"hasPermission": True})] * 8)
        print(json.dumps({"endpoint": settings["api_endpoint"]}), flush=True)
        sys.stdin.read()


@pytest.fixture
def sync(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_CONFLUENCE", "synthetic")
    with server_fixture() as fixture:
        yield fixture


def test_confluence_pages(sync):
    settings, replies, requests, _ = sync
    scope = {"spaces": [42, 73], "space_names": [{"id": 73, "name": "Příručky"}]}

    def run(kind):
        return testkit.run_sync("confluence", kind, settings=settings, scope=scope)

    responses = [
        (
            [
                {
                    **page(1),
                    "authorId": "account:123",
                    "_links": {"webui": "/spaces/ENG/pages/1/Guide"},
                }
            ],
            {"next": NEXT},
            {"Link": f'<{NEXT}>; rel="next", <{BASE}>; rel="base"'},
        ),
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
    assert changes[0]["metadata"]["author"] == "account:123"
    assert changes[0]["attributes"] == ["project_name=ENG"]
    assert changes[2]["attributes"] == ["project_name=Příručky"]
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
    assert Scope.parse({"space_keys": ["*"]}).space_keys == ("*",)
    for scope in (
        {},
        {"spaces": [42], "space_keys": ["ENG"]},
        {"spaces": [42], "exclude": ["HR"]},
        {"space_keys": ["ENG"], "space_names": [{"id": 42, "name": "Engineering"}]},
        {"space_keys": []},
        {"space_keys": ["*", "ENG"]},
        {"space_keys": ["ENG", "ENG"]},
        {"space_keys": ["ENG"], "exclude": ["ENG"]},
        {"space_keys": ["*"], "exclude": ["*"]},
        {"space_keys": ["*"], "exclude": ["HR", "HR"]},
        {"space_keys": ["ENG\n"]},
        {"space_keys": [""]},
        {"space_keys": ["../OPS"]},
        {"space_keys": ["~jane\n"]},
        {"space_keys": ["*"], "exclude": ["~a\x7fb"]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(scope)
    for accounts in (["bad id"], ["a", "a"], [""]):
        with pytest.raises(ConfigError):
            Scope.parse({"spaces": [42], "account_ids": accounts})


SPACES = "/wiki/api/v2/spaces"
ENG = dict(id="42", key="ENG", status="current", type="global")
OPS = dict(id="73", key="OPS", status="current", type="collaboration")


def source_for(settings, scope, known, mode="fixed"):
    pages = iter([list(known.items())])
    return runtime.open_connector(
        dict(
            source_id="docs",
            provider="confluence",
            settings=settings,
            scope=scope,
            permissions=mode,
            readers=["grp:testkit"] if mode == "fixed" else [],
            limits=asdict(testkit.DEFAULT_LIMITS),
        ),
        revision_view=(
            lambda ids: {k: known[k] for k in ids if k in known},
            lambda: next(pages, []),
        ),
    )


def test_space_discovery(sync):
    settings, replies, requests, _ = sync
    eng = ([page(1)], {}, {})
    ops = ([page(2, 73)], {}, {})
    personal = dict(ENG, id="8", key="~alice", type="personal")
    scope = {"space_keys": ["*"], "exclude": ["HR"]}
    hr = dict(ENG, id="9", key="HR")
    first = (
        [ENG, personal, hr, dict(ENG, id="10", key="OLD", status="archived")],
        {"next": SPACES + "?limit=250&cursor=more"},
        {},
    )
    second = (
        [
            OPS,
            dict(ENG, id="11", key="S", type="sample"),
            dict(ENG, id="12", key="F", type="future"),
            dict(ENG, id="14", key="TRASH", status="trashed"),
            dict(ENG, id="15", key="OTHER", status="future"),
        ],
        {},
        {},
    )
    known = {}

    def read(selection, *responses):
        replies.extend(responses)
        scan = source_for(settings, selection, known)
        rows = [r for batch in scan.content(None) for r in rows_to_json(batch.changes)]
        assert not replies
        return rows

    [numeric] = read({"spaces": [42]}, eng)
    assert numeric["root_id"] == f"confluence:{CLOUD}:page:1"
    assert (
        numeric["source_revision"]
        == "811b4c2d1ae2444d62857b2c1ce4ca9111cab6f1afe9075784c213aa683416ae"
    )
    assert [r[0] for r in requests] == [GATEWAY + PATH]
    [named] = read({"space_keys": ["ENG"]}, first, second, eng)
    assert named["root_id"] == numeric["root_id"]
    assert requests[1:3] == [
        (GATEWAY + SPACES, {"limit": ["250"]}, "Bearer synthetic"),
        (GATEWAY + SPACES, {"limit": ["250"], "cursor": ["more"]}, "Bearer synthetic"),
    ]
    [private] = read(
        {"space_keys": ["~alice", "ENG"], "exclude": ["ENG"]},
        first,
        second,
        ([page(3, 8)], {}, {}),
    )
    assert private["metadata"]["project"] == "8"
    rows = read(scope, first, second, eng, ops)
    assert [r["metadata"]["project"] for r in rows] == ["42", "73"]
    known.update({r["root_id"]: r["source_revision"] for r in rows})
    kb = dict(ENG, id="13", key="KB", type="knowledge_base")
    original = [([ENG, OPS, hr], {}, {}), eng, ops]
    expanded = [([ENG, OPS, hr, kb], {}, {}), eng, ops, ([page(4, 13)], {}, {})]
    [added] = read(scope, *expanded)
    assert added["metadata"]["project"] == "13"
    known[added["root_id"]] = added["source_revision"]
    assert read(scope, *original, *expanded) == []
    [deleted] = read(scope, *original, *original)
    assert deleted["op"] == "delete" and deleted["root_id"] == added["root_id"]


@pytest.mark.parametrize(
    ("scope", "space"),
    [
        ({"space_keys": ["*"]}, 73),
        ({"space_keys": ["OPS"]}, 73),
        ({"space_keys": ["~jane@example.com"]}, 1),
        ({"space_keys": ["OPS", "~jane@example.com"], "exclude": ["~jane@example.com"]}, 73),
    ],
)
def test_personal_space_keys(sync, scope, space):
    settings, replies, requests, _ = sync
    keys = ["~jane@example.com", "~john smith", "~a+b", "~žofie", "*"]
    personal = [dict(ENG, id=str(i), key=k, type="personal") for i, k in enumerate(keys, 1)]
    replies.extend([([*personal, OPS], {}, {}), ([page(1, space)], {}, {})])
    [batch] = source_for(settings, scope, {}).content(None)
    [row] = rows_to_json(batch.changes)
    assert row["metadata"]["project"] == str(space)
    assert [r[0] for r in requests] == [GATEWAY + SPACES, f"{GATEWAY}{SPACES}/{space}/pages"]


def test_incomplete_space_list(sync):
    settings, replies, _, _ = sync
    for response in (
        403,
        ([], {}, {}),
        ([ENG], {}, {"Content-Range": "items 0-0/2"}),
        ([ENG, ENG], {}, {}),
        ([ENG, dict(OPS, id="42")], {}, {}),
        ([dict(ENG, id="../42")], {}, {}),
        ([dict(ENG, type=None)], {}, {}),
        ([ENG, dict(OPS, type="")], {}, {}),
        ([ENG, dict(OPS, status=None)], {}, {}),
        ([ENG, dict(OPS, status="")], {}, {}),
        ([ENG, dict(OPS, key="../OPS")], {}, {}),
        ([ENG, dict(OPS, type="personal", key="")], {}, {}),
        ([ENG, dict(OPS, type="personal", key="~a\nb")], {}, {}),
        ([ENG], {"next": SPACES + "?limit=25&cursor=more"}, {}),
    ):
        replies.append(response)
        error = "http_failure" if response == 403 else "invalid_page|confluence_link_invalid"
        with pytest.raises(ValueError, match=f"^({error})$"):
            list(source_for(settings, {"space_keys": ["*"]}, {}).listing(None))
        assert not replies


@pytest.mark.parametrize(("status", "reason"), [(403, "forbidden"), (500, "transient_failure")])
def test_unread_space(sync, monkeypatch, status, reason):
    settings, replies, _, checks = sync
    monkeypatch.setattr(_http.time, "sleep", lambda delay: None)
    scope = {"space_keys": ["ENG", "OPS"], "include_attachments": True}

    def source(known):
        return source_for(settings, {**scope, "account_ids": ["account:123"]}, known, "sync")

    spaces = ([ENG, OPS], {}, {})
    empty = ([], {}, {})
    replies.extend(
        [
            spaces,
            ([page(1)], {}, {}),
            ([attachment(1)], {}, {}),
            b"abc",
            ([page(2, 73)], {}, {}),
            empty,
        ]
    )
    [batch] = source({}).content(None)
    known = {r["root_id"]: r["source_revision"] for r in rows_to_json(batch.changes)}
    parent, file, old = known
    healthy = f"confluence:{CLOUD}:page:3"
    failure = [status] * (6 if status == 500 else 1)
    failed = [spaces, *failure, ([page(3, 73)], {}, {}), empty]
    replies.extend(failed * 2)
    scan = source(known)
    assert [
        (r["op"], r["root_id"]) for batch in scan.content(None) for r in rows_to_json(batch.changes)
    ] == [("upsert", healthy), ("delete", old)]
    assert scan._unread_counts() == {reason: 1}
    replies.extend(failed * 2)
    [listing] = source(known).listing(None)
    assert listing.complete and set(listing.root_ids) == {parent, file, healthy}
    # Reconciliation without the writer's revisions cannot identify the missing roots.
    replies.extend(failed * 2)
    result = testkit.run_sync("confluence", "reconcile", settings=settings, scope=scope)
    assert not result.documents[0]["body"]["complete"]
    # The other space fails during access checks. The matching file reuses its page grant.
    replies.extend([spaces, ([page(1)], {}, {}), ([attachment(1)], {}, {}), *failure] * 2)
    checks.extend([(200, {"hasPermission": True})] * 2)
    [grants] = source(known).permissions(None)
    readers = (f"usr:atlassian.net:{CLOUD}:account:123",)
    expected = {parent: readers, file: readers}
    if status == 403:
        expected[old] = ()
    assert {g.root_id: g.readers for g in grants.documents} == expected
    assert not replies and not checks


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
    with pytest.raises(PermissionCheckLimit, match="request_limit"):
        list(open_source(revision).permissions(None))
    assert checks == [yes] and not replies

    scope["account_ids"] = []
    [batch] = open_source(revision).permissions(None)
    assert not batch.documents[0].readers


def comment(number, text="Rozhodnutí 🦊", parent=None):
    body = {"type": "doc", "version": 1, "content": [{"type": "text", "text": text}]}
    return {
        "id": str(number),
        "status": "current",
        **({"parentCommentId": str(parent)} if parent else {"pageId": "1"}),
        "version": {"number": 1, "authorId": f"user:{number}", "createdAt": "2026-04-02T12:00:00Z"},
        "body": {"atlas_doc_format": {"value": json.dumps(body)}},
    }


@pytest.mark.parametrize("mode", ["fixed", "sync"])
def test_footer_discussion_changes_without_page_edit(sync, mode):
    settings, replies, requests, checks = sync
    known = {}
    cursor = None
    readers = ["grp:testkit"] if mode == "fixed" else []
    root = f"confluence:{CLOUD}:page:1"
    footer = "/wiki/api/v2/pages/1/footer-comments"
    children = "/wiki/api/v2/footer-comments/2/children"
    empty = ([], {}, {})
    listing = ([page(1)], {}, {})

    def source(limits=testkit.DEFAULT_LIMITS):
        pages = iter([list(known.items())])
        return runtime.open_connector(
            dict(
                source_id="docs",
                provider="confluence",
                settings=settings,
                scope={"spaces": [42], "comments": True, "account_ids": ["account:123"]},
                permissions=mode,
                readers=readers,
                limits=asdict(limits),
            ),
            revision_view=(None, lambda: next(pages, [])),
        )

    def update(responses):
        nonlocal cursor
        replies.extend(responses)
        [batch] = source().content(cursor)
        cursor = batch.cursor
        [row] = batch.changes.to_pylist()
        assert row["root_id"] == root and row["readers"] == readers
        assert not replies
        known[root] = row["source_revision"]
        return row["sections"]

    def discussion(text):
        return [
            listing,
            ([comment(2)], {}, {}),
            ([comment(3, text, 2)], {}, {}),
            empty,
        ]

    [original] = update([listing, empty])
    original_revision = known[root]
    requests.clear()
    [opening, first, reply] = update(discussion("Ano ✅"))
    assert opening == original
    assert [path for path, *_ in requests] == [
        GATEWAY + path
        for path in (PATH, footer, children, "/wiki/api/v2/footer-comments/3/children")
    ]
    assert "status" not in requests[2][1]
    for number, section, text in [(2, first, "Rozhodnutí 🦊"), (3, reply, "Ano ✅")]:
        link = f"{BASE}/pages/viewpage.action?pageId=1&focusedCommentId={number}"
        assert section["text"] == f"user:{number} (2026-04-02T12:00:00Z):\n{text}\n{link}"
        assert section["location_kind"] == "comment"
        assert section["location_label"] == link

    replies.extend(discussion("Ano ✅"))
    assert not list(source().content(cursor))
    if mode == "sync":
        yes = (200, {"hasPermission": True})
        replies.extend(discussion("Ano ✅") * 2)
        checks.extend([yes, yes])
        [batch] = source().permissions(None)
        [grant] = batch.documents
        assert grant.readers == (f"usr:atlassian.net:{CLOUD}:account:123",)
        assert grant.permission_revision.startswith(f"fyrr:proof:v1:{known[root]}:")
        replies.extend(discussion("Ano ✅") + discussion("Ne"))
        checks.append(yes)
        with pytest.raises(ValueError, match="unstable_permissions"):
            list(source().permissions(None))
        replies.extend(discussion("Ne") * 2)
        [batch] = source().permissions(None)
        assert batch.documents[0].readers == () and not checks

    edited = comment(3, "Ne", 2)
    original_version = edited["version"].copy()
    edited["version"].update(number=2, authorId="editor", createdAt="2026-04-03T08:00:00Z")
    changed = update([listing, ([comment(2)], {}, {}), ([edited], {}, {}), original_version, empty])
    assert changed[-1]["text"] == reply["text"].replace("Ano ✅", "Ne")
    assert requests[-2][0] == GATEWAY + "/wiki/api/v2/footer-comments/3/versions/1"
    assert update([listing, ([comment(2)], {}, {}), empty]) == [original, first]
    assert update([listing, empty]) == [original]
    assert known[root] == original_revision

    def check_parts(long_body):
        _, _, *parts = update(discussion(long_body))
        assert len(parts) > 1
        assert len({part["location_index"] for part in parts}) == len(parts)
        restored = []
        for part in parts:
            assert len(part["text"].encode()) <= 16_384
            byline, body, link = part["text"].split("\n")
            assert byline == "user:3 (2026-04-02T12:00:00Z):"
            assert link == part["location_label"] == reply["location_label"]
            restored.append(body)
        assert "".join(restored) == long_body
        return restored

    # Without a word break the first byte limit falls inside an emoji.
    check_parts("x" + "🦊" * 5000)
    phrase = "čaj žlutý 🦊 " * 903
    bodies = check_parts(f"Startmarker {phrase}Middlemarker {phrase}Endmarker")
    words = {word for body in bodies for word in body.split()}
    assert {"Startmarker", "Middlemarker", "Endmarker"} <= words

    replies.extend([listing, ([comment(2, "大" * 1000)], {}, {})])
    scan = source(replace(testkit.DEFAULT_LIMITS, document_max_bytes=2048))
    [batch] = scan.content(cursor)
    [oversized] = batch.changes.to_pylist()
    assert oversized["sections"][0]["text"] == "\0"


@pytest.mark.parametrize("author", [{"authorId": None}, {}, {"authorId": ""}])
def test_anonymous_footer_comment(sync, author):
    settings, replies, _, _ = sync
    row = comment(2)
    row["version"].pop("authorId")
    row["version"].update(author)
    replies.extend([([page(1)], {}, {}), ([row], {}, {}), ([], {}, {})])
    result = testkit.run_sync(
        "confluence", "content", settings=settings, scope={"spaces": [42], "comments": True}
    )
    [change] = result.documents[0]["body"]["changes"]
    assert change["sections"][1]["text"].startswith("unknown (2026-04-02T12:00:00Z):\n")


def test_footer_pagination_and_visibility(sync):
    settings, replies, requests, _ = sync
    footer = "/wiki/api/v2/pages/1/footer-comments"
    children = "/wiki/api/v2/footer-comments/2/children"
    hidden = [
        {"status": "draft"},
        {"status": "deleted"},
        {**comment(7), "restrictions": {"read": ["other"]}},
        {**comment(8), "visibility": "private"},
        {**comment(9), "restricted": True},
    ]
    empty = ([], {}, {})
    start = [([page(1)], {}, {}), ([comment(2), *hidden], {"next": footer + "?cursor=a"}, {})]
    more = [comment(i, parent=2) for i in range(10, 34)]
    replies.extend(
        [
            *start,
            ([comment(4)], {}, {}),
            ([comment(3, parent=2), *more], {}, {"Link": f'<{children}?cursor=b>; rel="next"'}),
            ([comment(5, parent=2)], {}, {}),
            empty,
            ([comment(6, parent=3)], {}, {}),
            *([empty] * (len(more) + 2)),
        ]
    )

    def read():
        return testkit.run_sync(
            "confluence", "content", settings=settings, scope={"spaces": [42], "comments": True}
        )

    [row] = read().documents[0]["body"]["changes"]
    assert [s["text"].split()[0] for s in row["sections"][1:]] == [
        f"user:{i}" for i in (2, 4, 3, *range(10, 34), 5, 6)
    ]
    assert [query["cursor"] for _, query, _ in requests if "cursor" in query] == [["a"], ["b"]]
    assert not replies
    for bad in (
        {**comment(4), "pageId": "9"},
        comment(2),
        {**comment(4), "body": {}},
        {},
    ):
        replies.extend([*start, ([bad], {}, {})])
        with pytest.raises(ValueError, match="confluence_comment_invalid"):
            read()
    replies.extend([([page(1)], {}, {}), ([comment(2)], {}, {}), ([comment(3, parent=9)], {}, {})])
    with pytest.raises(ValueError, match="confluence_comment_invalid"):
        read()
    replies.extend([*start, ([], {"next": footer + "?cursor=a"}, {})])
    with pytest.raises(ValueError, match="confluence_cursor_repeated"):
        read()


@pytest.mark.parametrize("mode", ["fixed", "sync"])
def test_attachments_follow_the_page_without_a_page_edit(sync, mode):
    settings, replies, requests, checks = sync
    known = {}
    listing = ([page(1)], {}, {})
    cursor = None
    readers = ["grp:testkit"] if mode == "fixed" else []
    scope = dict(
        spaces=[42],
        space_names=[dict(id=42, name="Tým")],
        include_attachments=True,
        account_ids=["account:123"],
    )

    def source():
        return source_for(settings, scope, known, mode)

    def content(*responses, skipped=(0, 0, 0)):
        nonlocal cursor
        replies.extend(responses)
        rows = []
        scan = source()
        for batch in scan.content(cursor):
            cursor = batch.cursor
            rows.extend(rows_to_json(batch.changes))
        assert (scan._too_large, scan._unsupported_type, scan._without_text()) == skipped
        for row in rows:
            if row["op"] == "delete":
                del known[row["root_id"]]
            elif not row["source_revision"].startswith("invalid:"):
                known[row["root_id"]] = row["source_revision"]
        assert not replies
        return rows

    [parent] = content(listing, ([], {}, {}))
    data = pdf()
    doc = word("Příloha 🦊")
    files = [
        attachment(1),
        attachment(2, "text.pdf", len(data), "application/pdf"),
        attachment(
            3,
            "plán.docx",
            len(doc),
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        ),
    ]
    link = ATTACHMENTS + "?cursor=next"
    rows = content(listing, (files[:1], {"next": link}, {}), b"abc", (files[1:], {}, {}), data, doc)
    assert requests[1] == (
        GATEWAY + ATTACHMENTS,
        {"status": ["current"], "limit": ["25"]},
        "Bearer synthetic",
    )
    assert requests[4] == (
        GATEWAY + "/wiki/rest/api/content/1/child/attachment/att1/download",
        {"version": ["1"]},
        "Bearer synthetic",
    )
    assert requests[5][1]["cursor"] == ["next"]
    for row, item, body in zip(
        rows, files, ["abc", "Document number 42", "Příloha 🦊"], strict=True
    ):
        assert row["root_id"] == f"confluence:{CLOUD}:attachment:{item['id']}"
        assert row.get("readers", []) == readers
        meta = row["metadata"]
        assert meta["source_type"] == "confluence-attachment" and meta["project"] == "Tým"
        assert item["title"] in meta["title"] and "Návod" in meta["title"]
        assert meta["source_uri"] == parent["metadata"]["source_uri"]
        assert body in row["sections"][0]["text"]
    assert content(listing, (files, {}, {})) == []

    def grants(allowed):
        replies.extend([listing, (files, {}, {})] * 2)
        checks.extend([(200, {"hasPermission": allowed})] * 2)
        result = {
            g.root_id: g.readers for batch in source().permissions(None) for g in batch.documents
        }
        assert not checks and not replies
        return result

    first = rows[0]["root_id"]
    if mode == "sync":
        assert set(grants(True).values()) == {(f"usr:atlassian.net:{CLOUD}:account:123",)}
        assert set(grants(False).values()) == {()}
    files[0] = attachment(1, version=2)
    if mode == "sync":
        assert grants(True)[first] == ()
    gone = f"confluence:{CLOUD}:page:2"
    known[gone] = "old"
    for status in (403, 404):
        with pytest.raises(ValueError, match="http_failure"):
            content(listing, status)
    [blocked, deleted] = content(listing, (files, {}, {}), 404, listing, (files, {}, {}))
    assert blocked["root_id"] == first and blocked["source_revision"].startswith("invalid:")
    assert deleted["op"] == "delete" and deleted["root_id"] == gone
    if mode == "sync":
        rights = grants(True)
        assert [root for root, readers in rights.items() if not readers] == [first]
    [changed] = content(listing, (files, {}, {}), b"xyz")
    assert changed["root_id"] == first and changed["sections"][0]["text"].endswith("xyz")
    if mode == "sync":
        assert grants(True)[first]
    files.pop(0)
    if mode == "sync":
        rights = grants(True)
        assert not rights[first] and rights[parent["root_id"]]
    [deleted] = content(*([listing, (files, {}, {})] * 2))
    assert deleted["root_id"] == first and deleted["op"] == "delete"
    scan = pdf(scan=True)
    files[:] = [
        attachment(2, "text.pdf", len(scan), "application/pdf", 2),
        attachment(3, size=(8 << 20) + 1),
        attachment(4, "image.png"),
        attachment(5),
    ]
    if mode == "sync":
        assert [k for k, v in grants(True).items() if v] == [parent["root_id"]]
    changes = content(
        listing, (files, {}, {}), scan, b"yes", listing, (files, {}, {}), scan, skipped=(1, 1, 1)
    )
    assert {r["root_id"] for r in changes if r["op"] == "delete"} == {
        r["root_id"] for r in rows[1:]
    }
    assert len(known) == 2
    moved = files[-1] | {"pageId": "2"}
    [new_page, moved_file] = content(
        ([page(1), page(2)], {}, {}), ([], {}, {}), ([moved], {}, {}), b"yes"
    )
    assert moved_file["root_id"] == changes[0]["root_id"]
    assert moved_file["metadata"]["source_uri"] == new_page["metadata"]["source_uri"]
    assert len(content(*[([], {}, {})] * 2)) == 3 and not known


def test_attachment_download_and_listing_boundaries(sync, monkeypatch):
    settings, replies, _, _ = sync

    def read(items, *responses, pages=(1,)):
        replies.extend([([page(i) for i in pages], {}, {}), (items, {}, {}), *responses])
        return testkit.run_sync(
            "confluence",
            "content",
            settings=settings,
            scope={"spaces": [42], "include_attachments": True},
        )

    for bad in [
        dict(id="att1/.."),
        dict(pageId="2"),
        dict(status=None),
        dict(title=" "),
        dict(mediaType=""),
        dict(fileSize=-1),
        dict(version={"number": True}),
    ]:
        with pytest.raises(ValueError, match="confluence_attachment_invalid"):
            read([attachment(1) | bad])
    with pytest.raises(ValueError, match="invalid_snapshot"):
        read([attachment(1), attachment(1)], b"abc")
    with pytest.raises(ValueError, match="confluence_attachment_invalid"):
        read([attachment(1)], b"no")
    for url in [
        "https://api.media.atlassian.com.evil.invalid/x",
        "http://api.media.atlassian.com/x",
        "https://api.media.atlassian.com@evil.invalid/x",
    ]:
        with pytest.raises(ValueError, match=r"^invalid_download_redirect$"):
            read([attachment(1)], url)
    signed = "https://api.media.atlassian.com/file/123/binary?token=test"
    send = http.Session.send

    def proxy(session, request, **kwargs):
        if request.url == signed:
            assert "Authorization" not in request.headers and "Cookie" not in request.headers
            request.url = settings["api_endpoint"] + "/signed"
            kwargs["proxies"] = {}
        return send(session, request, **kwargs)

    monkeypatch.setattr(http.Session, "send", proxy)
    result = read([attachment(1), attachment(2) | dict(status="trashed")], signed, b"abc")
    assert len(result.documents[0]["body"]["changes"]) == 2
    for status, redirect in product((403, 404, 410), ((), (signed,))):
        result = read(
            [attachment(1), attachment(2)], *redirect, status, b"abc", ([], {}, {}), pages=(1, 2)
        )
        _, blocked, healthy, following = result.documents[0]["body"]["changes"]
        assert blocked["sections"][0]["text"] == "\0"
        assert healthy["sections"][0]["text"].endswith("abc")
        assert following["root_id"] == f"confluence:{CLOUD}:page:2"
