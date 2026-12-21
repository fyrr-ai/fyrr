"""Gmail label scans through the installed provider and a loopback Gmail API."""

from base64 import urlsafe_b64encode
from dataclasses import asdict
from itertools import product
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.gmail.config import Scope

ACCOUNT = "ops@example.org"
LABEL = "Label_123"
TOKEN = "next+/=&"
MESSAGE = {"id": "ca11", "labelIds": [LABEL], "internalDate": "1704067200000"}


def _part(kind, value, **extra):
    data = value.encode()
    return {
        "mimeType": kind,
        "body": {"size": len(data), "data": urlsafe_b64encode(data).decode().rstrip("=")},
        **extra,
    }


@pytest.fixture
def gmail(monkeypatch):
    monkeypatch.setenv("FYRR_GMAIL_TOKEN", "test-token")
    responses = {
        "profile": {"emailAddress": ACCOUNT},
        f"labels/{LABEL}": {"id": LABEL},
        "messages": {"messages": [{"id": "ca11"}], "nextPageToken": TOKEN},
        TOKEN: {"messages": [{"id": key} for key in ("ca12", "d1", "d2", "d3")]},
        "messages/ca11": {
            **MESSAGE,
            "payload": {
                "mimeType": "multipart/mixed",
                "headers": [{"name": "sUbJeCt", "value": "Přehled"}],
                "parts": [
                    _part("text/plain", "private", filename="notes.txt"),
                    _part(
                        "text/plain",
                        "hidden",
                        headers=[{"name": "Content-Disposition", "value": "Attachment"}],
                    ),
                    {"mimeType": "text/plain", "body": {"attachmentId": "secret"}},
                    {"mimeType": "message/rfc822", "parts": [_part("text/plain", "forwarded")]},
                    {
                        "mimeType": "multipart/alternative",
                        "parts": [
                            {"mimeType": "text/html", "body": {"size": 1, "data": "_w"}},
                            _part("text/plain", "a < b & 東京 🦊"),
                        ],
                    },
                ],
            },
        },
        "messages/ca12": {
            **MESSAGE,
            "id": "ca12",
            "payload": _part(
                "text/html", "<p>Žluťoučký</p><script>hidden</script><p>A &amp; B</p>"
            ),
        },
        **{
            f"messages/{key}": {"id": key, "labelIds": [LABEL, status]}
            for key, status in zip(("d1", "d2", "d3"), ("DRAFT", "SPAM", "TRASH"), strict=True)
        },
    }

    views = {"Bearer test-token": responses}

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            path = url.path.removeprefix("/gmail/v1/users/me/")
            query = parse_qs(url.query)
            expected = {}
            if path == "messages":
                expected = {"labelIds": [LABEL], "includeSpamTrash": ["false"], "q": ["-in:drafts"]}
                if "pageToken" in query:
                    expected["pageToken"] = [TOKEN]
                    path = TOKEN
            elif path.startswith("messages/"):
                expected = {"format": ["full"]}
            view = views.get(self.headers.get("Authorization"), {})
            if path not in view or query != expected:
                return self.send_json(400, {})
            self.send_json(200, view[path])

    with Serving(Handler) as server:
        settings = {"access_token": {"env": "FYRR_GMAIL_TOKEN"}, "api_endpoint": server.endpoint}
        scope = {"account": ACCOUNT.upper(), "label_id": LABEL}

        def sync(kind):
            return testkit.run_sync(
                "gmail", kind, settings=settings, scope=scope, readers=["grp:ops"]
            )

        yield sync, responses, settings, scope, views


def test_label_messages(gmail):
    sync, responses, *_ = gmail
    first, second = sync("content").documents[0]["body"]["changes"]
    roots = [f"gmail:{ACCOUNT}:ca11", f"gmail:{ACCOUNT}:ca12"]
    assert [first["root_id"], second["root_id"]] == roots
    assert first["readers"] == second["readers"] == ["grp:ops"]
    assert first["metadata"] == {
        "source_type": "gmail-message",
        "source_uri": "https://mail.google.com/mail/?authuser=ops%40example.org#all/ca11",
        "title": "Přehled",
        "updated_at": "2024-01-01T00:00:00Z",
        "labels": [],
    }
    assert first["sections"][0]["text"] == "Přehled\n\na < b & 東京 🦊"
    assert second["sections"][0]["text"] == "(No subject)\n\nŽluťoučký\nA & B"
    responses["messages/ca11"]["payload"] = _part(
        "text/plain",
        "hidden",
        headers=[{"name": "Content-Type", "value": 'text/plain; name="note.txt"'}],
    )
    responses["messages/ca12"]["payload"]["body"] = {"size": 1, "data": "_w=="}
    subject_only, unreadable = sync("content").documents[0]["body"]["changes"]
    assert unreadable["sections"][0]["text"] == "\0"
    assert subject_only["sections"][0]["text"] == "(No subject)"
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == roots
    responses["messages"] = {"resultSizeEstimate": 0}
    empty = sync("reconcile").documents[-1]["body"]
    assert empty["complete"] and not empty["root_ids"]


@pytest.mark.parametrize(
    ("path", "response", "error"),
    [
        ("profile", {"emailAddress": "other@example.org"}, "account_mismatch"),
        (f"labels/{LABEL}", {"id": LABEL.lower()}, "label_mismatch"),
        ("messages", {}, "page_invalid"),
        ("messages", {"resultSizeEstimate": 0, "partial": True}, "page_invalid"),
        (TOKEN, {"resultSizeEstimate": 0}, "page_invalid"),
        (TOKEN, {"messages": [{"id": "ca11"}]}, "page_invalid"),
        (TOKEN, {"messages": [{"id": "d1"}], "nextPageToken": ""}, "token_invalid"),
        ("messages", {"resultSizeEstimate": False}, "page_invalid"),
        ("messages", {"messages": [{"id": "../profile"}]}, "id_invalid"),
        (TOKEN, {"messages": [{"id": "d1"}], "nextPageToken": TOKEN}, "token_invalid"),
        *[
            (
                "messages/ca11",
                {**MESSAGE, "payload": {"mimeType": "text/plain", "body": body}},
                "body_invalid",
            )
            for body in (
                {"size": 1},
                {"size": 2, "data": "_w"},
                {"size": 1, "data": "!"},
                {"size": 1, "data": "eA="},
                {"size": 1, "data": "eB"},
            )
        ],
        ("messages/ca11", {**MESSAGE, "payload": {}, "internalDate": "1_0"}, "timestamp_invalid"),
        ("messages/ca11", {"id": "different"}, "message_mismatch"),
        ("messages/ca11", {**MESSAGE, "labelIds": ["INBOX"]}, "label_mismatch"),
        ("messages/ca11", {**MESSAGE, "labelIds": LABEL}, "labels_invalid"),
        (
            "messages/ca11",
            {
                **MESSAGE,
                "payload": _part(
                    "text/plain", "x", headers=[{"name": "Subject", "value": "\udcff"}]
                ),
            },
            "header_invalid",
        ),
    ],
)
def test_incomplete_listing_fails(gmail, path, response, error):
    sync, responses, *_ = gmail
    responses[path] = response
    with pytest.raises(ValueError, match=f"^gmail_{error}$"):
        sync("reconcile")


def test_explicit_scope():
    for account, label in [
        ("me", LABEL),
        (ACCOUNT, ""),
        (ACCOUNT, "../messages"),
        (ACCOUNT, "SPAM"),
        (ACCOUNT, "INBOX\n"),
        (ACCOUNT + "\n", LABEL),
    ]:
        with pytest.raises(ConfigError):
            Scope.parse({"account": account, "label_id": label})


def test_reader_revisions(gmail, monkeypatch):
    _, primary, settings, scope, views = gmail
    profiles = settings["profiles"] = []
    for user in ("alice", "bob"):
        env = f"FYRR_GMAIL_{user.upper()}"
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "access_token": {"env": env}})
    source = {
        "source_id": "mail",
        "provider": "gmail",
        "permissions": "sync",
        "settings": settings,
        "scope": scope,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known):
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(pages, []))
        )

    changed = {**MESSAGE, "payload": _part("text/html", "<p>Updated</p>")}
    states = {
        "original": primary,
        "changed": {**primary, "messages/ca11": changed},
        "foreign": {**primary, "profile": {"emailAddress": "other@example.org"}},
        "partial": {**primary, TOKEN: {}},
        "unreadable": {
            **primary,
            "messages/ca11": {
                **MESSAGE,
                "payload": {"mimeType": "text/plain", "body": {"size": 1, "data": "_w"}},
            },
        },
        "hidden": {
            **primary,
            "messages/ca11": {
                **MESSAGE,
                "payload": _part("text/html", "<p>Updated</p><script/>private"),
            },
        },
    }
    revisions = {}
    for version in ("original", "changed"):
        views["Bearer test-token"] = states[version]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        revisions[version] = {r["root_id"]: r["source_revision"] for r in rows}

    first, second = [f"gmail:{ACCOUNT}:ca11", f"gmail:{ACCOUNT}:ca12"]
    assert revisions["original"][first] != revisions["changed"][first]
    views["Bearer bob"] = primary
    # Only the first message changes. A broken second page invalidates both.
    for main, alice, indexed in product((*revisions, "unreadable"), states, revisions):
        views["Bearer test-token"], views["Bearer alice"] = states[main], states[alice]
        known = revisions[indexed]
        grants = next(scan(known).permissions(None)).documents
        assert [grant.root_id for grant in grants] == [first, second]
        for grant in grants:
            expected = tuple(
                f"usr:profile:mail:{user}"
                for user, state in (("alice", alice), ("bob", "original"))
                if state not in ("foreign", "partial")
                and (grant.root_id == second or state == main == indexed)
            )
            assert grant.readers == expected
            prefix = f"fyrr:proof:v1:{known[grant.root_id]}:"
            assert grant.permission_revision.startswith(prefix) == bool(expected)

    known = revisions["original"]
    views["Bearer test-token"] = primary
    views["Bearer alice"] = states["partial"]
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:mail:bob"]
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0], "user_id", "bob")
        with pytest.raises(ConfigError, match="duplicate user ID"):
            scan(known)
    with monkeypatch.context() as patch:
        patch.setenv("FYRR_GMAIL_ALICE", "test-token")
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan(known).permissions(None))
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0], "access_token", settings["access_token"])
        with pytest.raises(ConfigError, match="dedicated token"):
            scan(known)
    views["Bearer test-token"] = states["partial"]
    with pytest.raises(ValueError, match="gmail_page_invalid"):
        list(scan(known).content(None))
    views["Bearer test-token"] = {**primary, "messages": {"resultSizeEstimate": 0}}
    assert all(not g.readers for g in next(scan(known).permissions(None)).documents)
    deleted = next(scan(known).content(None)).changes.to_pylist()
    assert [(r["op"], r["root_id"]) for r in deleted] == [("delete", first), ("delete", second)]
