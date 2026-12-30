"""Channel selection through the installed Zulip provider and a loopback API."""

import json
from base64 import b64decode
from dataclasses import asdict
from itertools import product
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import jsonschema
import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import _http, _snapshot, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.zulip import connector
from fyrr_connectors.zulip.config import Scope, Settings

MESSAGE = {
    "type": "stream",
    "stream_id": 42,
    "id": 7,
    "subject": "Přehled",
    "content_type": "text/html",
    "content": "<p>修<b>正</b> &amp; 🦊</p>",
    "timestamp": 1700000000,
}
EDIT = {**MESSAGE, "id": 9, "subject": "", "last_edit_timestamp": 1700000060}


@pytest.fixture
def zulip(monkeypatch):
    monkeypatch.setenv("FYRR_ZULIP_API_KEY", "test-key")
    assert connector._COUNT == 100
    monkeypatch.setattr(connector, "_COUNT", 2)
    channel = {
        "stream_id": 42,
        "history_public_to_subscribers": True,
        "is_archived": False,
        "invite_only": True,
    }
    users = [{"user_id": i, "is_active": i != 2, "is_bot": i == 3} for i in range(1, 5)]
    subscribers = [1, 2, 3]
    first = {
        "result": "success",
        "anchor": 0,
        "found_anchor": False,
        "found_oldest": True,
        "found_newest": False,
        "history_limited": False,
        "messages": [{**MESSAGE, "id": 5}, MESSAGE],
    }
    last = {**first, "anchor": 7, "found_oldest": False, "found_newest": True, "messages": [EDIT]}

    passes = []
    calls = []
    streams = {}
    histories = {}
    current = {}
    members = {}
    failures = {}

    def add(key, name, private=False):
        streams[key] = dict(channel, stream_id=key, name=name, invite_only=private)
        histories[key] = [dict(MESSAGE, stream_id=key, content=name)]
        members[key] = [1, 2, 3]

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers.get("Authorization", "")
            if (
                not auth.startswith("Basic ")
                or b64decode(auth[6:]) != b"fyrr-bot@example.org:test-key"
            ):
                return self.send_json(401, {})
            url = urlsplit(self.path)
            calls.append(url.path)
            query = parse_qs(url.query)
            if url.path == "/api/v1/streams":
                return self.send_json(200, {"result": "success", "streams": list(streams.values())})
            if streams and url.path.startswith("/api/v1/streams/"):
                key = int(url.path.split("/")[4])
                if key not in streams:
                    return self.send_json(400, {})
                if url.path.endswith("/members"):
                    if isinstance(members[key], int):
                        return self.send_json(members[key], {})
                    return self.send_json(200, {"result": "success", "subscribers": members[key]})
                return self.send_json(
                    200, {"result": "success", "stream": current.get(key, streams[key])}
                )
            if url.path == "/api/v1/streams/42":
                if passes:
                    history, archived, subscribed = passes.pop(0)
                    channel.update(history_public_to_subscribers=history, is_archived=archived)
                    subscribers[:] = [1, 2, 3] if subscribed else [2, 3]
                return self.send_json(200, {"result": "success", "stream": channel})
            if url.path == "/api/v1/streams/42/members":
                return self.send_json(200, {"result": "success", "subscribers": subscribers})
            if url.path == "/api/v1/users":
                return self.send_json(200, {"result": "success", "members": users})
            if streams and url.path == "/api/v1/messages":
                [narrow] = json.loads(query["narrow"][0])
                key = narrow["operand"]
                assert narrow["operator"] == "channel"
                assert query["num_after"] == ["1000"] and query["include_anchor"] == ["false"]
                anchor = int(query["anchor"][0])
                if status := failures.get((key, anchor)):
                    return self.send_json(status, {}, {"Retry-After": "0"})
                page = [m for m in histories[key] if m["id"] > anchor]
                return self.send_json(
                    200,
                    dict(
                        first,
                        anchor=anchor,
                        found_oldest=not anchor,
                        found_newest=len(page) <= 1000,
                        messages=page[:1000],
                    ),
                )
            if (
                url.path != "/api/v1/messages"
                or json.loads(query.pop("narrow", ["[]"])[0])
                != [{"operator": "channel", "operand": 42}]
                or query.pop("include_anchor", None) != ["false"]
                or query.pop("num_before", None) != ["0"]
                or query.pop("num_after", None) != ["2"]
                or query.pop("apply_markdown", None) != ["true"]
            ):
                return self.send_json(400, {})
            if query == {"anchor": ["0"]}:
                return self.send_json(200, first)
            if query == {"anchor": ["7"]}:
                return self.send_json(200, last)
            self.send_json(400, {})

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "bot_email": "fyrr-bot@example.org",
            "api_key": {"env": "FYRR_ZULIP_API_KEY"},
        }

        def sync(kind, known=None):
            if known is None:
                return testkit.run_sync(
                    "zulip",
                    kind,
                    settings=settings,
                    scope={"stream_id": 42},
                    permissions="fixed",
                    readers=["grp:ops"],
                )
            chunks = iter([list(known.items())])
            return runtime.open_connector(
                dict(
                    source_id="chat",
                    provider="zulip",
                    permissions="sync",
                    settings=settings,
                    scope={"stream_id": 42},
                    limits=asdict(testkit.DEFAULT_LIMITS),
                ),
                revision_view=(lambda roots: known, lambda: next(chunks, [])),
            ).run(kind, None)

        yield (
            sync,
            SimpleNamespace(
                settings=settings,
                first=first,
                last=last,
                channel=channel,
                subscribers=subscribers,
                users=users,
                passes=passes,
                calls=calls,
                add=add,
                streams=streams,
                histories=histories,
                current=current,
                members=members,
                failures=failures,
                scope={"include": ["*"]},
                permissions="fixed",
            ),
        )


def test_channel_messages(zulip):
    sync, api = zulip
    settings = api.settings
    origin = settings["api_endpoint"]
    for field in ("api_endpoint", "bot_email"):
        with pytest.raises(ConfigError, match=field):
            Settings.parse({**settings, field: settings[field] + "\n"})
    api.first["messages"][0]["display_recipient"] = "Vývoj"
    first, middle, last = sync("content").documents[0]["body"]["changes"]
    assert api.calls == ["/api/v1/messages"] * 2
    assert first["attributes"] == ["project_name=Vývoj"]
    api.first["messages"][0]["display_recipient"] = "Nový"
    again = sync("content").documents[0]["body"]["changes"][0]
    assert first["source_revision"] == again["source_revision"]
    roots = ["zulip:42:5", "zulip:42:7", "zulip:42:9"]
    assert [first["root_id"], middle["root_id"], last["root_id"]] == roots
    assert first["readers"] == last["readers"] == ["grp:ops"]
    assert first["sections"][0]["text"] == "Přehled\n\n修正 & 🦊"
    assert first["metadata"]["updated_at"] == "2023-11-14T22:13:20Z"
    assert last["metadata"] == {
        "source_type": "zulip-message",
        "source_uri": f"{origin}/#narrow/channel/42/near/9",
        "title": "Zulip message 9",
        "project": "42",
        "updated_at": "2023-11-14T22:14:20Z",
        "labels": [],
    }
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == roots
    api.last["messages"] = []
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == roots[:2]
    api.first["found_oldest"] = False
    with pytest.raises(ValueError, match="zulip_page_invalid"):
        sync("reconcile")


@pytest.mark.parametrize(
    ("patch", "error"),
    [
        ({"messages": [{**EDIT, "type": "private"}]}, "scope_mismatch"),
        ({"messages": [{**EDIT, "stream_id": 43}]}, "scope_mismatch"),
        ({"messages": [{**EDIT, "id": 6}]}, "message_invalid"),
        ({"messages": [{**EDIT, "content_type": "text/x-markdown"}]}, "message_invalid"),
        ({"messages": [{**EDIT, "last_edit_timestamp": True}]}, "timestamp_invalid"),
        ({"result": "error"}, "page_invalid"),
        ({"anchor": 6}, "page_invalid"),
        ({"history_limited": True}, "page_invalid"),
        ({"found_newest": 1}, "page_invalid"),
        ({"found_newest": False}, "page_invalid"),
        ({"found_anchor": True}, "page_invalid"),
        ({"messages": [EDIT, EDIT]}, "message_invalid"),
        ({"ignored_parameters_unsupported": ["narrow"]}, "page_invalid"),
    ],
)
def test_incomplete_listing_fails(zulip, patch, error):
    sync, api = zulip
    api.last.update(patch)
    with pytest.raises(ValueError, match=f"^zulip_{error}$"):
        sync("reconcile")


def test_zulip_history_is_only_for_active_human_subscribers(zulip):
    run, api = zulip
    api.first.update(found_newest=True, messages=[MESSAGE])
    [batch] = run("content", {})
    [row] = batch.changes.to_pylist()
    root, revision = row["root_id"], row["source_revision"]
    known = {root: revision}
    prefix = "usr:zulip:" + urlsplit(api.settings["api_endpoint"]).netloc + ":"
    token = prefix + "1"
    api.calls.clear()
    [members] = run("members", known)
    assert (
        api.calls
        == ["/api/v1/streams/42", "/api/v1/streams/42/members", "/api/v1/users", "/api/v1/messages"]
        * 2
    )
    assert [user.id for user in members.users] == [token[4:]]

    # Two independent views of the channel must agree on eligibility for the stored text.
    states = list(product((False, True), repeat=3))
    for stored, before, after in product((revision, "stale"), states, states):
        api.passes.extend((before, after))
        allowed = [
            stored == revision and history and not archived and subscribed
            for history, archived, subscribed in (before, after)
        ]
        result = run("permissions", {root: stored})
        if allowed[0] != allowed[1]:
            with pytest.raises(ValueError, match="unstable_permissions"):
                next(result)
        else:
            [batch] = result
            [grant] = batch.documents
            assert grant.root_id == root
            assert grant.readers == ((token,) if allowed[0] else ())
            assert grant.permission_revision.startswith(f"fyrr:proof:v1:{revision}:") == allowed[0]
        assert not api.passes

    api.channel.update(is_archived=False, history_public_to_subscribers=True, invite_only=False)
    api.subscribers[:] = [2, 3, 4]
    [public] = run("permissions", known)
    assert public.documents[0].readers == (prefix + "4",)
    for target, invalid, error in (
        (api.subscribers, True, "subscriber"),
        (api.subscribers, 4, "subscriber"),
        (api.users, api.users[0], "user"),
        (api.users, {"user_id": 5, "is_active": True}, "user"),
    ):
        target.append(invalid)
        with pytest.raises(ValueError, match=f"zulip_{error}_invalid"):
            next(run("permissions", known))
        target.pop()
    for key, invalid in (
        ("stream_id", 43),
        ("history_public_to_subscribers", 1),
        ("is_archived", None),
    ):
        original = api.channel[key]
        api.channel[key] = invalid
        with pytest.raises(ValueError, match="zulip_channel_invalid"):
            next(run("permissions", known))
        api.channel[key] = original


def run(api, known, kind="content"):
    chunks = iter([list(known.items())])
    api.connector = runtime.open_connector(
        dict(
            source_id="chat",
            provider="zulip",
            permissions=api.permissions,
            readers=["grp:ops"] if api.permissions == "fixed" else [],
            settings=api.settings,
            scope=api.scope,
            limits=asdict(testkit.DEFAULT_LIMITS),
        ),
        revision_view=(lambda roots: known, lambda: next(chunks, [])),
    )
    return list(api.connector.run(kind, None))


def rows(api, known):
    return [row for batch in run(api, known) for row in batch.changes.to_pylist()]


def test_stream_selection_and_topics(zulip, monkeypatch):
    _, api = zulip
    api.add(42, "Vývoj")
    api.add(43, "Vývoj-private", private=True)
    api.add(44, "social-lunch")
    api.add(45, "random")
    api.members[42] = []
    api.scope.update(exclude=["social-*", "random"])
    history = api.histories[42] = [dict(MESSAGE, id=i, content="字") for i in range(1, 1001)]
    history[1] = dict(EDIT, id=2, content="other")
    history.append(dict(MESSAGE, id=1001, content="reply", last_edit_timestamp=1700000100))
    topic, other = rows(api, {})
    assert api.calls.count("/api/v1/messages") == 2
    assert topic["project"] == other["project"] == "42"
    assert topic["source_type"] == "zulip-topic"
    assert topic["sections"][0]["text"] == "Přehled" + "\n\n字" * 999 + "\n\nreply"
    assert "other" in other["sections"][0]["text"]
    known = {r["root_id"]: r["source_revision"] for r in (topic, other)}
    api.add(46, "News")
    api.histories[46][0]["subject"] = "Dnes\ud800"
    [new] = rows(api, known)
    assert new["project"] == "46"
    assert new["sections"][0]["text"] == "Dnes?\n\nNews"
    api.scope.update(include=["Vývoj*", "43", "News"], exclude=["42", "News"])
    [private] = rows(api, {})
    assert private["project"] == "43"
    api.scope.update(include=["*"], exclude=["46", "random", "social-*"])
    history.pop(0)
    [edited] = rows(api, known)
    assert edited["root_id"] == topic["root_id"]
    assert edited["source_revision"] != topic["source_revision"]
    with monkeypatch.context() as patch:
        assert _snapshot.MAX_ENTRIES == 100_000
        patch.setattr(_snapshot, "MAX_ENTRIES", 1)
        with pytest.raises(ValueError, match=r"^document_limit$"):
            run(api, {})
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 3)
        with pytest.raises(ValueError, match=r"^request_limit$"):
            run(api, known, "reconcile")
    history[-1]["type"] = "private"
    with pytest.raises(ValueError, match="zulip_scope_mismatch"):
        run(api, {})


@pytest.mark.parametrize("private", [False, True], ids=["made-private", "removed-id"])
def test_fixed_missing_channel(zulip, private):
    _, api = zulip
    api.add(42, "Ops")
    api.add(43, "Staff", private=private)
    if private:
        api.scope["include"].append("43")
    else:
        api.members[43] = []
    known = {r["root_id"]: r["source_revision"] for r in rows(api, {})}
    ops, staff = known

    # Unsubscribing or making an unsubscribed channel private hides it from /streams.
    del api.streams[43]
    if private:
        assert rows(api, known) == []
        assert api.connector._unread_counts() == {"not_found": 1}
        api.scope["include"].remove("43")
    api.calls.clear()
    [deleted] = rows(api, known)
    assert api.calls.count("/api/v1/streams") == 2
    assert (deleted["op"], deleted["root_id"]) == ("delete", staff)
    [listing] = run(api, known, "reconcile")
    assert listing.complete and list(listing.root_ids) == [ops]


def test_stream_selection_fails_closed(zulip):
    _, api = zulip
    for bad in (
        {},
        {"include": []},
        {"include": [""]},
        {"exclude": ["*"]},
        {"stream_id": 42, "include": ["*"]},
        {"stream_id": 42, "exclude": []},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(bad)
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(bad, Scope.json_schema())
    api.add(42, "ops")
    api.add(43, "private", private=True)
    for scope in (
        {"include": ["private"]},
        {"include": ["*", "typo"]},
        {"include": ["*"], "exclude": ["*"]},
    ):
        api.scope = scope
        with pytest.raises(ValueError, match="zulip_channel_invalid"):
            run(api, {})
    api.scope = {"include": ["*"]}
    # The channel became private while its history was being read.
    api.current[42] = dict(api.streams[42], invite_only=True)
    assert rows(api, {}) == []
    assert api.connector._unread_counts() == {"transient_failure": 1}
    api.streams[42]["invite_only"] = 0
    with pytest.raises(ValueError, match="zulip_channel_invalid"):
        run(api, {})


def test_private_stream_grants_and_outages(zulip, monkeypatch):
    _, api = zulip
    monkeypatch.setattr(_http.time, "sleep", lambda _: None)
    api.permissions = "sync"
    api.add(42, "Ops", private=True)
    api.add(43, "Staff", private=True)
    api.members[43] = [4]
    first, second = rows(api, {})
    known = {r["root_id"]: r["source_revision"] for r in (first, second)}
    prefix = "usr:zulip:" + urlsplit(api.settings["api_endpoint"]).netloc + ":"

    def grants():
        [batch] = run(api, known, "permissions")
        return {d.root_id: d.readers for d in batch.documents}

    a, b = known
    assert grants() == {a: (prefix + "1",), b: (prefix + "4",)}
    api.streams[42]["history_public_to_subscribers"] = False
    assert grants() == {a: (), b: (prefix + "4",)}
    api.streams[42]["history_public_to_subscribers"] = True
    api.members[42] = 403
    assert grants() == {a: (), b: (prefix + "4",)}
    api.members[42] = 500
    assert grants() == {b: (prefix + "4",)}
    assert not run(api, known, "members")
    api.members[42] = [1]
    api.histories[42] = [dict(MESSAGE, id=i) for i in range(1, 1002)]
    api.histories[43][0]["content"] = "changed"
    for status in (400, 403, 404, 500):
        api.failures[42, 1000] = status
        [update] = rows(api, known)
        assert update["root_id"] == b and update["op"] == "upsert"
        [listing] = run(api, known, "reconcile")
        assert listing.complete and set(listing.root_ids) == {a, b}
    [message] = api.histories[43]
    api.histories[43] = []
    [deleted] = rows(api, known)
    assert (deleted["op"], deleted["root_id"]) == ("delete", b)
    [listing] = run(api, known, "reconcile")
    assert listing.complete and list(listing.root_ids) == [a]
    api.histories[43] = [message]
    for status in (401, 429, 503):
        api.failures[42, 1000] = status
        with pytest.raises(ValueError, match=r"http_failure|rate_limited|transient_failure"):
            run(api, known)
    # Removing a bot from a private stream also removes it from discovery.
    del api.streams[42]
    [update] = rows(api, known)
    assert update["root_id"] == b
    assert api.connector._unread_counts() == {"not_found": 1}
    api.histories[43][0]["content"] = "Staff"
    assert grants() == {a: (), b: (prefix + "4",)}
