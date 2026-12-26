"""One channel through the installed Zulip provider and a loopback API."""

import json
from base64 import b64decode
from dataclasses import asdict
from itertools import product
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.zulip.config import Settings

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
    monkeypatch.setattr("fyrr_connectors.zulip.connector._COUNT", 2)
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

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers.get("Authorization", "")
            if (
                not auth.startswith("Basic ")
                or b64decode(auth[6:]) != b"fyrr-bot@example.org:test-key"
            ):
                return self.send_json(401, {})
            url = urlsplit(self.path)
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
            query = parse_qs(url.query)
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
    [members] = run("members", known)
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
