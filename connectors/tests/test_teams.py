"""Microsoft Teams channel scans through the installed provider and a loopback Graph."""

from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import testkit

TEAM = "c5016ea0-d0a7-42db-aa67-463aea143149"
CHANNEL = "19:abc@thread.tacv2"
BASE = f"/v1.0/teams/{TEAM}/channels/{CHANNEL}"
PATH = BASE + "/messages"
TENANT = "33333333-3333-4333-8333-333333333333"
ALICE = "44444444-4444-4444-8444-444444444444"
BOB = "55555555-5555-4555-8555-555555555555"
ROOT = f"teams:{TEAM}:{CHANNEL}"
STAMP = "2026-03-01T10:00:00Z"


def message(identity, parent=None):
    return {
        "id": identity,
        "channelIdentity": {"teamId": TEAM, "channelId": CHANNEL},
        "replyToId": parent,
        "messageType": "message",
        "deletedDateTime": None,
        "subject": None if parent else "Přehled",
        "body": {"contentType": "html", "content": "<p>修<b>正</b> &amp; 🦊</p>"},
        "lastModifiedDateTime": STAMP,
        "webUrl": f"https://teams.microsoft.com/l/message/19%3Aabc%40thread.tacv2/{identity}",
    }


@pytest.fixture
def teams(monkeypatch):
    for token in ("primary", "alice", "bob"):
        monkeypatch.setenv("FYRR_TEAMS_" + token.upper(), token)
    view = {}
    reply = {**message("81", "7"), "body": {"contentType": "text", "content": "<OK>"}}

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            auth = self.headers.get("Authorization")
            if auth not in ("Bearer primary", "Bearer alice", "Bearer bob"):
                return self.send_json(401, {})
            alice = auth == "Bearer alice"
            bob = auth == "Bearer bob"
            state = view if alice else {}
            link = server.endpoint + url.path + "?$skiptoken=next%2B"
            if url.path == "/v1.0/me" and (alice or bob):
                return self.send_json(
                    200,
                    {
                        "id": ALICE if alice else BOB,
                        "accountEnabled": True,
                        "userType": "Member",
                        **state.get("me", {}),
                    },
                )
            if url.path == BASE:
                return self.send_json(
                    200,
                    {
                        "id": CHANNEL,
                        "membershipType": state.get("channel", "standard"),
                        "tenantId": TENANT,
                    },
                )
            if url.path == BASE + "/allMembers":
                member = {
                    "@odata.type": "#microsoft.graph.aadUserConversationMember",
                    "tenantId": TENANT,
                    "roles": [],
                    "userId": ALICE,
                    **state.get("member", {}),
                }
                if not url.query:
                    return self.send_json(200, {"value": [member], "@odata.nextLink": link})
                if state.get("partial"):
                    return self.send_json(200, {"value": [], "truncated": True})
                return self.send_json(200, {"value": [dict(member, userId=BOB, roles=["owner"])]})
            match url.path.removeprefix(PATH), parse_qs(url.query):
                case "", {"$top": ["50"]}:
                    items = [
                        *([] if bob else [message("7")]),
                        {**message("9"), "deletedDateTime": STAMP},
                        {**message("10"), "messageType": "unknownFutureValue"},
                        {**message("11"), "@odata.type": "#microsoft.graph.targetedChatMessage"},
                    ]
                case "/7/replies", {"$top": ["50"]}:
                    items = [
                        {**message("78", "7"), "messageType": "systemEventMessage"},
                        {**message("79", "7"), "deletedDateTime": STAMP},
                        {**message("80", "7"), "recipient": {}},
                        {**message("82", "7"), "policyViolation": {}},
                    ]
                case "", {"$skiptoken": ["next+"]}:
                    return self.send_json(200, {"value": [message("8")]})
                case "/7/replies", {"$skiptoken": ["next+"]}:
                    if state.get("denied"):
                        return self.send_json(403, {})
                    return self.send_json(200, {"value": [{**reply, **state.get("reply", {})}]})
                case "/8/replies", {"$top": ["50"]}:
                    item = message("81", "8")
                    if bob:
                        item["body"]["content"] = "redacted"
                    return self.send_json(200, {"value": [item]})
                case _:
                    return self.send_json(400, {})
            self.send_json(200, {"value": items, "@odata.nextLink": link})

    with Serving(Handler) as server:

        def sync(kind, permissions="fixed", *, alice=None, **changes):
            view.clear()
            view.update(alice or {})
            reply.update(changes)
            return testkit.run_sync(
                "teams",
                kind,
                settings={
                    "access_token": {"env": "FYRR_TEAMS_PRIMARY"},
                    "api_endpoint": server.endpoint,
                    "profiles": [
                        {"user_id": ALICE, "access_token": {"env": "FYRR_TEAMS_ALICE"}},
                        {"user_id": BOB, "access_token": {"env": "FYRR_TEAMS_BOB"}},
                    ],
                },
                permissions=permissions,
                scope={"team_id": TEAM.upper(), "channel_id": CHANNEL},
                readers=["grp:ops"],
            )

        yield sync, "graph:" + urlsplit(server.endpoint).netloc + ":"


def test_channel_posts_and_replies(teams):
    sync, _ = teams
    changes = sync("content").documents[0]["body"]["changes"]
    roots = [f"{ROOT}:{suffix}" for suffix in ("7", "7:81", "8", "8:81")]
    assert [row["root_id"] for row in changes] == roots
    assert all(row["readers"] == ["grp:ops"] for row in changes)
    assert changes[0]["sections"][0]["text"] == "Přehled\n\n修正 & 🦊"
    assert changes[1]["sections"][0]["text"] == "Teams message 81\n\n<OK>"
    assert changes[1]["metadata"] == {
        "source_type": "teams-message",
        "source_uri": message("81", "7")["webUrl"],
        "title": "Teams message 81",
        "project": CHANNEL,
        "updated_at": STAMP,
        "labels": [],
    }
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == roots


@pytest.mark.parametrize(
    ("changes", "error"),
    [
        (
            {"channelIdentity": {"teamId": TEAM, "channelId": "19:other@thread.tacv2"}},
            "scope_mismatch",
        ),
        ({"webUrl": message("82")["webUrl"]}, "scope_mismatch"),
        ({"replyToId": "8"}, "scope_mismatch"),
        ({"id": "../9"}, "message_invalid"),
        ({"body": {"contentType": "text", "content": None}}, "message_invalid"),
        ({"deletedDateTime": "invalid"}, "timestamp_invalid"),
    ],
)
def test_invalid_reply_aborts_listing(teams, changes, error):
    with pytest.raises(ValueError, match=f"^teams_{error}$"):
        teams[0]("reconcile", **changes)


def test_teams_enabled_channel_members_only(teams):
    sync, prefix = teams
    a, b = "usr:" + prefix + ALICE, "usr:" + prefix + BOB
    expected = {"7": [a], "7:81": [a], "8": [a, b], "8:81": [a]}

    def grants(**view):
        docs = sync("permissions", "sync", alice=view).documents[0]["body"]["documents"]
        return {doc["root_id"].removeprefix(ROOT + ":"): list(doc["readers"]) for doc in docs}

    for channel in ("standard", "private", "shared"):
        assert grants(channel=channel) == expected
    for member in (
        {"visibleHistoryStartDateTime": None},
        {"visibleHistoryStartDateTime": "0001-01-01T00:00:00Z"},
        {"roles": ["Member"]},
        {"roles": ["owner"]},
        {"roles": ["Owner"]},
    ):
        assert grants(member=member) == expected, member
    assert grants(reply={"subject": "changed"}) == {
        k: v for k, v in expected.items() if k != "7:81"
    }
    for view in (
        {"me": {"id": BOB}},
        {"me": {"accountEnabled": False}},
        {"me": {"userType": "Guest"}},
        {"channel": "unknownFutureValue"},
        {"channel": "private", "member": {"userId": BOB}},
        {"channel": "shared", "member": {"@microsoft.graph.originalSourceMembershipUrl": "x"}},
        {"member": {"tenantId": TEAM}},
        {"member": {"roles": None}},
        {"member": {"roles": ["guest"]}},
        {"member": {"roles": ["Guest"]}},
        {"member": {"roles": ["owner", "guest"]}},
        {"member": {"visibleHistoryStartDateTime": STAMP}},
        {"member": {"visibleHistoryStartDateTime": 0}},
        {"partial": True},
        {"denied": True},
    ):
        assert grants(**view) == {"8": [b]}, view
    users = sync("members", "sync", alice={"denied": True}).documents[0]["body"]["users"]
    assert [(entry["id"], entry["active"]) for entry in users] == [(prefix + BOB, True)]
    changes = sync("content", "sync").documents[0]["body"]["changes"]
    assert all(not row["readers"] for row in changes)
