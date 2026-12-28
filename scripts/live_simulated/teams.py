"""One post and one reply in a standard Teams channel.

https://learn.microsoft.com/en-us/graph/api/channel-get
https://learn.microsoft.com/en-us/graph/api/channel-list-allmembers
https://learn.microsoft.com/en-us/graph/api/channel-list-messages
"""

import json
from urllib.parse import quote

from ._graph import IDS, graph
from ._provider import ALICE, INDEXER

TEAM = "fbe2bf47-16c8-47cf-b4a5-4b9b187c508b"
CHANNEL = "19:4a95f7d8db4c4e7fae857bcebe0623e6@thread.tacv2"
TENANT = "2432b57b-0abd-43db-aa7b-16eadd115d34"


def _typed(kind, **fields):
    return {"@odata.type": f"#microsoft.graph.{kind}", **fields}


def _message(identity, text, parent=None):
    user = _typed(
        "teamworkUserIdentity",
        id=IDS[INDEXER],
        displayName="Indexer",
        userIdentityType="aadUser",
    )
    return {
        "@odata.type": "#microsoft.graph.chatMessage",
        "id": identity,
        "replyToId": parent,
        "etag": identity,
        "messageType": "message",
        "createdDateTime": "2026-03-01T10:00:00.395Z",
        "lastModifiedDateTime": "2026-03-01T10:00:00.395Z",
        "lastEditedDateTime": None,
        "deletedDateTime": None,
        "subject": None,
        "summary": None,
        "chatId": None,
        "importance": "normal",
        "locale": "en-us",
        "webUrl": f"https://teams.microsoft.com/l/message/{quote(CHANNEL, safe='')}/{identity}"
        f"?groupId={TEAM}&tenantId={TENANT}&createdTime={identity}"
        f"&parentMessageId={parent or identity}",
        "policyViolation": None,
        "eventDetail": None,
        "from": _typed("chatMessageFromIdentitySet", application=None, device=None, user=user),
        "body": _typed("itemBody", contentType="html", content=f"<div>{text}</div>"),
        "channelIdentity": _typed("channelIdentity", teamId=TEAM, channelId=CHANNEL),
        "attachments": [],
        "mentions": [],
        "reactions": [],
        "messageHistory": [],
    }


def fixture(work, marker):
    base = f"/v1.0/teams/{TEAM}/channels/{CHANNEL}"
    post, reply = "1772359200395", "1772359260004"
    channel = _typed("channel", id=CHANNEL, tenantId=TENANT, membershipType="standard")
    # The example of July 2025 has the role "Member", today's has no role for a member.
    member = {
        "@odata.type": "#microsoft.graph.aadUserConversationMember",
        "id": "MmFiOWM3OTYtMjkwMi00NWY4LWI3MTItN2M1YTYzY2Y0MWM0",
        "roles": ["Member"],
        "displayName": "Alice",
        "userId": IDS[ALICE],
        "email": "alice@example.com",
        "tenantId": TENANT,
    }
    thread = dict(_message(post, marker), replies=[_message(reply, "Thanks", post)])
    return graph(
        {"team_id": TEAM, "channel_id": CHANNEL},
        {
            base: ({"$select": "id,tenantId,membershipType"}, channel),
            base + "/allMembers": ({}, {"@odata.count": 1, "value": [member]}),
            base + "/messages": ({"$top": "50", "$expand": "replies"}, {"value": [thread]}),
        },
        denied=(403, "Forbidden"),
    )


def check_thread(cli, hits, marker):
    [hit] = hits
    messages = [
        {
            "id": 0,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "live-connectors", "version": "1"},
            },
        },
        {"method": "notifications/initialized"},
        {
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "fetch",
                "arguments": {"uri": hit["source_uri"]},
            },
        },
    ]
    stdin = "".join(json.dumps(dict(m, jsonrpc="2.0")) + "\n" for m in messages)
    result = cli("reader", "serve", stdin=stdin.encode())
    document = json.loads(result.splitlines()[-1])["result"]["structuredContent"]["documents"][0]
    byline = "Indexer · 2026-03-01T10:00:00.395Z\n"
    if byline + marker not in hit["content"] or [r["text"] for r in document["records"]] != [
        byline + marker,
        byline + "Thanks",
    ]:
        raise AssertionError("missing Teams message author or time")
