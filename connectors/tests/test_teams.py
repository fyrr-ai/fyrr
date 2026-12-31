"""Microsoft Teams channel scans through the installed provider and a loopback Graph."""

import json
from dataclasses import asdict, replace
from urllib.parse import parse_qs, quote, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from file_scans import scan as open_scan
from test_onedrive import graph_object

from fyrr_connectors import _http, _snapshot, runtime, testkit
from fyrr_connectors.config import ConfigError

TEAM = "c5016ea0-d0a7-42db-aa67-463aea143149"
CHANNEL = "19:abc@thread.tacv2"
BASE = f"/v1.0/teams/{TEAM}/channels/{CHANNEL}"
PATH = BASE + "/messages"
TENANT = "33333333-3333-4333-8333-333333333333"
ALICE = "44444444-4444-4444-8444-444444444444"
BOB = "55555555-5555-4555-8555-555555555555"
ROOT = f"teams:{TEAM}:{CHANNEL}"
STAMP = "2026-03-01T10:00:00Z"


def message(identity, parent=None, channel=CHANNEL, team=TEAM):
    return {
        "@odata.type": "#microsoft.graph.chatMessage",
        "id": identity,
        "channelIdentity": graph_object("channelIdentity", teamId=team, channelId=channel),
        "replyToId": parent,
        "messageType": "message",
        "deletedDateTime": None,
        "policyViolation": None,
        "subject": None if parent else "Přehled",
        "body": graph_object("itemBody", contentType="html", content="<p>修<b>正</b> &amp; 🦊</p>"),
        "createdDateTime": STAMP,
        "lastModifiedDateTime": STAMP,
        "webUrl": f"https://teams.microsoft.com/l/message/{quote(channel, safe='')}/{identity}",
    }


def listed_channel(identity, kind):
    return graph_object("channel", id=identity, membershipType=kind)


@pytest.fixture
def teams(monkeypatch):
    for token in ("primary", "alice", "bob"):
        monkeypatch.setenv("FYRR_TEAMS_" + token.upper(), token)
    view = {}
    reply = {
        **message("81", "7"),
        "body": graph_object("itemBody", contentType="text", content="<OK>"),
        "from": graph_object(
            "chatMessageFromIdentitySet",
            application=graph_object("identity", displayName="Liška 🦊"),
        ),
        "lastModifiedDateTime": "2026-04-01T10:00:00Z",
    }

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            auth = self.headers.get("Authorization")
            if auth not in ("Bearer primary", "Bearer alice", "Bearer bob"):
                return self.send_json(401, {})
            answers = view.get("answers", {}).get(auth.removeprefix("Bearer "), {})
            if url.path in answers:
                return self.send_json(200, answers[url.path])
            alice = auth == "Bearer alice"
            bob = auth == "Bearer bob"
            state = view if alice else {}
            link = server.endpoint + url.path + "?$skiptoken=next%2B"
            if url.path == "/v1.0/me" and (alice or bob):
                return self.send_json(
                    200,
                    {
                        "@odata.type": "#microsoft.graph.user",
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
                        "@odata.type": "#microsoft.graph.channel",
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
                case "", {"$top": ["50"], "$expand": ["replies"]}:
                    post = dict(message("7"), **view["post"])
                    post["from"] = graph_object(
                        "chatMessageFromIdentitySet",
                        user=graph_object("teamworkUserIdentity", displayName="Jiří"),
                    )
                    post["replies@odata.nextLink"] = link.replace("?", "/7/replies?")
                    post["replies"] = [
                        {**message("78", "7"), "messageType": "systemEventMessage"},
                        {**message("79", "7"), "deletedDateTime": STAMP},
                        {**message("82", "7"), "policyViolation": {}},
                        {
                            **message("83", "7"),
                            "from": graph_object("chatMessageFromIdentitySet", user=None),
                        },
                    ]
                    items = [
                        *([] if bob else [post]),
                        {**message("9"), "deletedDateTime": STAMP, "replies": [message("90", "9")]},
                        {**message("10"), "messageType": "unknownFutureValue"},
                        {**message("11"), "@odata.type": "#microsoft.graph.targetedChatMessage"},
                    ]
                case "", {"$skiptoken": ["next+"]}:
                    item = message("81", "8")
                    if bob and not view.get("visible"):
                        item["body"]["content"] = "redacted"
                    return self.send_json(200, {"value": [dict(message("8"), replies=[item])]})
                case "/7/replies", {"$skiptoken": ["next+"]}:
                    if state.get("denied"):
                        return self.send_json(403, {})
                    return self.send_json(200, {"value": [{**reply, **state.get("reply", {})}]})
                case _:
                    return self.send_json(400, {})
            self.send_json(200, {"value": items, "@odata.nextLink": link})

    with Serving(Handler) as server:

        def sync(
            kind,
            permissions="fixed",
            *,
            alice=None,
            post=None,
            answers=None,
            channel=CHANNEL,
            limits=testkit.DEFAULT_LIMITS,
            **changes,
        ):
            view.clear()
            view.update(alice or {})
            view["post"] = post or {}
            view["answers"] = answers or {}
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
                limits=limits,
                scope={"team_id": TEAM.upper()} | ({"channel_id": channel} if channel else {}),
                readers=["grp:ops"],
            )

        yield sync, "graph:" + urlsplit(server.endpoint).netloc + ":"


def test_channel_posts_and_replies(teams):
    sync, _ = teams
    changes = sync("content").documents[0]["body"]["changes"]
    roots = [f"{ROOT}:{suffix}" for suffix in ("7", "8")]
    assert [row["root_id"] for row in changes] == roots
    assert all(row["readers"] == ["grp:ops"] for row in changes)
    post, bot, deleted_account = changes[0]["sections"]
    assert post["text"] == f"Jiří · {STAMP}\nPřehled\n\n修正 & 🦊"
    assert bot["text"] == f"Liška 🦊 · {STAMP}\n<OK>"
    for index, (section, author, identity) in enumerate(
        [(post, "Jiří", "7"), (bot, "Liška 🦊", "81"), (deleted_account, "unknown", "83")]
    ):
        assert section["text"].startswith(f"{author} · {STAMP}\n")
        assert section["location"] == {
            "kind": "message",
            "label": f"{message(identity)['webUrl']} · {author} · {STAMP}",
            "index": index,
        }
    assert "unknown" in changes[1]["sections"][0]["location"]["label"]
    assert changes[0]["metadata"] == {
        "source_type": "teams-message",
        "source_uri": message("7")["webUrl"],
        "title": "Přehled",
        "project": CHANNEL,
        "updated_at": "2026-04-01T10:00:00Z",
        "labels": [],
    }
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == roots


@pytest.mark.parametrize(
    ("changes", "error"),
    [
        (
            {
                "channelIdentity": graph_object(
                    "channelIdentity", teamId=TEAM, channelId="19:other@thread.tacv2"
                )
            },
            "scope_mismatch",
        ),
        ({"webUrl": message("82")["webUrl"]}, "scope_mismatch"),
        ({"replyToId": "8"}, "scope_mismatch"),
        ({"id": "../9"}, "message_invalid"),
        ({"body": graph_object("itemBody", contentType="text", content=1)}, "message_invalid"),
        ({"deletedDateTime": "invalid"}, "timestamp_invalid"),
    ],
)
def test_invalid_reply_aborts_listing(teams, changes, error):
    with pytest.raises(ValueError, match=f"^teams_{error}$"):
        teams[0]("reconcile", **changes)


def test_teams_enabled_channel_members_only(teams):
    sync, prefix = teams
    a, b = "usr:" + prefix + ALICE, "usr:" + prefix + BOB
    expected = {"7": [a], "8": [a]}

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
    assert grants(visible=True) == {"7": [a], "8": [a, b]}
    assert grants(reply={"subject": "changed"}) == {"8": [a]}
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
        assert grants(**view, visible=True) == {"8": [b]}, view
    users = sync("members", "sync", alice={"denied": True, "visible": True}).documents[0]["body"][
        "users"
    ]
    assert [(entry["id"], entry["active"]) for entry in users] == [(prefix + BOB, True)]
    changes = sync("content", "sync").documents[0]["body"]["changes"]
    assert all(not row["readers"] for row in changes)


def test_whole_team(monkeypatch):
    monkeypatch.setenv("FYRR_TEAMS_PRIMARY", "primary")
    channels = [CHANNEL, "19:xyz@thread.tacv2"]
    calls = []
    broken = None

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            calls.append(url.path)
            if url.path == BASE.rsplit("/", 1)[0]:
                if broken == "channels":
                    return self.send_json(200, {"value": [], "partial": True})
                return self.send_json(
                    200,
                    {
                        "value": [
                            *[listed_channel(c, "standard") for c in channels],
                            listed_channel("19:p@thread.tacv2", "private"),
                            listed_channel("19:s@thread.tacv2", "shared"),
                            listed_channel("19:u@thread.tacv2", "unknownFutureValue"),
                            listed_channel("19:t@thread.tacv2", "unTyped"),
                        ]
                    },
                )
            channel = url.path.split("/")[-2]
            if channel not in channels or parse_qs(url.query) != {
                "$top": ["50"],
                "$expand": ["replies"],
            }:
                return self.send_json(400, {})
            posts = [dict(message(str(i), channel=channel), replies=[]) for i in range(50)]
            if broken == "replies":
                posts[0]["replies"] = None
            if broken == "short":
                posts[0]["replies@odata.count"] = 1
            if broken == "link":
                posts[0]["replies@odata.nextLink"] = server.endpoint + PATH + "?x=y"
            if broken == "messages":
                return self.send_json(200, {"value": [], "truncated": True})
            self.send_json(200, {"value": posts})

    with Serving(Handler) as server:
        source = dict(
            source_id="teams",
            provider="teams",
            permissions="fixed",
            readers=["grp:ops"],
            scope={"team_id": TEAM},
            limits=asdict(testkit.DEFAULT_LIMITS),
            settings={
                "api_endpoint": server.endpoint,
                "access_token": {"env": "FYRR_TEAMS_PRIMARY"},
            },
        )
        with pytest.raises(ConfigError, match=r'channel_id.*required with permissions = "sync"'):
            runtime.open_connector(dict(source, permissions="sync"))

        known = {}

        def scan():
            chunks = iter([list(known.items())])
            connector = runtime.open_connector(
                source, revision_view=(lambda roots: known, lambda: next(chunks, []))
            )
            for batch in connector.content(None):
                assert len(batch.cursor.encode()) <= 16384
                yield from batch.changes.to_pylist()

        known.update((row["root_id"], row["source_revision"]) for row in scan())
        assert len(known) == 100 and len(calls) == 3
        calls.clear()
        assert not list(scan()) and len(calls) == 3
        channels[0] = "19:new@thread.tacv2"
        for broken in ("channels", "messages", "replies", "short", "link"):
            with pytest.raises(ValueError, match=r"graph_(response|next_link)_invalid"):
                for row in scan():
                    assert row["op"] != "delete", broken
        broken = None
        changes = list(scan())
        assert {r["root_id"] for r in changes if r["op"] == "delete"} == {
            f"{ROOT}:{i}" for i in range(50)
        }
        assert {r["root_id"] for r in changes if r["op"] == "upsert"} == {
            f"teams:{TEAM}:{channels[0]}:{i}" for i in range(50)
        }


TEAMS = "/v1.0/teams"
OTHER = "aa016ea0-d0a7-42db-aa67-463aea143149"
SECOND = "19:xyz@thread.tacv2"


@pytest.fixture
def organization(monkeypatch):
    monkeypatch.setenv("FYRR_TEAMS_PRIMARY", "primary")
    monkeypatch.setattr(_http.time, "sleep", lambda _: None)
    calls = []
    answers = {
        TEAMS: {"value": [{"id": TEAM, "displayName": "Engineering ČR", "visibility": "Public"}]},
        f"{TEAMS}/{TEAM}/channels": {"value": [listed_channel(CHANNEL, "standard")]},
        PATH: {"value": [dict(message("7"), replies=[])]},
    }

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            key = self.path if "$skiptoken" in url.query else url.path
            calls.append(key)
            data = answers.get(key, 400)
            if isinstance(data, list):
                data = data.pop(0)
            if isinstance(data, int):
                return self.send_json(data, {})
            self.send_json(200, data)

    with Serving(Handler) as server:
        settings = {
            "api_endpoint": server.endpoint,
            "access_token": {"env": "FYRR_TEAMS_PRIMARY"},
        }
        yield settings, answers, calls


def changes(connector):
    return [row for batch in connector.content(None) for row in batch.changes.to_pylist()]


def test_public_teams(organization):
    settings, answers, calls = organization
    first = answers[TEAMS]
    next_page = TEAMS + "?$skiptoken=next%2B"
    first["@odata.nextLink"] = settings["api_endpoint"] + next_page
    teams = answers[next_page] = {"value": []}
    for i, visibility in enumerate(("private", "hiddenMembership", None, "unknown", "public ")):
        team = {"id": f"{i:08d}" + TEAM[8:], "displayName": f"Engineering {i}"}
        if visibility is not None:
            team["visibility"] = visibility
        teams["value"].append(team)
    teams["value"].append({"id": TENANT, "displayName": "Social Club", "visibility": "public"})
    channels = f"{TEAMS}/{TEAM}/channels"
    answers[channels]["value"].extend(
        [
            listed_channel("19:p@thread.tacv2", "private"),
            listed_channel("19:s@thread.tacv2", "shared"),
            {"id": "19:u@thread.tacv2"},
        ]
    )
    answers[PATH]["value"][0]["body"]["content"] = "<p>明日\ud83e!</p>"
    [legacy] = changes(open_scan("teams", settings, {"team_id": TEAM.upper()}, {}))
    assert calls == [channels, PATH]
    assert legacy["root_id"] == f"{ROOT}:7"
    assert legacy["source_revision"] == (
        "dd2ac4cecfe67c752ef033adcdad7fee74b6d6ee9638884e1dd94646c791ecaa"
    )
    assert legacy["sections"][0]["text"].endswith("明日?!")
    scope = {"teams": ["*"], "exclude": ["Social*"]}
    calls.clear()
    assert changes(open_scan("teams", settings, scope, {})) == [legacy]
    assert calls == [TEAMS, next_page, channels, PATH]
    known = {legacy["root_id"]: legacy["source_revision"]}
    legal = {"id": OTHER, "displayName": "[Legal] Cases", "visibility": "public"}
    teams["value"].append(legal)
    answers[channels]["value"].append(listed_channel(SECOND, "standard"))
    answers[PATH.replace(CHANNEL, SECOND)] = {
        "value": [dict(message("8", channel=SECOND), replies=[])]
    }
    answers[channels.replace(TEAM, OTHER)] = {"value": [listed_channel(CHANNEL, "standard")]}
    answers[PATH.replace(TEAM, OTHER)] = {"value": [dict(message("7", team=OTHER), replies=[])]}
    new = changes(open_scan("teams", settings, scope, known))
    assert {row["root_id"] for row in new} == {
        f"teams:{TEAM}:{SECOND}:8",
        f"teams:{OTHER}:{CHANNEL}:7",
    }
    for pattern in ("Engineering*", "Engineering ČR"):
        assert changes(open_scan("teams", settings, {"teams": [pattern]}, known)) == new[:1]
    first["value"][0]["displayName"] = "L Cases"
    excluded = dict(scope, exclude=["Social*", "[Legal] Cases"])
    assert changes(open_scan("teams", settings, excluded, known)) == new[:1]
    for pattern in ("[Legal] Cases", "[Legal]*"):
        assert changes(open_scan("teams", settings, {"teams": [pattern]}, {})) == new[1:]
    legal["displayName"] = "Legal Cases 2027"
    for selection in (excluded, {"teams": ["? Cases"]}):
        calls.clear()
        with pytest.raises(ValueError, match="teams_scope_mismatch"):
            changes(open_scan("teams", settings, selection, known))
        assert calls == [TEAMS, next_page]
    known.update((row["root_id"], row["source_revision"]) for row in new)
    # A team absent from just one complete list still owns both threads.
    answers[TEAMS] = [dict(first, value=[]), first]
    assert not changes(open_scan("teams", settings, scope, known))
    answers[TEAMS] = first
    first["value"][0]["visibility"] = "private"
    calls.clear()
    rows = changes(open_scan("teams", settings, scope, known))
    assert calls.count(TEAMS) == calls.count(next_page) == 2 and channels not in calls
    assert {(row["op"], row["root_id"]) for row in rows} == {
        ("delete", f"{ROOT}:7"),
        ("delete", f"teams:{TEAM}:{SECOND}:8"),
    }
    first["value"].clear()
    assert changes(open_scan("teams", settings, scope, known)) == rows
    teams["@odata.count"] = 20
    with pytest.raises(ValueError, match="graph_response_invalid"):
        changes(open_scan("teams", settings, scope, known))
    answers[next_page] = 403
    with pytest.raises(ValueError, match="http_failure"):
        changes(open_scan("teams", settings, scope, known))


@pytest.mark.parametrize(
    ("team_error", "channel_error"),
    [(403, 500), (500, 403), (404, 500), ({"value": []}, 403), ({"value": [{"id": CHANNEL}]}, 403)],
)
def test_unread_teams_and_channels(organization, team_error, channel_error):
    settings, answers, calls = organization
    scope = {"teams": ["*"]}
    answers[TEAMS]["value"].append({"id": OTHER, "displayName": "Sales", "visibility": "public"})
    answers[f"{TEAMS}/{OTHER}/channels"] = team_error
    empty = "19:empty@thread.tacv2"
    for channel, answer in ((SECOND, channel_error), (empty, {"value": []})):
        answers[f"{TEAMS}/{TEAM}/channels"]["value"].append(listed_channel(channel, "standard"))
        answers[PATH.replace(CHANNEL, channel)] = answer
    held = {f"teams:{OTHER}:{CHANNEL}:7", f"teams:{TEAM}:{SECOND}:7", f"teams:{TEAM}:{empty}:7"}
    known = dict.fromkeys(held | {f"{ROOT}:8"}, "old")
    connector = open_scan("teams", settings, scope, known)
    assert [(row["op"], row["root_id"]) for row in changes(connector)] == [
        ("upsert", f"{ROOT}:7"),
        ("delete", f"{ROOT}:8"),
    ]
    reason = "not_found" if team_error == 404 else "forbidden"
    assert connector._unread_counts() == {reason: 1, "transient_failure": 2}
    calls.clear()
    [listing] = open_scan("teams", settings, scope, known).listing(None)
    assert calls.count(TEAMS) == 2
    assert listing.complete and set(listing.root_ids) == held | {f"{ROOT}:7"}
    result = testkit.run_sync("teams", "reconcile", settings=settings, scope=scope)
    assert not result.documents[-1]["body"]["complete"]
    error = "transient_failure" if channel_error == 500 else "http_failure"
    with pytest.raises(ValueError, match=error):
        changes(open_scan("teams", settings, {"team_id": TEAM, "channel_id": SECOND}, {}))


def test_team_selection_and_limits(organization, monkeypatch):
    settings, answers, calls = organization
    scope = {"teams": ["*"]}
    for invalid in (
        {},
        {"teams": []},
        {"teams": [" "]},
        dict(scope, team_id=TEAM),
        dict(scope, channel_id=CHANNEL),
        {"team_id": TEAM, "exclude": ["*"]},
    ):
        with pytest.raises(ConfigError):
            open_scan("teams", settings, invalid, {})
    with pytest.raises(ConfigError, match="fixed"):
        open_scan("teams", settings, scope, {}, readers=())
    team = answers[TEAMS]["value"][0]
    team["displayName"] = "Legal Cases 2027"
    for selection in ({"teams": ["Typo"]}, dict(scope, exclude=["Legal Cases"])):
        calls.clear()
        with pytest.raises(ValueError, match="teams_scope_mismatch"):
            changes(open_scan("teams", settings, selection, {}))
        assert calls == [TEAMS]
    answers[TEAMS]["value"].append(dict(team, id=TEAM.upper()))
    with pytest.raises(ValueError, match="graph_response_invalid"):
        changes(open_scan("teams", settings, scope, {}))
    answers[TEAMS]["value"].pop()
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 2)
        with pytest.raises(ValueError, match="request_limit"):
            changes(open_scan("teams", settings, scope, {}))
    monkeypatch.setattr(_snapshot, "MAX_ENTRIES", 1)
    answers[PATH]["value"].append(dict(message("8"), replies=[]))
    with pytest.raises(ValueError, match="document_limit"):
        changes(open_scan("teams", settings, scope, {}))


def test_thread_quarantine_and_deletion(teams):
    sync, _ = teams
    bylines = sum(len(f"{name} · {STAMP}\n".encode()) for name in ("Jiří", "Liška 🦊", "unknown"))
    limits = replace(testkit.DEFAULT_LIMITS, document_max_bytes=72 + bylines)
    for size, quarantined in [(9, False), (10, True)]:
        first, other = sync(
            "content",
            limits=limits,
            body=graph_object("itemBody", contentType="text", content="🦊" * size),
        ).documents[0]["body"]["changes"]
        assert (first["sections"][0]["text"] == "\0") == quarantined
        assert other["sections"][0]["text"] != "\0"
    for hidden in ({"recipient": {}}, {"deletedDateTime": STAMP}):
        change = sync("content", **hidden).documents[0]["body"]["changes"][0]
        assert len(change["sections"]) == 2 and change["metadata"]["updated_at"] == STAMP


@pytest.mark.parametrize(
    "kind",
    [
        "adaptive",
        "hero",
        "thumbnail",
        "o365connector",
        "table",
        "show-card",
        "rich-text",
        "choices",
        "activity",
    ],
)
def test_card_post(teams, kind):
    card = {"title": "Rozvrh 🦊", "text": "明日"}
    if kind == "adaptive":
        card = {
            "body": [
                {
                    "type": "Container",
                    "items": [
                        {"type": "TextBlock", "text": "Rozvrh 🦊"},
                        {"type": "TextBlock", "text": "明日"},
                    ],
                }
            ]
        }
    content_type = "application/vnd.microsoft.card." + kind
    expected = "Rozvrh 🦊\n明日"
    if kind in ("o365connector", "activity"):
        content_type = "application/vnd.microsoft.teams.card.o365connector"
        card = {"title": "Rozvrh 🦊", "sections": [{"text": "明日"}]}
    if kind == "activity":
        card = {
            "sections": [
                {"activityTitle": "Rozvrh 🦊", "activitySubtitle": "明日", "activityText": "Pátek"}
            ]
        }
        expected += "\nPátek"
    if kind in ("table", "show-card", "rich-text", "choices"):
        content_type = "application/vnd.microsoft.card.adaptive"
    if kind == "rich-text":
        inlines = ["Rozvrh 🦊", {"type": "TextRun", "text": "明日"}]
        card = {"body": [{"type": "RichTextBlock", "inlines": inlines}]}
    elif kind == "choices":
        choice = {"title": "明日", "value": "internal"}
        field = {"type": "Input.ChoiceSet", "id": "day", "label": "Rozvrh 🦊"}
        card = {"body": [dict(field, value="internal", choices=[choice])]}
    elif kind in ("table", "show-card"):
        table = {"type": "Table", "rows": [{"cells": [{"items": [card]}]}]}
        card = {"body": [table]}
        if kind == "show-card":
            card = {"actions": [{"type": "Action.ShowCard", "card": card}]}
    post = dict(
        subject=None,
        body=graph_object(
            "itemBody", contentType="html", content='<attachment id="1"></attachment>'
        ),
        attachments=[
            graph_object(
                "chatMessageAttachment", contentType=content_type, content=json.dumps(card)
            )
        ],
    )
    row = teams[0]("content", post=post).documents[0]["body"]["changes"][0]
    assert row["metadata"]["title"] == "Rozvrh 🦊"
    assert row["sections"][0]["text"] == f"Jiří · {STAMP}\n{expected}"


def test_image_post_title(teams):
    body = graph_object("itemBody", contentType="html", content="<img>")
    post = dict(subject=None, body=body)
    row = teams[0]("content", post=post).documents[0]["body"]["changes"][0]
    assert row["metadata"]["title"] == "Teams message 7"


@pytest.mark.parametrize(
    "broken", ["empty", "no-standard", "channels", "replies", "deleted", "deleted-new-etag"]
)
def test_incomplete_team_cannot_reconcile(monkeypatch, broken):
    monkeypatch.setenv("FYRR_TEAMS_PRIMARY", "primary")

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            link = server.endpoint + url.path + "?$skiptoken=next"
            if url.path == BASE.rsplit("/", 1)[0]:
                private = listed_channel("19:p@thread.tacv2", "private")
                if broken in ("empty", "no-standard"):
                    return self.send_json(200, {"value": [] if broken == "empty" else [private]})
                standard = listed_channel(CHANNEL, "standard")
                if broken == "channels":
                    if url.query == "$skiptoken=next":
                        return self.send_json(200, {"value": [private]})
                    return self.send_json(
                        200,
                        {"value": [standard, private], "@odata.count": 3, "@odata.nextLink": link},
                    )
                return self.send_json(200, {"value": [standard]})
            if url.path == PATH and broken.startswith("deleted"):
                deleted = dict(message("9"), deletedDateTime=STAMP, etag="1")
                if url.query == "$skiptoken=next":
                    if broken == "deleted-new-etag":
                        deleted["etag"] = "2"
                    return self.send_json(200, {"value": [deleted]})
                return self.send_json(
                    200, {"value": [deleted], "@odata.count": 2, "@odata.nextLink": link}
                )
            if url.path == PATH and broken == "replies":
                post = dict(message("7"), replies=[message("81", "7"), message("82", "7")])
                post["replies@odata.count"] = 3
                post["replies@odata.nextLink"] = link.replace("?", "/7/replies?")
                return self.send_json(200, {"value": [post]})
            if url.path == PATH + "/7/replies":
                return self.send_json(200, {"value": [message("82", "7")]})
            self.send_json(200, {"value": []})

    error = "graph_response_invalid"
    if broken in ("empty", "no-standard"):
        error = "teams_channel_invalid"
    elif broken.startswith("deleted"):
        error = "teams_message_invalid"
    with Serving(Handler) as server, pytest.raises(ValueError, match=error):
        testkit.run_sync(
            "teams",
            "reconcile",
            scope={"team_id": TEAM},
            settings={
                "api_endpoint": server.endpoint,
                "access_token": {"env": "FYRR_TEAMS_PRIMARY"},
            },
        )


def test_large_expanded_pages(monkeypatch):
    monkeypatch.setenv("FYRR_TEAMS_PRIMARY", "primary")
    monkeypatch.setattr(_http, "MAX_RESPONSE", 2048)
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            link = server.endpoint + url.path + "?$skiptoken=next%2B"
            calls.append((url.path, query))
            if url.path == PATH + "/8/replies":
                if "$skiptoken" in query:
                    return self.send_json(200, {"value": [message("82", "8")]})
                return self.send_json(200, {"value": [message("81", "8")], "@odata.nextLink": link})
            if "$skiptoken" not in query and query.get("$top") == ["25"]:
                return self.send_json(
                    200,
                    {
                        "value": [dict(message("7"), replies=[])],
                        "@odata.nextLink": link + "&%24top=25&%24expand=replies",
                    },
                )
            if query == {"$skiptoken": ["next+"], "$top": ["1"]}:
                return self.send_json(
                    200,
                    {
                        "value": [message("8")],
                        "@odata.nextLink": server.endpoint + PATH + "?$skiptoken=last&$top=1",
                    },
                )
            if query == {"$skiptoken": ["last"], "$top": ["50"], "$expand": ["replies"]}:
                return self.send_json(200, {"value": [dict(message("9"), replies=[])]})
            self.send_json(200, {"value": [dict(message("8"), replies=[message("81", "8")] * 5)]})

    with Serving(Handler) as server:
        result = testkit.run_sync(
            "teams",
            "content",
            scope={"team_id": TEAM, "channel_id": CHANNEL},
            settings={
                "api_endpoint": server.endpoint,
                "access_token": {"env": "FYRR_TEAMS_PRIMARY"},
            },
        )
    changes = result.documents[0]["body"]["changes"]
    assert [row["root_id"] for row in changes] == [f"{ROOT}:{i}" for i in ("7", "8", "9")]
    assert len(changes[1]["sections"]) == 3
    assert [int(q["$top"][0]) for path, q in calls if path == PATH] == [
        50,
        25,
        25,
        12,
        6,
        3,
        1,
        1,
        50,
    ]


if __name__ == "__main__":
    # diff-vs-main reads the same post and reply with and without expansion.
    import sys

    class Graph(JsonHandler):
        def do_GET(self):
            path = urlsplit(self.path).path
            reply = dict(message("81", "7"), lastModifiedDateTime="2026-04-01T10:00:00Z")
            if path == PATH:
                return self.send_json(200, {"value": [dict(message("7"), replies=[reply])]})
            if path == PATH + "/7/replies":
                return self.send_json(200, {"value": [reply]})
            self.send_json(400, {})

    with Serving(Graph) as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
