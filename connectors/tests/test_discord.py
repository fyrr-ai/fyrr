"""Discord channel scans through the installed provider and a loopback API."""

from dataclasses import asdict
from urllib.parse import parse_qs, urlsplit

import jsonschema
import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import _http, _snapshot, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.discord.config import Scope

PATH = "/api/v10/channels/456"
CHANNEL = {"id": "456", "guild_id": "123", "type": 0}
POST = {
    "id": "103",
    "channel_id": "456",
    "type": 0,
    "content": "Přehled 修正 🦊",
    "timestamp": "2026-03-01T10:00:00Z",
    "edited_timestamp": None,
}
REPLY = {
    **POST,
    "id": "9",
    "type": 19,
    "content": "OK",
    "edited_timestamp": "2026-03-02T10:00:00+00:00",
    "referenced_message": {"content": "outside scope"},
}


@pytest.fixture
def calls():
    return []


@pytest.fixture
def discord(monkeypatch, calls):
    monkeypatch.setenv("FYRR_DISCORD_TOKEN", "test-token")
    probes = []
    responses = {
        PATH: CHANNEL,
        "/api/v10/applications/@me": {"flags": 1 << 19},
        None: [
            POST,
            {**POST, "id": "102", "flags": 1 << 6},
            {**POST, "id": "101", "type": 6},
            {**POST, "id": "100", "content": "", "attachments": [{"filename": "image.jpg"}]},
        ],
        "100": [REPLY],
        "9": [],
    }

    class Handler(JsonHandler):
        def do_GET(self):
            if self.headers.get("Authorization") != "Bot test-token" or not self.headers.get(
                "User-Agent", ""
            ).startswith("DiscordBot ("):
                return self.send_json(401, {})
            calls.append(self.path)
            url = urlsplit(self.path)
            key: str | None = url.path
            if key == f"{PATH}/messages":
                query = parse_qs(url.query, keep_blank_values=True)
                if query.pop("limit", None) != ["100"] or query.keys() - {"before"}:
                    return self.send_json(400, {})
                key = query.get("before", [None])[0]
            elif key.startswith(f"{PATH}/messages/"):
                probes.append(key)
            elif key.endswith("/messages"):
                query = parse_qs(url.query)
                assert query.pop("limit") == ["100"]
                if before := query.get("before"):
                    return self.send_json(200, responses.get((key, before[0]), []))
            elif key.endswith("/threads/archived/public"):
                query = parse_qs(url.query)
                if cursor := query.get("before"):
                    return self.send_json(200, responses[key, cursor[0]])
            if key not in responses:
                return self.send_json(404, {})
            result = responses[key]
            if hasattr(result, "__next__"):
                result = next(result)
            if isinstance(result, tuple):
                return self.send_json(*result)
            self.send_json(200, result)

    with Serving(Handler) as server:

        def sync(kind, user_ids=None, known=None, **selection):
            settings = {"bot_token": {"env": "FYRR_DISCORD_TOKEN"}, "api_endpoint": server.endpoint}
            scope = {"guild_id": "123", "channel_id": "456", "user_ids": user_ids or []}
            if selection:
                scope.pop("channel_id")
                scope.update(selection)
            if known is not None:
                chunks = iter([list(known.items())])
                source = dict(
                    source_id="chat",
                    provider="discord",
                    permissions="fixed" if user_ids is None else "sync",
                    readers=["grp:ops"] if user_ids is None else [],
                    settings=settings,
                    scope=scope,
                    limits=asdict(testkit.DEFAULT_LIMITS),
                )
                return runtime.open_connector(
                    source, revision_view=(lambda roots: known, lambda: next(chunks, []))
                ).run(kind, None)
            return testkit.run_sync(
                "discord",
                kind,
                settings=settings,
                scope=scope,
                permissions="fixed" if user_ids is None else "sync",
                readers=["grp:ops"] if user_ids is None else [],
            )

        yield sync, responses, probes


def test_discord_scope():
    scope = {"guild_id": "123", "channel_id": "456"}
    for invalid in (
        {"guild_id": str(1 << 64)},
        {"channel_id": "456\n"},
        {"user_ids": ["12", "12"]},
        {"user_ids": ["\N{FULLWIDTH DIGIT ONE}"]},
        {"user_ids": [str(1 << 64)]},
        {"user_ids": [str(i + 1) for i in range(65)]},
    ):
        with pytest.raises(ConfigError):
            Scope.parse({**scope, **invalid})

    for invalid in (
        {},
        {"exclude": ["*"]},
        {"include": []},
        {"include": [""]},
        {"channel_id": "456", "include": ["*"]},
        {"channel_id": "456", "exclude": []},
        {"include": ["*"], "exclude": ["x[0]"]},
    ):
        data = {"guild_id": "123", **invalid}
        with pytest.raises(ConfigError):
            Scope.parse(data)
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(data, Scope.json_schema())


def test_channel_messages(discord, calls):
    sync, responses, probes = discord
    first, reply = sync("content").documents[0]["body"]["changes"]
    assert calls == [
        PATH,
        f"{PATH}/messages?limit=100",
        "/api/v10/applications/@me",
        f"{PATH}/messages?limit=100&before=100",
        f"{PATH}/messages?limit=100&before=9",
    ]
    assert [first["source_revision"], reply["source_revision"]] == [
        "ee298d33098f5234e30c198c998f817399f95786a128f091f8587b507b4881fc",
        "06d3053aedaa54ec9da20738b0d1acc86dde4aa41f5db6b58665b0437036d060",
    ]
    roots = ["discord:123:456:103", "discord:123:456:9"]
    assert [first["root_id"], reply["root_id"]] == roots
    assert first["readers"] == reply["readers"] == ["grp:ops"]
    assert first["sections"][0]["text"] == "Discord message 103\n\nPřehled 修正 🦊"
    assert first["metadata"]["updated_at"] == POST["timestamp"]
    assert reply["sections"][0]["text"] == "Discord message 9\n\nOK"
    assert reply["metadata"] == {
        "source_type": "discord-message",
        "source_uri": "https://discord.com/channels/123/456/9",
        "title": "Discord message 9",
        "project": "456",
        "updated_at": "2026-03-02T10:00:00Z",
        "labels": [],
    }
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == roots

    # Even a system message proves the bot can read history.
    responses[None] = [{**POST, "type": 6}]
    responses["103"] = []
    [batch] = sync("content", known={roots[0]: "old"})
    assert batch.changes.to_pylist()[0]["op"] == "delete"
    responses[None] = []
    assert not list(sync("content", known={}))
    assert not probes


@pytest.mark.parametrize(
    ("key", "response", "error"),
    [
        (PATH, {**CHANNEL, "type": 1}, "scope_mismatch"),
        (PATH, {**CHANNEL, "type": 11}, "scope_mismatch"),
        (PATH, {**CHANNEL, "guild_id": "999"}, "scope_mismatch"),
        (PATH, {**CHANNEL, "id": "999"}, "scope_mismatch"),
        ("100", [{**REPLY, "channel_id": "999"}], "scope_mismatch"),
        ("100", [{**REPLY, "guild_id": "999"}], "scope_mismatch"),
        ("100", [{**REPLY, "id": "100"}], "page_invalid"),
        ("100", [{**REPLY, "id": "\N{FULLWIDTH DIGIT NINE}"}], "id_invalid"),
        ("100", {"message": "error"}, "page_invalid"),
        ("100", [{**REPLY, "content": None}], "message_invalid"),
        ("100", [{**REPLY, "edited_timestamp": "2026-03-01"}], "timestamp_invalid"),
        ("/api/v10/applications/@me", {"flags": 0}, "message_content_required"),
    ],
)
def test_incomplete_listing_fails(discord, key, response, error):
    sync, responses, _ = discord
    responses[key] = response
    with pytest.raises(ValueError, match=f"^discord_{error}$"):
        sync("reconcile")


@pytest.mark.parametrize("kind", ["content", "reconcile"])
@pytest.mark.parametrize(
    ("status", "body"),
    [
        (200, POST),
        (403, {"code": 50013}),
        (404, {"code": 10008}),
        (404, {"code": 10003}),
        (404, {"code": "10008"}),
        (404, b"not JSON"),
        (404, b'{"code":10008,"message":NaN}'),
        (404, b'{"code":10003,"code":10008}'),
        (404, b'{"code":10008,"message":"\xed\xa0\x80"}'),
        (401, {}),
        (429, {}),
        (503, {"code": 10008}),
    ],
)
def test_empty_history(discord, kind, status, body):
    sync, responses, probes = discord
    known = {"discord:123:456:103": "old", "discord:123:456:9": "old"}
    probe = f"{PATH}/messages/103"
    responses[probe] = status, body
    responses[None] = []
    if status == 404 and body == {"code": 10008}:
        [batch] = sync(kind, known=known)
        if kind == "content":
            assert [(r["op"], r["root_id"]) for r in batch.changes.to_pylist()] == [
                ("delete", root) for root in known
            ]
        else:
            assert batch.complete and not batch.root_ids
    else:
        batches = []
        with pytest.raises(ValueError, match=r"^discord_history_unverified$"):
            batches.extend(sync(kind, known=known))
        assert not batches
    assert probes == [probe]


@pytest.mark.parametrize("kind", ["content", "reconcile"])
@pytest.mark.parametrize("status", [None, 403, 404])
def test_empty_history_after_scope_change(discord, kind, status):
    sync, responses, probes = discord
    responses[None] = []
    # A full batch from the old scope sorts before the current channel.
    known = {f"discord:123:44:{i + 1}": "old" for i in range(testkit.DEFAULT_LIMITS.max_rows)}
    known["discord:11:456:300"] = "old"
    probe = f"{PATH}/messages/301"
    if status is not None:
        known["discord:123:456:301"] = "current"
        responses[probe] = status, {"code": 10008}
    if status == 403:
        with pytest.raises(ValueError, match=r"^discord_history_unverified$"):
            next(sync(kind, known=known))
    elif kind == "content":
        rows = [r for batch in sync(kind, known=known) for r in batch.changes.to_pylist()]
        assert {r["root_id"] for r in rows if r["op"] == "delete"} == set(known)
    else:
        [batch] = sync(kind, known=known)
        assert batch.complete and not batch.root_ids
    assert probes == ([] if status is None else [probe])


def test_effective_channel_history(discord):
    sync, responses, _ = discord
    guild = "/api/v10/guilds/123"
    view, history = str(1 << 10), str(1 << 16)
    responses[guild] = {
        "id": "123",
        "owner_id": "11",
        "nsfw_level": 0,
        "roles": [
            {"id": role, "permissions": mask}
            for role, mask in [("123", view), ("21", history), ("22", "0"), ("23", "8")]
        ],
    }
    responses[PATH] = {
        **CHANNEL,
        "nsfw": False,
        "permission_overwrites": [
            {"type": 0, "id": "123", "allow": "0", "deny": view},
            {"type": 0, "id": "21", "allow": "0", "deny": view},
            {"type": 0, "id": "22", "allow": view, "deny": "0"},
            {"type": 1, "id": "3", "allow": "0", "deny": history},
            {"type": 1, "id": "4", "allow": view, "deny": "0"},
        ],
    }
    ids = [str(n) for n in range(1, 16)]
    for user in ids:
        roles = {"1": ["21"], "2": ["22"], "4": ["21"], "10": ["23"], "11": []}
        responses[guild + "/members/" + user] = {
            "user": {"id": user, "bot": user == "5", "system": user == "13"},
            "roles": roles.get(user, ["21", "22"]),
            "pending": user == "6",
            "flags": 16 if user == "7" else 0,
        }
    del responses[guild + "/members/8"]  # A departed member returns 404.

    del responses[guild + "/members/14"]["pending"]
    del responses[guild + "/members/15"]["flags"]
    rows = sync("content", ids).documents[0]["body"]["changes"]
    assert all(
        not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1" for row in rows
    )
    known = {row["root_id"]: row["source_revision"] for row in rows}

    def grants():
        [batch] = sync("permissions", ids, known)
        assert [grant.root_id for grant in batch.documents] == sorted(known)
        for grant in batch.documents:
            if grant.readers:
                assert grant.permission_revision.startswith(
                    f"fyrr:proof:v1:{known[grant.root_id]}:"
                )
        return [grant.readers for grant in batch.documents]

    [members] = sync("members", ids, known)
    users = members.users
    expected = ["10", "11", "12", "4", "9"]
    assert [u.id.rsplit(":", 1)[-1] for u in users] == expected
    assert all(
        u.active and u.id.startswith("discord:127.0.0.1:") and ":123:" in u.id for u in users
    )
    readers = tuple("usr:" + u.id for u in users)
    assert grants() == [readers, readers]

    # Revoke the changed message without losing the unchanged reply.
    responses[None][0] = {**POST, "content": "redacted"}
    assert grants() == [(), readers]
    responses[None][0] = POST
    member = guild + "/members/9"
    original = responses.pop(member)
    assert grants() == [readers[:-1]] * 2
    responses[member] = iter([original, {**original, "pending": True}])
    with pytest.raises(ValueError, match="unstable_permissions"):
        grants()
    responses[member] = original
    responses["100"] = iter([[REPLY], {}])
    with pytest.raises(ValueError, match="discord_page_invalid"):
        grants()
    responses["100"] = [REPLY]
    assert grants() == [readers, readers]

    responses[PATH]["nsfw"] = True
    assert grants() == [(), ()]
    responses[PATH]["nsfw"] = False
    responses[guild]["nsfw_level"] = 1
    assert grants() == [(), ()]
    responses[guild]["nsfw_level"] = 0
    responses[guild + "/members/1"]["roles"] = ["123"]
    with pytest.raises(ValueError, match="discord_permission_invalid"):
        grants()
    responses[guild + "/members/1"]["roles"] = ["21"]
    responses[PATH]["permission_overwrites"][0]["allow"] = view
    with pytest.raises(ValueError, match="discord_permission_invalid"):
        grants()
    responses[PATH]["permission_overwrites"][0]["allow"] = "0"
    responses[PATH]["permission_overwrites"][0]["deny"] = "-1"
    with pytest.raises(ValueError, match="discord_permission_invalid"):
        grants()


GUILD = "/api/v10/guilds/123"
ACTIVE = GUILD + "/threads/active"
VIEW = 1 << 10
HISTORY = 1 << 16


def overwrite(key, *, allow=0, deny=0, kind=0):
    return dict(id=key, type=kind, allow=str(allow), deny=str(deny))


def messages(key):
    return f"/api/v10/channels/{key}/messages"


def archive(key):
    return f"/api/v10/channels/{key}/threads/archived/public"


@pytest.fixture
def guild(discord):
    sync, responses, _ = discord
    channels = []
    responses[GUILD] = dict(
        id="123",
        owner_id="99",
        nsfw_level=0,
        roles=[
            dict(id="123", permissions=str(HISTORY)),
            dict(id="77", permissions=str(VIEW | HISTORY)),
        ],
    )
    responses["/api/v10/users/@me"] = {"id": "88", "bot": True}
    for user in ("1", "2", "88"):
        responses[GUILD + "/members/" + user] = dict(
            user=dict(id=user, bot=user == "88"),
            roles=["77"] if user == "88" else [],
            pending=False,
            flags=0,
        )
    responses[GUILD + "/channels"] = channels
    responses[ACTIVE] = {"threads": []}

    def add(key, name, kind=0, private=None):
        rules = [overwrite("123", allow=VIEW)]
        if private:
            rules = [overwrite(private, allow=VIEW, kind=1)]
        channel = dict(
            id=key, guild_id="123", type=kind, name=name, nsfw=False, permission_overwrites=rules
        )
        channels.append(channel)
        responses[f"/api/v10/channels/{key}"] = channel
        responses[archive(key)] = dict(threads=[], has_more=False)
        if kind == 0:
            responses[messages(key)] = [dict(POST, channel_id=key, content=name)]
        return channel

    add("500", "ops")
    add("501", "ops-secret", private="1")
    add("502", "other", private="2")["permission_overwrites"].extend(
        [overwrite("123", deny=VIEW), overwrite("77", allow=VIEW)]
    )
    return sync, responses, add


def test_discovery(guild, calls, monkeypatch):
    sync, responses, add = guild
    social = add("503", "social-games")
    add("504", "dm", 1)
    add("505", "private-thread", 12)
    add("506", "group-dm", 3)
    selection = dict(include=["*"], exclude=["social-*"])
    (first,) = sync("content", **selection).documents[0]["body"]["changes"]
    assert first["metadata"]["project"] == "500"
    assert not any(f"/channels/{i}/" in path for i in range(501, 507) for path in calls)
    known = {first["root_id"]: first["source_revision"]}
    social["name"] = "2024"
    for pattern in ("social-*", "hrz", "0503", str(1 << 64), "2024"):
        calls.clear()
        with pytest.raises(ValueError, match="discord_scope_mismatch"):
            list(sync("content", known=known, include=["*"], exclude=["501", pattern]))
        assert calls == [GUILD, GUILD + "/channels"]
    selection["exclude"] = ["503"]
    social["name"] = "501"  # An explicit ID must not also select a namesake.
    rows = sync("content", include=["*"], exclude=["501"]).documents[0]["body"]["changes"]
    assert {row["metadata"]["project"] for row in rows} == {"500", "503"}
    add("507", "ops-new")
    (batch,) = sync("content", known=known, **selection)
    assert [row["root_id"] for row in batch.changes.to_pylist()] == ["discord:123:507:window:103"]
    rows = sync("content", include=["ops*", "501"], exclude=["507"]).documents[0]["body"]["changes"]
    assert {row["metadata"]["project"] for row in rows} == {"500", "501"}
    for missing in ("ops-secret", "999"):
        with pytest.raises(ValueError, match="discord_scope_mismatch"):
            sync("content", include=["ops", missing])
    with pytest.raises(ValueError, match="discord_scope_mismatch"):
        sync("content", include=["500"], exclude=["500"])
    with monkeypatch.context() as patch:
        patch.setattr(_snapshot, "MAX_ENTRIES", 1)
        with pytest.raises(ValueError, match=r"^document_limit$"):
            sync("content", **selection)
    # A public channel can become private while its history is being read.
    original = responses["/api/v10/channels/500"]
    responses["/api/v10/channels/500"] = dict(original, permission_overwrites=[])
    rows = sync("content", **selection).documents[0]["body"]["changes"]
    assert [row["metadata"]["project"] for row in rows] == ["507"]
    # Without a revision view the listing cannot restore unread roots.
    assert not sync("reconcile", **selection).documents[-1]["body"]["complete"]
    responses["/api/v10/channels/500"] = original
    calls.clear()
    sync("content", **selection)
    # A single pass fits but the second pass must share its request budget.
    monkeypatch.setattr(_http, "MAX_PAGES", len(calls))
    with pytest.raises(ValueError, match=r"^request_limit$"):
        sync("reconcile", **selection)


def test_threads_and_windows(guild, calls):
    sync, responses, add = guild
    add("600", "help", 15)
    thread = dict(type=11, guild_id="123", parent_id="600", id="610", name="Install")
    responses[ACTIVE]["threads"] = [
        thread,
        dict(thread, id="611", type=12, parent_id="500"),
        dict(thread, id="612", parent_id="501"),
    ]
    responses[messages("610")] = [
        dict(POST, id="620", channel_id="610", content="yes"),
        dict(POST, id="610", channel_id="610", content="works?"),
    ]
    stamp = "2026-03-03T00:00:00+00:00"
    responses[archive("500")] = dict(
        threads=[
            dict(thread, id="103", parent_id="500", thread_metadata=dict(archive_timestamp=stamp))
        ],
        has_more=True,
    )
    responses[archive("500"), stamp] = dict(
        threads=[dict(thread, id="101", parent_id="500")], has_more=False
    )
    responses[messages("103")] = [dict(REPLY, id="104", channel_id="103")]
    responses[messages("101")] = [dict(POST, id="102", channel_id="101", content="archived")]
    large = "🦊" * 2048
    responses[messages("500")] = [
        dict(POST, channel_id="500"),
        dict(POST, id="100", channel_id="500", content="second\ud800"),
        dict(POST, id="90", channel_id="500", timestamp="2026-03-01T09:55:00Z", content="first"),
        dict(POST, id="80", channel_id="500", timestamp="2026-03-01T09:49:59Z", content="earlier"),
        dict(POST, id="70", channel_id="500", timestamp="2026-03-01T09:30:01Z", content=large),
        dict(POST, id="60", channel_id="500", timestamp="2026-03-01T09:30:00Z", content=large),
    ]
    rows = sync("content", include=["*"]).documents[0]["body"]["changes"]
    bodies = {r["root_id"]: r["sections"][0]["text"].split("\n\n", 1)[1] for r in rows}
    assert bodies == {
        "discord:123:600:thread:610": "works?\n\nyes",
        "discord:123:500:thread:103": "Přehled 修正 🦊\n\nOK",
        "discord:123:500:thread:101": "archived",
        "discord:123:500:window:90": "first\n\nsecond?",
        "discord:123:500:window:80": "earlier",
        "discord:123:500:window:70": large,
        "discord:123:500:window:60": large,
    }
    assert not any(messages(key) in path for key in ("600", "611", "612") for path in calls)
    known = {row["root_id"]: row["source_revision"] for row in rows}
    responses[messages("610")] = []
    responses[messages("500")][0]["content"] = "new starter"
    responses[messages("103")] = 403, {}
    assert not list(sync("content", known=known, include=["*"]))
    responses[ACTIVE]["threads"] = []
    (listing,) = sync("reconcile", known=known, include=["*"])
    assert set(listing.root_ids) == set(known)


@pytest.mark.parametrize("case", ["deleted", "excluded", "last"])
def test_missing_channel(guild, calls, case):
    sync, responses, add = guild
    selection = dict(include=["501"] if case == "last" else ["*", "501"])
    rows = sync("content", **selection).documents[0]["body"]["changes"]
    known = {row["root_id"]: row["source_revision"] for row in rows}
    responses[GUILD + "/channels"].pop(1)
    if case == "last":
        responses[GUILD + "/channels"].clear()
    probe = "/api/v10/channels/501"
    if case == "excluded":
        responses[probe] = 403, {}
        with pytest.raises(ValueError, match="discord_scope_mismatch"):
            list(sync("content", known=known, include=["*"], exclude=["ops-secret"]))
        selection = dict(include=["*"], exclude=["501"])
        add("503", "501")
        with pytest.raises(ValueError, match="discord_scope_mismatch"):
            list(sync("content", known=known, **selection))
        selection["exclude"].append("503")
    else:
        gone = 404, {"code": 10003}
        for refusal in [
            (403, {"code": 10003}),
            (404, {}),
            (404, {"code": "10003"}),
            (404, b'{"code":10008,"code":10003}'),
        ]:
            responses[probe] = iter([gone, refusal])
            assert not list(sync("content", known=known, **selection))
        responses[probe] = gone
    calls.clear()
    (batch,) = sync("content", known=known, **selection)
    (change,) = batch.changes.to_pylist()
    assert (change["op"], change["root_id"]) == ("delete", "discord:123:501:window:103")
    assert calls.count(GUILD + "/channels") == 2
    assert calls.count(probe) == (0 if case == "excluded" else 2)
    remaining = known.keys() - {change["root_id"]}
    if case == "excluded":
        del known[change["root_id"]]
        assert not list(sync("content", known=known, **selection))
    (listing,) = sync("reconcile", known=known, **selection)
    assert listing.complete and set(listing.root_ids) == remaining


@pytest.mark.parametrize("indexed", [True, False])
def test_exclude_missing_channel(guild, indexed):
    sync, responses, _ = guild
    selection = dict(include=["ops*"], user_ids=["1"], exclude=[] if indexed else ["501"])
    channels = responses[GUILD + "/channels"]
    if not indexed:
        channels.pop(1)
        responses["/api/v10/channels/501"] = 404, {"code": 10003}
    rows = sync("content", **selection).documents[0]["body"]["changes"]
    known = {row["root_id"]: row["source_revision"] for row in rows}
    root = "discord:123:500:window:103"
    (before,) = sync("permissions", known=known, **selection)
    assert any(doc.root_id == root and doc.readers for doc in before.documents)
    channels[0]["permission_overwrites"].append(overwrite("1", deny=VIEW, kind=1))
    if indexed:
        channels.pop(1)
        responses["/api/v10/channels/501"] = 403, {}
        selection["exclude"] = ["501"]
        (batch,) = sync("content", known=known, **selection)
        (change,) = batch.changes.to_pylist()
        assert (change["op"], change["root_id"]) == ("delete", "discord:123:501:window:103")
        del known[change["root_id"]]
    (permissions,) = sync("permissions", known=known, **selection)
    (grant,) = permissions.documents
    assert grant.root_id == root and not grant.readers
    (members,) = sync("members", known=known, **selection)
    assert not members.users
    (listing,) = sync("reconcile", known=known, **selection)
    assert listing.complete and set(listing.root_ids) == set(known)


@pytest.mark.parametrize(
    ("kind", "thread_type", "starter"), [(0, 11, True), (5, 10, True), (0, 11, False)]
)
def test_thread_history(guild, kind, thread_type, starter):
    sync, responses, add = guild
    add("600", "news", kind)
    responses[ACTIVE]["threads"] = [
        dict(type=thread_type, guild_id="123", parent_id="600", id="610", name="post")
    ]
    responses[messages("600")] = [dict(POST, channel_id="600", id="610")] if starter else []
    responses[messages("610")] = [] if starter else [dict(POST, channel_id="610", id="611")]
    selection = dict(include=["600"], user_ids=["1"])
    (row,) = sync("content", **selection).documents[0]["body"]["changes"]
    root = "discord:123:600:thread:610"
    assert row["root_id"] == root
    known = {root: row["source_revision"]}
    assert not list(sync("content", known=known, **selection))
    (permissions,) = sync("permissions", known=known, **selection)
    (members,) = sync("members", known=known, **selection)
    assert [user.id.split(":")[-1] for user in members.users] == ["1"]
    assert permissions.documents[0].readers == ("usr:" + members.users[0].id,)
    responses[messages("600")].insert(0, dict(POST, channel_id="600", id="620"))
    (batch,) = sync("content", known=known, **selection)
    (change,) = batch.changes.to_pylist()
    assert change["root_id"] == "discord:123:600:window:620"


def test_forum_history(guild):
    sync, responses, add = guild
    add("600", "help", 15)
    for tid in ("610", "620", "630"):
        responses[ACTIVE]["threads"].append(
            dict(type=11, guild_id="123", parent_id="600", id=tid, name="post")
        )
        responses[messages(tid)] = [dict(POST, channel_id=tid, id=tid)]
    selection = dict(include=["600"])
    rows = sync("content", **selection).documents[0]["body"]["changes"]
    known = {row["root_id"]: row["source_revision"] for row in rows}
    responses[messages("610")] = []
    responses[messages("620")][0]["content"] = "redacted"
    responses[messages("630")].insert(0, dict(REPLY, channel_id="630", id="631"))
    changes = [r for b in sync("content", known=known, **selection) for r in b.changes.to_pylist()]
    assert [(r["op"], r["root_id"].split(":")[-1]) for r in changes] == [
        ("upsert", "620"),
        ("upsert", "630"),
        ("delete", "610"),
    ]
    assert changes[0]["sections"][0]["text"].endswith("\n\nredacted")
    responses[messages("620")] = responses[messages("630")] = []
    assert not list(sync("content", known=known, **selection))
    (listing,) = sync("reconcile", known=known, **selection)
    assert listing.complete and set(listing.root_ids) == set(known)


@pytest.mark.parametrize("loss", ["empty", "permission", "missing", 403, 404])
def test_unread_channel(guild, loss):
    sync, responses, add = guild
    add("503", "ops-healthy")
    selection = dict(include=["ops*"] if loss == "missing" else ["*"])
    rows = sync("content", **selection).documents[0]["body"]["changes"]
    known = {row["root_id"]: row["source_revision"] for row in rows}
    if loss == "missing":
        responses[GUILD + "/channels"].pop(0)
        responses["/api/v10/channels/500"] = 403, {}
    elif loss == "permission":
        responses[GUILD + "/channels"][0]["permission_overwrites"].append(
            overwrite("88", deny=HISTORY, kind=1)
        )
        responses[messages("500")][0]["content"] = "inaccessible"
    else:
        responses[messages("500")] = [] if loss == "empty" else (loss, {})
    responses[messages("503")][0].update(id="200", content="new")
    changes = [r for b in sync("content", known=known, **selection) for r in b.changes.to_pylist()]
    assert [(r["op"], r["root_id"]) for r in changes] == [
        ("upsert", "discord:123:503:window:200"),
        ("delete", "discord:123:503:window:103"),
    ]
    (listing,) = sync("reconcile", known=known, **selection)
    assert listing.complete and set(listing.root_ids) == {
        "discord:123:500:window:103",
        "discord:123:503:window:200",
    }


def test_private_grants(guild):
    sync, responses, _ = guild
    responses[ACTIVE]["threads"] = [
        dict(type=11, guild_id="123", parent_id="501", id="700", name="staff")
    ]
    responses[messages("700")] = [dict(POST, channel_id="700")]
    selection = dict(include=["*"], user_ids=["1", "2"])
    rows = sync("content", **selection).documents[0]["body"]["changes"]
    assert all(not row["readers"] for row in rows)
    known = {row["root_id"]: row["source_revision"] for row in rows}

    def grants():
        (batch,) = sync("permissions", known=known, **selection)
        return {
            ":".join(doc.root_id.split(":")[2:4]): [r.split(":")[-1] for r in doc.readers]
            for doc in batch.documents
        }

    expected = {
        "500:window": ["1", "2"],
        "501:window": ["1"],
        "501:thread": ["1"],
        "502:window": ["2"],
    }
    assert grants() == expected
    expected["501:window"] = []
    responses[messages("501")] = []
    assert grants() == expected
    expected["501:thread"] = []
    thread = responses[messages("700")]
    responses[messages("700")] = []
    assert grants() == expected
    (listing,) = sync("reconcile", known=known, **selection)
    assert listing.complete and set(listing.root_ids) == set(known)
    responses[messages("700")] = thread
    responses[messages("501")] = 403, {}
    assert grants() == expected
