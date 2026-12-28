"""Graph v1.0 responses of the Microsoft connectors, including the loopback servers."""

import json
import re
from copy import deepcopy
from importlib import import_module
from itertools import product
from pathlib import Path
from urllib.parse import urlsplit

import pytest
import requests
import test_onedrive as od
import test_onenote as note
import test_outlook as ol
import test_outlook_calendar as oc
import test_sharepoint as sp
import test_teams as chat
from fake_http import JsonHandler
from file_scans import scan
from jsonschema import Draft7Validator

from fyrr_connectors import testkit

mail = ol.mail
calendar_graph = oc.graph
onedrive_graph = od.graph
outlook_graph = ol.outlook
onenote_graph = note.graph
sharepoint_graph = sp.graph
teams_graph = chat.teams


def strict(field):
    if field.get("type") == "object":
        field["additionalProperties"] = False
    if field.get("nullable"):
        return {"anyOf": [field, {"type": "null"}]}
    return field


SPEC = json.loads(
    (Path(__file__).parent / "specs/msgraph/responses.json").read_text(), object_hook=strict
)
SCHEMAS = SPEC["components"]["schemas"]
VALIDATOR = Draft7Validator(SPEC)
ROUTES = {
    re.compile(re.sub(r"\{[^}]+\}", "[^/]+", path)): name
    for path, name in SPEC["responses"].items()
}


def validate(path, body, status=200):
    path = urlsplit(path).path.removeprefix("/v1.0").replace("microsoft.graph.", "graph.")
    name = (
        "ODataErrors.ODataError"
        if status >= 400
        else next(name for route, name in ROUTES.items() if route.fullmatch(path))
    )
    if name == "binary":
        assert isinstance(body, bytes)
    else:
        VALIDATOR.evolve(schema=SCHEMAS[name]).validate(body)
    return name


@pytest.fixture
def answers(monkeypatch):
    answers = []
    send = JsonHandler.send_json

    def capture(handler, status, body, *args):
        answers.append((handler.path, deepcopy(body), status))
        send(handler, status, body, *args)

    monkeypatch.setattr(JsonHandler, "send_json", capture)
    yield answers
    for answer in answers:
        validate(*answer)


def fields(schema, obj, selected=()):
    for key, field in schema["properties"].items():
        # A $select projection uses only a subset of the entity schema.
        if key in schema.get("required", []):
            continue
        if key not in obj and key not in selected and key != "@odata.nextLink":
            continue
        yield (key,), False
        if "anyOf" in field:
            yield (key,), True
            field = field["anyOf"][0]
        child = obj.get(key)
        if isinstance(child, list) and child:
            for path, null in fields(SCHEMAS[field["items"]["$ref"].split("/")[-1]], child[0]):
                yield (key, 0, *path), null
        elif isinstance(child, dict):
            for path, null in fields(SCHEMAS[field["$ref"].split("/")[-1]], child):
                yield (key, *path), null


def variants(path, body, selected=()):
    name = validate(path, body)
    for keys, null in fields(SCHEMAS[name], body, selected):
        answer = deepcopy(body)
        target = answer
        for key in keys[:-1]:
            target = target[key]
        if null:
            target[keys[-1]] = None
        else:
            target.pop(keys[-1], None)
        validate(path, answer)
        yield keys, null, answer


def incomplete(keys, null):
    # A missing result array or a continuation with no usable target cannot prove deletion.
    if keys == ("value",):
        return "graph_response_invalid"
    if keys == ("@odata.nextLink",) and null:
        return "graph_next_link_invalid"
    return None


def test_onedrive_optional_fields(onedrive_graph, subtests, answers):
    run, responses, calls = onedrive_graph
    responses[od.CHILDREN] = od.direct_files()
    run()
    assert [urlsplit(path).path for path, _, _ in answers] == [od.CHILDREN, od.CONTENT, od.ITEM]
    responses[od.CHILDREN] = {"value": [od.FILE]}
    root = "/v1.0/drives/b!docs/root"
    responses[root] = {
        **od.DRIVE_ROOT,
        "parentReference": od.graph_object("itemReference", driveId="b!docs"),
        "folder": od.graph_object("folder", childCount=1),
    }
    # The root request selects these absent facets. Send one explicit null at a time.
    facets = ("file", "remoteItem", "deleted", "package")
    for keys, null, answer in variants(root, responses[root], facets):
        with subtests.test(root=keys, null=null):
            responses[root] = answer
            scope = {"drive_id": "b!docs", "include_subfolders": True}
            if keys in (("id",), ("root",), ("folder",), ("parentReference", "driveId")):
                # A root with an unverifiable parent or type could hide the whole tree.
                with pytest.raises(ValueError, match="onedrive_item_invalid"):
                    run(scope=scope)
            else:
                [row] = run(scope=scope).documents[0]["body"]["changes"]
                assert "東京" in row["sections"][0]["text"]

    good = dict(od.FILE, id="ok")
    responses.update({od.BASE + "/ok": good, od.BASE + "/ok/content": od.BODY})
    file = dict(
        od.FILE,
        file={**od.FILE["file"], "mimeType": "text/markdown"},
        package=None,
        remoteItem=None,
        deleted=None,
        malware=None,
        folder=None,
    )
    responses[od.CHILDREN] = {"value": [file, good]}
    responses[od.ITEM] = file
    for path in (od.CHILDREN, od.ITEM):
        original = responses[path]
        for keys, null, answer in variants(path, original):
            with subtests.test(path=path, field=keys, null=null):
                calls.clear()
                responses[path] = answer
                field = keys[2:] if keys[:2] == ("value", 0) else keys
                error = incomplete(keys, null)
                # Only a child in this drive and folder has a stable, in-scope ID.
                identity = field == ("id",) or field[0] == "parentReference"
                if path == od.CHILDREN and identity:
                    error = "onedrive_item_invalid"
                if error:
                    with pytest.raises(ValueError, match=error):
                        run()
                    continue
                row, sibling = run().documents[0]["body"]["changes"]
                assert "東京" in sibling["sections"][0]["text"]
                blocked = identity or field[-1] in {
                    "file",
                    "name",
                    "size",
                    "eTag",
                    "webUrl",
                    "lastModifiedDateTime",
                }
                assert row["sections"] == [
                    {"text": "\0" if blocked else "Příručka.MD\n\n# Úvod 東京"}
                ]
                assert (
                    calls.count(od.CONTENT)
                    == calls.count(od.ITEM)
                    == int(path == od.ITEM or not blocked)
                )
        responses[path] = original


def test_sharepoint_optional_fields(sharepoint_graph, subtests, answers):
    responses = sharepoint_graph.responses
    responses.update(sp.library_files())
    responses[sp.LIST]["value"] = sp.unpublished_pages()
    sharepoint_graph.run("content", sp.LIBRARY)
    assert any("$skiptoken" in path for path, _, _ in answers)
    responses[sp.DRIVES] = {"value": [sp.DRIVE]}
    state = dict(sp.PAGE["publishingState"], checkedOutBy=None)
    responses[sp.LIST] = {"value": [dict(sp.PAGE, publishingState=state)]}
    responses[sp.DETAIL]["publishingState"] = state
    for path in (sp.SITE_PATH, sp.LIST, sp.DETAIL, sp.DRIVES):
        original = responses[path]
        for keys, null, answer in variants(path, original):
            with subtests.test(path=path, field=keys, null=null):
                responses[path] = answer
                sharepoint_graph.calls.clear()
                error = incomplete(keys, null)
                # No site or library proof, no scan. Missing IDs cannot establish
                # absence, and a detail without the listed ID could be another page.
                if path == sp.SITE_PATH:
                    error = "sharepoint_site_invalid"
                elif path == sp.DRIVES and keys[:2] == ("value", 0):
                    error = "sharepoint_library_invalid"
                elif keys == ("value", 0, "id"):
                    error = "sharepoint_id_invalid"
                elif keys == ("id",):
                    error = "sharepoint_page_changed"
                if error:
                    with pytest.raises(ValueError, match=error):
                        sharepoint_graph.run("content", sp.LIBRARY)
                    continue
                result = sharepoint_graph.run("content", sp.LIBRARY)
                page, file = result.documents[0]["body"]["changes"]
                assert file["sections"] == [{"text": "Notes.md\n\nTým 🦊"}]
                blocked = keys[-1] in {
                    "level",
                    "versionId",
                    "publishingState",
                    "webUrl",
                    "parentReference",
                    "siteId",
                    "canvasLayout",
                    "horizontalSections",
                    "columns",
                    "webparts",
                    "innerHtml",
                }
                title = sp.ID if keys == ("title",) else "Příručka"
                text = title + "\n\nnastavení & 東京"
                if keys[-1] != "verticalSection":
                    text += "\n\nVíce"
                assert page["sections"] == [{"text": "\0" if blocked else text}]
                if keys == ("lastModifiedDateTime",):
                    assert "updated_at" not in page["metadata"]
                assert len(sharepoint_graph.calls) == 7 - (blocked and path == sp.LIST)
        responses[path] = original


def teams_page():
    graph = od.graph_object
    kind = "application/vnd.microsoft.card.hero"
    card = graph("chatMessageAttachment", contentType=kind, content='{"title": "Rozvrh"}')
    user = graph("teamworkUserIdentity", displayName="Jiří")
    bot = graph("identity", displayName="Liška")
    reply = {
        **chat.message("81", "7"),
        "lastModifiedDateTime": "2026-03-02T10:00:00Z",
        "body": graph("itemBody", contentType="text", content="<OK>"),
        "from": graph("chatMessageFromIdentitySet", application=bot, user=None),
    }
    post = {
        **chat.message("7"),
        "chatId": None,
        "lastModifiedDateTime": "2026-03-02T10:00:00Z",
        "from": graph("chatMessageFromIdentitySet", user=user),
        "attachments": [card],
        "replies": [reply],
    }
    other = {**chat.message("8"), "replies": [chat.message("82", "8")]}
    return {"value": [post, other], "@odata.count": 2}


def test_teams_optional_fields(teams_graph, subtests, answers):
    sync, prefix = teams_graph
    # The usual answers of the other tests match the description too.
    sync("content")
    sync("permissions", "sync")
    page = teams_page()
    member = od.graph_object(
        "aadUserConversationMember",
        roles=[],
        tenantId=chat.TENANT,
        userId=chat.ALICE,
        visibleHistoryStartDateTime="0001-01-01T00:00:00Z",
    )
    own = {
        "/v1.0/me": od.graph_object("user", id=chat.ALICE, accountEnabled=True, userType="Member"),
        chat.BASE: od.graph_object(
            "channel", id=chat.CHANNEL, tenantId=chat.TENANT, membershipType="standard"
        ),
        chat.BASE + "/allMembers": {
            "value": [member, {**member, "userId": chat.BOB}],
            "@odata.count": 2,
        },
    }
    replies = {
        f"{chat.PATH}/{post['id']}/replies": {"value": post["replies"], "@odata.count": 1}
        for post in page["value"]
    }
    full = {chat.PATH: page, **replies}
    bob = {**own, "/v1.0/me": {**own["/v1.0/me"], "id": chat.BOB}, **full}

    def content(answer):
        views = {"primary": {**full, chat.PATH: answer}}
        rows = sync("content", answers=views).documents[0]["body"]["changes"]
        return {row["root_id"].rpartition(":")[2]: row for row in rows}

    def readers(**view):
        views = {"primary": full, "alice": {**own, **full, **view}, "bob": bob}
        docs = sync("permissions", "sync", answers=views).documents[0]["body"]["documents"]
        alice, other = (f"usr:{prefix}{user}" for user in (chat.ALICE, chat.BOB))
        assert len(docs) == 2 and all(other in doc["readers"] for doc in docs)
        return {doc["root_id"].rpartition(":")[2] for doc in docs if alice in doc["readers"]}

    complete = content(page)
    post, reply = [section["text"] for section in complete["7"]["sections"]]
    assert post == f"Jiří · {chat.STAMP}\nPřehled\n\n修正 & 🦊\nRozvrh"
    assert reply == f"Liška · {chat.STAMP}\n<OK>"
    assert readers() == {"7", "8"}
    edits = {
        "subject": [("Přehled\n\n", "")],
        "createdDateTime": [(chat.STAMP, "2026-03-02T10:00:00Z")],
        "from": [("Jiří", "unknown"), ("Liška", "unknown")],
        "body": [("修正 & 🦊\n", ""), ("\n<OK>", "")],
        "attachments": [("\nRozvrh", "")],
    }
    edits["displayName"] = edits["from"]
    edits["user"], edits["application"] = edits["from"][:1], edits["from"][1:]
    for keys, null, answer in variants(chat.PATH, page):
        with subtests.test(field=keys, null=null):
            error = incomplete(keys, null)
            if keys[-1] == "id":
                # A message without an ID could be any of the indexed ones.
                error = "teams_message_invalid"
            if error:
                with pytest.raises(ValueError, match=error):
                    content(answer)
                assert not readers(**{chat.PATH: answer})
                continue
            rows = content(answer)
            assert rows["8"] == complete["8"]
            same = rows.get("7") == complete["7"]
            assert readers(**{chat.PATH: answer}) == ({"7", "8"} if same else {"8"})
            field, nested = keys[-1], "replies" in keys[:-1]
            unknown = {"deletedDateTime", "messageType", "policyViolation"}
            if (
                field in {"channelIdentity", "channelId", "teamId", "webUrl"}
                or (field in unknown and not null)
                or (field == "replyToId" and nested)
            ):
                texts = ["\0"]
            else:
                if field in {"content", "contentType"}:
                    field = "attachments" if "attachments" in keys else "body"
                changes = edits.get(field, [])
                if keys[-1] == "contentType" and field == "body":
                    changes = [("\n<OK>", "")]
                texts = [post, reply]
                for old, new in changes:
                    texts[nested] = texts[nested].replace(old, new)
            assert [s["text"] for s in rows["7"]["sections"]] == texts
    undated = {"createdDateTime": None, "lastModifiedDateTime": None}
    for old in ((0,), (1,), (0, 1)):
        answer = deepcopy(page)
        thread = [answer["value"][0], *answer["value"][0]["replies"]]
        for index in old:
            thread[index].update(undated)
        row = content(answer)["7"]
        assert row["sections"][0]["text"] == "\0"
        assert bool(row["metadata"].get("updated_at")) == (len(old) == 1)
    settings = {
        "api_endpoint": "http://" + prefix.removeprefix("graph:").rstrip(":"),
        "access_token": {"env": "FYRR_TEAMS_PRIMARY"},
    }
    scope = {"team_id": chat.TEAM, "channel_id": chat.CHANNEL}
    known = {row["root_id"]: "old" for row in complete.values()}

    def grants(answer):
        views = {"primary": {**full, chat.PATH: answer}, "bob": bob}
        sync("permissions", "sync", answers=views)
        profiles = [{"user_id": chat.BOB, "access_token": {"env": "FYRR_TEAMS_BOB"}}]
        source = scan("teams", {**settings, "profiles": profiles}, scope, proven, readers=())
        return next(source.permissions(None)).documents

    proven = {}
    sync("permissions", "sync", answers={"primary": full, "bob": bob})
    rows = next(scan("teams", settings, scope, {}, readers=()).content(None)).changes.to_pylist()
    proven.update({row["root_id"]: row["source_revision"] for row in rows})
    assert all(doc.readers for doc in grants(page))
    keys = (
        "body",
        "channelIdentity",
        "deletedDateTime",
        "messageType",
        "policyViolation",
        "replyToId",
        "webUrl",
    )
    for key, where in product(keys, ("posts", "replies", "both")):
        # Only a reply needs replyToId.
        if (key, where) == ("replyToId", "posts"):
            continue
        with subtests.test(missing_everywhere=key, where=where):
            answer = deepcopy(page)
            answer["value"].append({**chat.message("9"), "replies": []})
            answer["@odata.count"] = 3
            for item in answer["value"]:
                if where != "replies":
                    del item[key]
                if where != "posts":
                    for reply in item["replies"]:
                        del reply[key]
            revoked = grants(answer)
            assert len(revoked) == 2 and not any(doc.readers for doc in revoked)
            source = scan("teams", settings, scope, known)
            changes = []
            # A quarantined thread leaves search, so none may be handed over.
            with pytest.raises(ValueError, match="teams_message_invalid"):
                for batch in source.content(None):
                    changes += batch.changes.to_pylist()
            assert where == "replies" or key == "replyToId" or not changes
            assert all(not row["root_id"].endswith((":7", ":8")) for row in changes)
    # One bad reply among good messages of the same thread takes only this thread along.
    first, second = deepcopy(page["value"])
    second["replies"] = []
    bad = {**chat.message("84", "7"), "policyViolation": None}
    for key in ("body", "policyViolation", "replyToId", "webUrl"):
        with subtests.test(bad_reply=key):
            first["replies"] = [reply for reply in first["replies"] if reply["id"] != "84"]
            first["replies"].append({name: value for name, value in bad.items() if name != key})
            answer = {"value": [first, second]}
            rows = content(answer)
            assert (rows["7"]["sections"][0]["text"] == "\0") == (key != "body")
            assert rows["8"]["sections"][0]["text"] != "\0"
            view = {chat.PATH: {"value": [page["value"][0], second]}}
            views = {"primary": view, "alice": {**own, chat.PATH: answer}, "bob": {**bob, **view}}
            docs = sync("permissions", "sync", answers=views).documents[0]["body"]["documents"]
            assert {doc["root_id"][-1]: len(doc["readers"]) for doc in docs} == {"7": 1, "8": 2}
    # The bad thread is handed over although a later page fails.
    link = f"{settings['api_endpoint']}{chat.PATH}?$skiptoken=next%2B"
    answer = {"value": [first, second], "@odata.nextLink": link}
    with pytest.raises(ValueError, match="_invalid"):
        content(answer)
    handed = []
    with pytest.raises(ValueError, match="_invalid"):
        for batch in scan("teams", settings, scope, known).content(None):
            handed += batch.changes.to_pylist()
    assert {row["root_id"][-1]: row["sections"][0]["text"] == "\0" for row in handed} == {
        "7": True,
        "8": False,
    }
    # A reader whose only reply is bad loses this thread, but the source needs proof.
    first["replies"] = [{key: value for key, value in bad.items() if key != "replyToId"}]
    answer = {"value": [first, second]}
    with pytest.raises(ValueError, match="teams_message_invalid"):
        content(answer)
    views["alice"] = {**own, chat.PATH: answer}
    docs = sync("permissions", "sync", answers=views).documents[0]["body"]["documents"]
    assert {doc["root_id"][-1]: len(doc["readers"]) for doc in docs} == {"7": 1, "8": 2}
    for path, body in own.items():
        for keys, null, answer in variants(path, body):
            with subtests.test(path=path, field=keys, null=null):
                # A channel has no history start, and Microsoft's example omits it.
                same = keys[-1] in {"visibleHistoryStartDateTime", "@odata.count"} or (
                    keys == ("@odata.nextLink",) and not null
                )
                assert readers(**{path: answer}) == ({"7", "8"} if same else set())


@pytest.mark.usefixtures("answers")
def test_teams_optional_channels(teams_graph, subtests):
    sync, _ = teams_graph
    other = "19:xyz@thread.tacv2"
    listing = chat.BASE.rpartition("/")[0]
    page = {
        "value": [
            od.graph_object("channel", id=channel, membershipType="standard")
            for channel in (chat.CHANNEL, other)
        ]
    }
    posts = {
        f"{listing}/{channel}/messages": {
            "value": [{**chat.message("7", channel=channel), "replies": []}]
        }
        for channel in (chat.CHANNEL, other)
    }
    for keys, null, answer in variants(listing, page):
        with subtests.test(field=keys, null=null):
            views = {"primary": {**posts, listing: answer}}
            error = "teams_channel_invalid" if keys[-1] == "id" else incomplete(keys, null)
            if error:
                with pytest.raises(ValueError, match=error):
                    sync("content", channel=None, answers=views)
                continue
            rows = sync("content", channel=None, answers=views).documents[0]["body"]["changes"]
            # A channel of an unknown type could be private.
            hidden = keys[-1] == "membershipType"
            assert [row["metadata"]["project"] for row in rows] == [chat.CHANNEL, other][hidden:]


def mail_answers():
    graph = od.graph_object

    def person(name, address):
        return graph("recipient", emailAddress=graph("emailAddress", name=name, address=address))

    normal = graph("singleValueLegacyExtendedProperty", id="Integer 0x0036", value="0")
    message = {
        **ol.MESSAGE,
        "id": "AAkx",
        "from": person("Jiří", "jiri@example.org"),
        "toRecipients": [person("Tým", "team@example.org")],
        "ccRecipients": [person("Eva", "eva@example.org")],
        "sentDateTime": "2024-01-01T00:00:00Z",
        "hasAttachments": True,
        "singleValueExtendedProperties": [normal, ol.CLASS],
    }
    file = {**ol._file("A", b"first"), "lastModifiedDateTime": "2024-01-01T00:00:00Z"}
    listed = {key: value for key, value in file.items() if key != "contentBytes"}
    folder = f"/v1.0/users/{ol.MAILBOX}/mailFolders/AAMk%2B%2FA%3D"
    item = folder + "/messages/AAkx"
    keys = ("@odata.type", "id", "parentFolderId", "changeKey")
    return {
        folder: graph("mailFolder", id=ol.FOLDER, isHidden=False),
        folder + "/messages": {
            "value": [message, deepcopy({**ol.MESSAGE, "hasAttachments": False})]
        },
        item: {key: message[key] for key in keys},
        item + "/attachments": {"value": [listed]},
        item + "/attachments/A": file,
    }


def test_outlook_optional_fields(outlook_graph, mail, subtests, answers):
    # The usual answers of the other tests match the description too.
    outlook_graph("content")
    outlook_graph("permissions", toRecipients=[])
    full = mail_answers()
    folder, listing, item, files, file = full
    alice, bob = (f"{n * 8}-{n * 4}-4444-8444-{n * 12}" for n in "45")
    own = od.graph_object("user", id=alice, accountEnabled=True)

    def run(kind, token="test-token", **changes):
        views = {(user, path): full[path] for user in ("test-token", alice, bob) for path in full}
        views.update({(token, path): body for path, body in changes.items()})
        mail["answers"] = views
        return outlook_graph(kind, enabled=True).documents[0]["body"]

    def content(**changes):
        rows = run("content", **changes)["changes"]
        return {row["root_id"].rpartition(":")[2]: row for row in rows}

    def readers(**changes):
        docs = run("permissions", alice, **changes)["documents"]
        assert len(docs) == 2
        assert all(any(r.endswith(bob) for r in doc["readers"]) for doc in docs)
        return {
            doc["root_id"].rpartition(":")[2]
            for doc in docs
            if any(r.endswith(alice) for r in doc["readers"])
        }

    complete = content()
    header = {
        "from": "From: Jiří <jiri@example.org>\n",
        "toRecipients": "To: Tým <team@example.org>\n",
        "ccRecipients": "Cc: Eva <eva@example.org>\n",
        "sentDateTime": "Date: 2024-01-01T00:00:00Z\n",
    }
    body = "\na < b & 東京"
    text = "Přehled\n\n" + "".join(header.values()) + body
    attached = "Attachment A · Přehled 1.txt\nfirst"
    assert [s["text"] for s in complete["AAkx"]["sections"]] == [text, attached]
    assert readers() == {"AAkx", "AAkX"}
    for path in (listing, item, files, file):
        for keys, null, answer in variants(path, full[path]):
            with subtests.test(path=path, field=keys, null=null):
                field = keys[2:] if keys[:2] == ("value", 0) else keys
                error = incomplete(keys, null) if path == listing else None
                if path == listing and field == ("id",):
                    # A message without an ID could be any of the indexed ones.
                    error = "outlook_message_invalid"
                if error:
                    with pytest.raises(ValueError, match=error):
                        content(**{path: answer})
                    assert not readers(**{path: answer})
                    continue
                rows = content(**{path: answer})
                assert rows["AAkX"] == complete["AAkX"]
                same = rows.get("AAkx") == complete["AAkx"]
                assert readers(**{path: answer}) == ({"AAkx", "AAkX"} if same else {"AAkX"})
                texts = [text, attached]
                if path == listing:
                    line = header.get(field[0], "")
                    if field[0] in {"isDraft", "parentFolderId", "singleValueExtendedProperties"}:
                        assert "AAkx" not in rows
                        continue
                    if field[-1] in {"changeKey", "webLink", "receivedDateTime", "contentType"}:
                        texts = ["\0"]
                    elif field in {("body",), ("body", "content")}:
                        texts[0] = text.removesuffix("\n" + body)
                    elif field[-1] == "name":
                        name, address = line.split(": ")[1].split(" <")
                        texts[0] = text.replace(f"{name} <{address}", address.replace(">", ""))
                    elif line:
                        texts[0] = text.replace(line, "")
                    elif field[0] == "subject":
                        texts[0] = text.replace("Přehled", "(No subject)")
                elif path == item or incomplete(keys, null):
                    texts = ["\0"]
                elif keys != ("@odata.nextLink",):
                    texts = [text]
                assert [s["text"] for s in rows["AAkx"]["sections"]] == texts
    message, sibling = full[listing]["value"]
    normal, note = message["singleValueExtendedProperties"]
    private = {**normal, "value": "2"}
    hidden = {**message, "id": "hidden", "singleValueExtendedProperties": [private, note]}
    for changes, error in (
        ({"isDraft": "omit"}, "visibility"),
        ({"parentFolderId": "omit"}, "visibility"),
        ({"singleValueExtendedProperties": "omit"}, "visibility"),
        ({"singleValueExtendedProperties": None}, "visibility"),
        ({"body": "omit"}, "message"),
        ({"body": "omit", "singleValueExtendedProperties": "omit"}, "visibility"),
    ):
        # A private message that lacks the same field proves nothing.
        for items in ([message, sibling], [message, sibling, hidden]):
            page = {"value": deepcopy(items)}
            for item in page["value"]:
                for key, value in changes.items():
                    if value == "omit":
                        del item[key]
                    else:
                        item[key][-1]["value"] = None
            with subtests.test(missing_everywhere=changes, messages=len(items)):
                assert not readers(**{listing: page})
                # A token for Mail.ReadBasic must not empty the index.
                with pytest.raises(ValueError, match=f"outlook_{error}_invalid"):
                    content(**{listing: page})
    # The private message still shows that the token can read texts.
    rows = content(**{listing: {"value": [hidden, {**sibling, "body": None}]}})
    assert list(rows) == ["AAkX"] and rows["AAkX"]["sections"] == [{"text": "Přehled"}]
    unknown = {**private, "value": None}
    hidden["singleValueExtendedProperties"] = [unknown, private, ol.CLASS]
    assert list(content(**{listing: {"value": [hidden, sibling]}})) == ["AAkX"]
    for key in ("isDraft", "parentFolderId"):
        page = {"value": [{**hidden, key: None}]}
        assert run("reconcile", **{listing: page})["root_ids"] == []
    # A draft shows nothing about the properties of other messages.
    bare = {k: v for k, v in message.items() if k != "singleValueExtendedProperties"}
    with pytest.raises(ValueError, match="outlook_visibility_invalid"):
        content(**{listing: {"value": [{**sibling, "isDraft": True}, bare]}})
    for path, answer in ((folder, full[folder]), ("/v1.0/me", own)):
        for keys, null, changed in variants(path, answer):
            with subtests.test(path=path, field=keys, null=null):
                assert not readers(**{path: changed})
                if path == folder:
                    # The whole folder could be another one or hidden.
                    with pytest.raises(ValueError, match="outlook_folder_invalid"):
                        content(**{path: changed})


def test_onenote_optional_fields(onenote_graph, subtests, answers, monkeypatch):
    _, replies, calls, origin = onenote_graph
    monkeypatch.setenv("FYRR_TEST_READER", "reader")
    settings = {
        "api_endpoint": origin,
        "access_token": {"env": "FYRR_TEST_ONENOTE"},
        "profiles": [{"user_id": note.OTHER, "access_token": {"env": "FYRR_TEST_READER"}}],
    }
    scope = {"owner_id": note.OWNER, "section_id": "1-abc!2"}
    listing, detail = note.LIST + note.EXPAND, note.PAGE + note.EXPAND
    content = note.PAGE + "/content"
    other = deepcopy({**note.ROW, "id": "other"})
    base = note.PAGE.rsplit("/", 1)[0] + "/other"
    replies[base + note.EXPAND] = other, {}
    replies[base + "/content"] = replies[content]
    continuation = note.LIST + "?$skiptoken=a%2Bb"
    replies[continuation] = {"value": []}, {}
    page = {"value": [note.ROW, other], "@odata.nextLink": origin + continuation}
    replies[listing] = page, {}

    def read():
        [batch] = scan("onenote", settings, scope, {}, readers=()).content(None)
        return batch.changes.to_pylist()

    known = {row["root_id"]: row["source_revision"] for row in read()}

    def check(blocked, title="Čtení"):
        row, sibling = read()
        text = "\n\nSešit & 東京 🦊\nDalší"
        assert sibling["sections"][0]["text"] == "Čtení" + text
        assert row["sections"][0]["text"] == ("\0" if blocked else title + text)
        grants = next(scan("onenote", settings, scope, known, readers=()).permissions(None))
        same = known[row["root_id"]] == row["source_revision"]
        assert [bool(doc.readers) for doc in grants.documents] == [same, True]
        assert not (blocked and same)
        return row

    for keys, null, answer in variants(note.LIST, page):
        with subtests.test(listed=keys, null=null):
            replies[listing] = answer, {}
            # A page without an ID could be any of the indexed ones.
            error = "onenote_page_invalid" if keys[2:] == ("id",) else incomplete(keys, null)
            if error:
                with pytest.raises(ValueError, match=error):
                    read()
                continue
            calls.clear()
            check(blocked=keys[0] == "value")
            assert (content in calls) == ("parentSection" not in keys)
    replies[listing] = page, {}
    for keys, null, answer in variants(note.PAGE, note.ROW):
        with subtests.test(page=keys, null=null):
            replies[detail] = answer, {}
            check(blocked=True)
            if keys[0] in {"title", "lastModifiedDateTime"}:
                replies[listing] = {"value": [answer, other]}, {}
                row = check(False, "(Untitled)" if keys[0] == "title" else "Čtení")
                assert bool(row["updated_at"]) == (keys[0] == "title")
        replies.update({listing: (page, {}), detail: (note.ROW, {})})


@pytest.mark.usefixtures("answers")
def test_delegated_evidence(sharepoint_graph, subtests):
    responses = sharepoint_graph.responses
    responses.update(sp.library_files())
    responses[sp.LIST] = {"value": [sp.PAGE]}
    settings = sharepoint_graph.source["settings"]
    settings["profiles"] = settings["profiles"][:1]
    scope = sharepoint_graph.source["scope"]
    known = {}

    def source():
        return scan("sharepoint", settings, scope, known, readers=())

    for row in next(source().content(None)).changes.to_pylist():
        known[row["root_id"]] = row["source_revision"]
    me = "/v1.0/me"
    profile = od.graph_object("user", id=sp.USERS["alice"], accountEnabled=True)
    view = sharepoint_graph.views["alice"]
    view[me] = profile
    assert all(doc.readers for doc in next(source().permissions(None)).documents)
    responses[sp.DRIVES] = {"value": [sp.DRIVE]}
    for path in (me, sp.SITE_PATH, sp.LIST, sp.DETAIL, sp.DRIVES, sp.CHILDREN):
        for keys, null, answer in variants(path, profile if path == me else responses[path]):
            if path != me and keys[-1] not in {
                "publishingState",
                "versionId",
                "level",
                "webUrl",
                "parentReference",
                "driveId",
                "driveType",
                "siteId",
                "id",
                "eTag",
            }:
                continue
            with subtests.test(path=path, field=keys, null=null):
                view.clear()
                view[me] = profile
                view[path] = answer
                [batch] = source().permissions(None)
                assert len(batch.documents) == 2
                for doc in batch.documents:
                    if path in (me, sp.SITE_PATH, sp.DRIVES) or (":file:" in doc.root_id) == (
                        path == sp.CHILDREN
                    ):
                        assert not doc.readers
                    elif path in (sp.LIST, sp.DETAIL) and keys[-1] != "id":
                        assert doc.readers  # Quarantining a page leaves the library readable.


def calendar_page(settings):
    event = {
        **oc.EVENT,
        "isAllDay": True,
        "start": oc.midnight("2026-03-02"),
        "end": oc.midnight("2026-03-03"),
        "location": od.graph_object("location", displayName="Zlín 東京"),
    }
    link = settings["api_endpoint"] + oc.PATH + "?$skiptoken=x%2By"
    return {"value": [event, deepcopy({**oc.EVENT, "id": "E2"})], "@odata.nextLink": link}


def test_outlook_calendar_optional_fields(calendar_graph, subtests, answers):
    run, _, _, settings, views = calendar_graph
    page = calendar_page(settings)
    body = "\n\na < b & 東京"
    full = "Přehled\n\n2026-03-02T00:00:00Z to 2026-03-03T00:00:00Z\nAll day\nZlín 東京" + body
    texts = {
        "@odata.nextLink": full,
        "type": full,
        "contentType": full,
        "subject": full.replace("Přehled", "(No subject)"),
        "isAllDay": full.replace("\nAll day", ""),
        "location": full.replace("\nZlín 東京", ""),
        "displayName": full.replace("\nZlín 東京", ""),
        "body": full.removesuffix(body),
        "content": full.removesuffix(body),
    }
    for keys, null, answer in variants(oc.PATH, page):
        with subtests.test(field=keys, null=null):
            views["primary"] = answer
            error = incomplete(keys, null)
            if keys[-1] == "id":
                # An event without an ID could be any of the indexed ones.
                error = "outlook_calendar_visibility_invalid"
            if error:
                with pytest.raises(ValueError, match=error):
                    run("content")
                continue
            *event, sibling = run("content")["changes"]
            assert sibling["root_id"].endswith(":E2") and sibling["sections"][0]["text"] != "\0"
            if keys[-1] in {"isCancelled", "isDraft", "sensitivity"}:
                assert not event
            else:
                assert event[0]["sections"] == [{"text": texts.get(keys[-1], "\0")}]
    for key, error in (
        ("isCancelled", "visibility"),
        ("isDraft", "visibility"),
        ("sensitivity", "visibility"),
        ("body", "event"),
    ):
        with subtests.test(missing_everywhere=key):
            views["primary"] = {
                "value": [{k: v for k, v in event.items() if k != key} for event in page["value"]]
            }
            # A token for Calendars.ReadBasic must not empty the index.
            with pytest.raises(ValueError, match=f"outlook_calendar_{error}_invalid"):
                run("content")
    # A private event must go even if no other event can be read.
    event, sibling = page["value"]
    outside = {"id": "E3", "start": oc.midnight("2026-04-01"), "end": oc.midnight("2026-04-02")}
    views["primary"] = {
        "value": [
            {**event, "sensitivity": "private"},
            {**sibling, "webLink": None, "body": None},
            {**event, **outside, "webLink": None},
        ]
    }
    plain = {**oc.EVENT["body"], "content": "Ask <eva@example.org> if a<b", "contentType": None}
    known = {f"outlook-calendar:{oc.OWNER}:AAMk+/A=:{key}": "old" for key in ("E1", "E2", "E3")}
    batches = scan("outlook-calendar", settings, oc.SCOPE, known).content(None)
    changes = [row for batch in batches for row in batch.changes.to_pylist()]
    assert {row["root_id"][-2:]: row["op"] for row in changes} == {
        "E1": "delete",
        "E2": "upsert",
        "E3": "delete",
    }
    views["primary"] = {"value": [{**oc.EVENT, "body": plain}]}
    [row] = run("content")["changes"]
    assert row["sections"][0]["text"].endswith("\n\nAsk <eva@example.org> if a<b")


@pytest.mark.usefixtures("answers")
def test_outlook_calendar_evidence(calendar_graph, subtests):
    _, _, _, settings, views = calendar_graph
    settings["profiles"] = [
        {"user_id": oc.USERS["alice"], "access_token": {"env": "FYRR_TEST_ALICE"}}
    ]
    page = calendar_page(settings)
    known = {}

    def source():
        return scan("outlook-calendar", settings, oc.SCOPE, known, readers=())

    views.update(primary=page, alice=page)
    for row in next(source().content(None)).changes.to_pylist():
        known[row["root_id"]] = row["source_revision"]
    assert all(doc.readers for doc in next(source().permissions(None)).documents)
    me = od.graph_object("user", id=oc.USERS["alice"], accountEnabled=True)
    for path, body in (("/v1.0/me", me), (oc.PATH, page)):
        for keys, null, answer in variants(path, body):
            with subtests.test(path=path, field=keys, null=null):
                views["me" if path == "/v1.0/me" else "alice"] = answer
                event, sibling = next(source().permissions(None)).documents
                failed = path == "/v1.0/me" or keys[-1] == "id" or incomplete(keys, null)
                assert bool(sibling.readers) != bool(failed)
                same = keys[-1] in {"@odata.nextLink", "type", "contentType"}
                assert bool(event.readers) == (same and not failed)
        views.update(me=me, alice=page)


@pytest.mark.parametrize(
    "provider",
    ["onedrive", "onenote", "outlook", "outlook-calendar", "sharepoint", "teams"],
)
def test_simulated_answers(provider, monkeypatch, tmp_path, answers):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[2] / "scripts"))
    module = import_module("live_simulated." + provider.replace("-", "_"))
    with module.fixture(tmp_path, "東京") as (settings, scope, env, reader, revoke, restore):
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        assert requests.get(settings["api_endpoint"] + "/v1.0/me", timeout=5).status_code == 401
        for action in (None, revoke, restore):
            if action:
                action()
            result = testkit.run_sync(
                provider,
                "permissions",
                settings=settings,
                scope=scope,
                permissions="sync",
                readers=(),
            )
            if action == revoke:
                assert not result.documents[0]["body"]["documents"]
            else:
                assert result.documents[0]["body"]["documents"][0]["readers"] == [reader]
    assert any(path.startswith("/v1.0/me?") and status == 200 for path, _, status in answers)
    if provider == "onedrive":
        sizes = {
            body["size"]
            for _, body, status in answers
            if status == 200 and isinstance(body, dict) and "size" in body
        }
        assert sizes == {len("東京".encode())}
