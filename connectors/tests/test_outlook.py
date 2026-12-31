"""Outlook folder scans through the installed provider and a loopback Graph API."""

import base64
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from io import BytesIO
from urllib.parse import parse_qs, quote, urlsplit

import pytest
from documents import pdf, word
from fake_http import JsonHandler, Serving
from file_scans import scan
from mail_parts import headers
from test_onedrive import graph_object

from fyrr_connectors import testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.outlook.config import Scope

MAILBOX = "12345678-1234-1234-1234-123456789abc"
FOLDER = "AAMk+/A="
PERSONAL = "0123456789abcdef"
PRIVATE = "Boolean {00062008-0000-0000-C000-000000000046} Id 0x8506"
CLASS = graph_object("singleValueLegacyExtendedProperty", id="String 0x001A", value="IPM.Note")
MESSAGE = {
    "@odata.type": "#microsoft.graph.message",
    "id": "AAkX",
    "changeKey": "v1",
    "parentFolderId": FOLDER,
    "isDraft": False,
    "singleValueExtendedProperties": [CLASS],
    "subject": "Přehled",
    "body": graph_object("itemBody", contentType="text", content="a < b & 東京"),
    "webLink": "https://outlook.office.com/owa/?ItemID=AAkX",
    "receivedDateTime": "2024-01-01T00:00:00Z",
    "lastModifiedDateTime": "2026-03-01T10:00:00Z",
}


def _file(identity, data, name="Přehled 1.txt"):
    return {
        "@odata.type": "#microsoft.graph.fileAttachment",
        "id": identity,
        "name": name,
        "isInline": False,
        "size": len(data),
        "contentType": "application/octet-stream",
        "contentBytes": base64.b64encode(data).decode(),
    }


@pytest.fixture
def mail():
    return {"files": [], "requests": []}


@pytest.fixture
def outlook(monkeypatch, mail):
    monkeypatch.setenv("FYRR_OUTLOOK_TOKEN", "test-token")
    profiles = []
    for n in ("4", "5"):
        user = f"{n * 8}-{n * 4}-4444-8444-{n * 12}"
        env = f"FYRR_GRAPH_{n}"
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "access_token": {"env": env}})
    folder: dict = {}
    last: dict = {}
    path = ""

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            token = self.headers["Authorization"].removeprefix("Bearer ")
            mail["requests"].append(url.path)
            if url.path == "/v1.0/me":
                user = graph_object("user", id=token, accountEnabled=True)
                return self.send_json(200, mail.get("answers", {}).get((token, url.path), user))
            if (
                token not in {"test-token", *(p["user_id"] for p in profiles)}
                or self.headers.get("Prefer")
                != 'IdType="ImmutableId", outlook.body-content-type="text"'
            ):
                return self.send_json(400, {})
            if (token, url.path) in mail.get("answers", {}):
                return self.send_json(200, mail["answers"][token, url.path])
            if url.path == path and parse_qs(url.query) == {"$select": ["id,isHidden"]}:
                if token == "test-token" and "passes" in mail:
                    mail.update(next(mail["passes"]))
                if mail.get("denied") and token == profiles[0]["user_id"]:
                    return self.send_json(403, {})
                return self.send_json(200, folder)
            parent = path + "/messages/AAkx"
            if url.path == parent and parse_qs(url.query) == {
                "$select": ["id,parentFolderId,changeKey"]
            }:
                return self.send_json(200, last | mail.get("current", {}))
            files = mail["files"]
            if token == profiles[1]["user_id"]:
                files = mail.get("other", files)
            if url.path == parent + "/attachments":
                query = parse_qs(url.query)
                if "$skip" not in query and query != {
                    "$select": ["id,name,size,isInline,contentType,lastModifiedDateTime"],
                    "$top": ["8"],
                }:
                    return self.send_json(400, {})
                start = int(query.get("$skip", ["0"])[0])
                page = [] if mail.get("empty_pages") else files[start : start + 1]
                result = {
                    "value": [{k: v for k, v in f.items() if k != "contentBytes"} for f in page]
                }
                if start + 1 < len(files) or "next" in mail:
                    result["@odata.nextLink"] = mail.get(
                        "next", server.endpoint + url.path + f"?$skip={start + 1}"
                    )
                return self.send_json(200, result)
            for file in files:
                if url.path == parent + "/attachments/" + quote(file["id"], safe=""):
                    if mail.get("personal_denial") and token == profiles[0]["user_id"]:
                        return self.send_json(403, {})
                    if mail.get("file_status"):
                        return self.send_json(mail["file_status"], {})
                    return self.send_json(200, file)
            if url.path != path + "/messages" or folder.get("isHidden"):
                return self.send_json(400, {})
            if "listing_status" in mail:
                return self.send_json(mail["listing_status"], {})
            if url.query == "$skip=25":
                row = last
                if token == profiles[0]["user_id"]:
                    row = {**last, "toRecipients": last["toRecipients"][::-1]}
                return self.send_json(200, {"value": [row]})
            suffix = ",hasAttachments" if mail.get("enabled") else ""
            if parse_qs(url.query) != {
                "$select": [
                    "id,parentFolderId,isDraft,changeKey,subject,body,webLink,"
                    "from,toRecipients,ccRecipients,sentDateTime,receivedDateTime" + suffix
                ],
                "$expand": [
                    "singleValueExtendedProperties($filter=id eq 'Integer 0x0036' or "
                    f"id eq 'Boolean 0x10F4' or id eq 'String 0x001A' or id eq '{PRIVATE}')"
                ],
                "$top": ["25"],
            }:
                return self.send_json(400, {})
            limited = "limited" in mail and token == profiles[mail["limited"]]["user_id"]
            self.send_json(
                200,
                {
                    "value": [
                        {**MESSAGE, "hasAttachments": False, "isDraft": limited},
                        {**MESSAGE, "id": "draft", "isDraft": True, "hasAttachments": True},
                    ],
                    "@odata.nextLink": server.endpoint + url.path + "?$skip=25",
                },
            )

    with Serving(Handler) as server:

        def sync(
            kind,
            *,
            account=MAILBOX,
            metadata=None,
            enabled=None,
            limit=8 << 20,
            known=None,
            **changes,
        ):
            nonlocal last, path, folder
            path = f"/v1.0/users/{account}/mailFolders/AAMk%2B%2FA%3D"
            folder = graph_object("mailFolder", id=FOLDER, isHidden=False) | (metadata or {})
            mail["enabled"] = enabled
            mail["requests"].clear()
            last = {**MESSAGE, "id": "AAkx", "hasAttachments": bool(mail["files"]), **changes}
            scope = {"mailbox_id": account.upper(), "folder_id": FOLDER}
            if enabled is not None:
                scope["include_attachments"] = enabled
            settings = {
                "access_token": {"env": "FYRR_OUTLOOK_TOKEN"},
                "api_endpoint": server.endpoint,
                "profiles": profiles if kind in ("permissions", "sync") else [],
            }
            if kind == "sync":
                return scan("outlook", settings, scope, known, readers=())
            return testkit.run_sync(
                "outlook",
                kind,
                settings=settings,
                permissions="sync" if kind == "permissions" else "fixed",
                scope=scope,
                limits=replace(
                    testkit.DEFAULT_LIMITS, document_max_bytes=limit, **mail.get("limits", {})
                ),
                readers=[] if kind == "permissions" else ["grp:ops"],
            )

        yield sync


def test_folder_messages(outlook):
    scan = outlook(
        "content",
        subject=None,
        singleValueExtendedProperties=[
            {**CLASS, "id": "Integer 0x0036", "value": "0"},
            {**CLASS, "id": "Boolean 0x10F4", "value": "False"},
            CLASS,
            {**CLASS, "id": PRIVATE, "value": "false"},
        ],
        body=graph_object(
            "itemBody", contentType="html", content="<p>Ré<b>sumé</b> 🦊</p><p>&amp; 東京</p>"
        ),
    )
    first, second = scan.documents[0]["body"]["changes"]
    roots = [f"outlook:{MAILBOX}:AAkX", f"outlook:{MAILBOX}:AAkx"]
    assert [first["root_id"], second["root_id"]] == roots
    assert first["readers"] == second["readers"] == ["grp:ops"]
    assert first["metadata"] == {
        "source_type": "outlook-message",
        "source_uri": MESSAGE["webLink"],
        "title": "Přehled",
        "updated_at": MESSAGE["receivedDateTime"],
        "labels": [],
    }
    assert first["sections"][0]["text"] == "Přehled\n\na < b & 東京"
    assert second["sections"][0]["text"] == "(No subject)\n\nRésumé 🦊\n& 東京"
    for _, fields, body, expected in headers():
        body = graph_object("itemBody", contentType="text", content=body)
        result = outlook("content", body=body, **fields)
        _, row = result.documents[0]["body"]["changes"]
        assert row["sections"] == [{"text": "Přehled" + ("\n\n" + expected if expected else "")}]
        assert row["metadata"]["updated_at"] == MESSAGE["receivedDateTime"]
    _, fields, _, _ = next(headers())
    grants = outlook("permissions", **fields).documents[0]["body"]["documents"]
    assert grants[1]["root_id"] == roots[1] and len(grants[1]["readers"]) == 2
    for account in (MAILBOX, PERSONAL):
        listing = outlook("reconcile", account=account).documents[-1]["body"]
        assert listing["complete"]
        assert listing["root_ids"] == [root.replace(MAILBOX, account) for root in roots]
    prior, changed = [
        outlook("content", changeKey=key).documents[0]["body"]["changes"][1] for key in ("v1", "v2")
    ]
    assert prior["source_revision"] != changed["source_revision"]


def test_attachments(outlook, mail):
    from pypdf import PdfWriter

    def read(**kwargs):
        return outlook("content", **kwargs).documents[0]["body"]["changes"][1]

    first = _file("A+/=", b"first")
    text = "東京 " * 3000 + "second"
    second = _file("B", text.encode())
    mail["files"] = [first, second]
    plain = read()
    assert len(mail["requests"]) == 3
    assert read(enabled=False) == plain and len(mail["requests"]) == 3
    row = read(enabled=True)
    assert row["readers"] == ["grp:ops"] and row["metadata"] == plain["metadata"]
    assert row["source_revision"] != plain["source_revision"]
    body, one, *two = row["sections"]
    assert [body] == plain["sections"]
    assert one["text"] == "Attachment A+/= · Přehled 1.txt\nfirst"
    assert len(two) == 2
    for i, section in enumerate(two):
        assert section["location"] == {"kind": "attachment", "label": "B", "index": i}
        assert section["text"].startswith("Attachment B · Přehled 1.txt\n")
        assert len(section["text"].encode()) <= 16384
    assert "".join(section["text"].split("\n", 1)[1] for section in two) == text
    assert len(mail["requests"]) == 8
    for limits in ({"max_bytes": 2048}, {"change_max_bytes": 4096, "record_bytes": 256}):
        mail["limits"] = limits
        assert read(enabled=True) == plain
    del mail["limits"]
    for change in (
        {"id": "C"},
        {"name": "other.md"},
        {"contentType": "text/plain"},
        # A BOM changes only the bytes, with the same reported size and rendered text.
        {"contentBytes": base64.b64encode(b"\xef\xbb\xbf" + text.encode()).decode()},
    ):
        mail["files"] = [first, second | change]
        assert read(enabled=True)["source_revision"] != row["source_revision"]
    mail["files"] = []
    assert read(enabled=True) == plain and len(mail["requests"]) == 3

    writer = PdfWriter(clone_from=BytesIO(pdf()))
    writer.encrypt("test")
    encrypted = BytesIO()
    writer.write(encrypted)
    mail["files"] = [
        first | {"@odata.type": "#microsoft.graph.itemAttachment"},
        first
        | {
            "id": "ref",
            "@odata.type": "#microsoft.graph.referenceAttachment",
            "sourceUrl": "https://example.org",
        },
        first | {"id": "inline", "isInline": True},
        _file("zip", b"bad", "file.zip"),
        _file("bad", b"bad", "broken.docx"),
        _file("locked", encrypted.getvalue(), "locked.pdf"),
        first | {"id": "invalid", "contentBytes": "!!!!"},
        _file("ok", word("clause"), "file.DOCX"),
        second,
    ]
    assert [s["text"] for s in read(enabled=True)["sections"]] == [
        body["text"],
        "Attachment ok · file.DOCX\nclause",
    ]
    assert len(mail["requests"]) == 3 + 8 + 4 + 1
    mail["empty_pages"] = True
    assert read(enabled=True) == plain and len(mail["requests"]) == 3 + 8 + 1
    del mail["empty_pages"]
    mail["files"] = [_file("0full", b" " * 99), first, second]
    assert read(enabled=True, limit=100) == plain
    assert len(mail["requests"]) == 3 + 3 + 1 + 1
    mail["files"] = [_file("large", b"a" * 90), _file("lie", b"x" * 1000) | {"size": 1}]
    assert read(enabled=True, limit=100) == plain
    mail["files"] = [first | {"contentType": "application/pkcs7-mime"}, _file("0", b"")]
    assert read(enabled=True) == plain
    mail["next"] = "https://example.org/attachments?$skip=2"
    with pytest.raises(ValueError, match="graph_next_link_invalid"):
        read(enabled=True)


def test_attachment_access(outlook, mail):
    first = _file("A", b"one")
    second = _file("B", b"two")
    mail["files"] = [first, second]

    def readers():
        grants = outlook("permissions", enabled=True, toRecipients=[]).documents[0]["body"]
        return grants["documents"][1]["readers"]

    both = readers()
    assert len(both) == 2
    for other in ([first], [first, _file("B", b"bad")], [first, second | {"id": "C"}]):
        mail["other"] = other
        assert readers() == both[:1]
    mail["files"] = mail["other"] = [first]
    mail["personal_denial"] = True
    grants = outlook("permissions", enabled=True, toRecipients=[]).documents[0]["body"]
    assert [doc["readers"] for doc in grants["documents"]] == [both, both[1:]]
    mail["limited"] = 0
    mail["passes"] = iter([{"personal_denial": True}, {"personal_denial": False}])
    assert readers() == both[1:]
    # A one-pass denial of the folder itself still invalidates the run.
    mail["passes"] = iter([{"denied": True}, {"denied": False}])
    with pytest.raises(ValueError, match="unstable_permissions"):
        readers()
    del mail["passes"], mail["limited"]
    mail["denied"] = True
    assert readers() == both[1:]
    with pytest.raises(ValueError, match="outlook_message_invalid"):
        outlook("content", enabled=True, hasAttachments=1)
    outlook("content", enabled=True, isDraft=True)
    assert len(mail["requests"]) == 3
    for status in (403, 404):
        mail["listing_status"] = status
        with pytest.raises(ValueError, match="http_failure"):
            readers()


@pytest.mark.parametrize(
    "failure",
    [
        {"current": {"changeKey": "v2"}},
        {"current": {"parentFolderId": "other"}},
        {"current": {"id": "AAkX"}},
        {"file_status": 403},
        {"file_status": 404},
    ],
)
def test_attachment_recovery(outlook, mail, failure):
    mail["files"] = [_file("A", b"before")]
    known = {}

    def source():
        return outlook("sync", enabled=True, known=known, toRecipients=[])

    def changes():
        return [row for batch in source().content(None) for row in batch.changes.to_pylist()]

    first, second = changes()
    known.update({row["root_id"]: row["source_revision"] for row in (first, second)})
    both = next(source().permissions(None)).documents[0].readers
    assert len(both) == 2

    # The attachment is the second reader's only message. A miss in either
    # pass must not hold up the first reader's unrelated folder revocation.
    mail["limited"] = 1
    one, shared = next(source().permissions(None)).documents
    assert one.readers == both[:1] and shared.readers == both
    mail["denied"] = True
    valid = {"current": {}, "file_status": None}
    mail["passes"] = iter([failure, valid, valid, failure])
    assert all(not grant.readers for grant in next(source().permissions(None)).documents)
    assert not next(source().members(None)).users
    del mail["passes"]
    mail.update(valid)
    assert next(source().permissions(None)).documents[1].readers == both[1:]

    del mail["limited"]
    mail.update(failure)
    one, withheld = next(source().permissions(None)).documents
    assert one.readers == both[1:] and not withheld.readers
    assert [user.id for user in next(source().members(None)).users] == [both[1][4:]]

    mail["files"] = [_file("A", b"after")]
    known["gone"] = "previous"
    invalid, deleted = changes()
    assert invalid["root_id"] == second["root_id"]
    assert invalid["source_revision"].startswith("invalid:")
    assert [s["text"] for s in invalid["sections"]] == ["\0"]
    assert deleted["op"] == "delete" and deleted["root_id"] == "gone"
    del known["gone"]
    for key in failure:
        del mail[key]
    [updated] = changes()
    assert updated["sections"][1]["text"].endswith("after")
    assert not next(source().permissions(None)).documents[1].readers
    known[updated["root_id"]] = updated["source_revision"]
    assert next(source().permissions(None)).documents[1].readers == both[1:]


def test_visibility(outlook):
    assert not outlook("content", metadata={"isHidden": True}).documents
    for key in ("String 0x001a", "String 0x1a"):
        scan = outlook("reconcile", singleValueExtendedProperties=[{**CLASS, "id": key}])
        assert len(scan.documents[-1]["body"]["root_ids"]) == 2
    for key, value in (("Integer 0x36", "2"), ("Boolean 0x10f4", "true"), (PRIVATE, "True")):
        props = [CLASS, {**CLASS, "id": key, "value": value}]
        scan = outlook("reconcile", singleValueExtendedProperties=props)
        assert scan.documents[-1]["body"]["root_ids"] == [f"outlook:{MAILBOX}:AAkX"]


@pytest.mark.parametrize(
    ("changes", "error"),
    [
        ({"metadata": {"id": FOLDER.lower()}}, "folder_invalid"),
        ({"metadata": {"isHidden": 0}}, "folder_invalid"),
        ({"parentFolderId": FOLDER.lower()}, "folder_mismatch"),
        ({"isDraft": 0}, "draft_invalid"),
        ({"singleValueExtendedProperties@odata.nextLink": "more"}, "visibility_invalid"),
        ({"singleValueExtendedProperties": None}, "visibility_invalid"),
        ({"singleValueExtendedProperties": []}, "visibility_invalid"),
        (
            {"singleValueExtendedProperties": [{**CLASS, "id": "Integer 0x0036", "value": "0"}]},
            "visibility_invalid",
        ),
        (
            {"singleValueExtendedProperties": [{**CLASS, "id": PRIVATE, "value": "0"}]},
            "visibility_invalid",
        ),
        ({"singleValueExtendedProperties": [{**CLASS, "value": 1}]}, "visibility_invalid"),
        ({"singleValueExtendedProperties": [{**CLASS, "value": " "}]}, "visibility_invalid"),
        ({"singleValueExtendedProperties": [CLASS, {"error": {}}]}, "visibility_invalid"),
        (
            {"singleValueExtendedProperties": [{**CLASS, "id": "String 0x001B"}]},
            "visibility_invalid",
        ),
        ({"id": "bad:id"}, "message_invalid"),
        ({"changeKey": ""}, "message_invalid"),
        ({"body": graph_object("itemBody", contentType="unknown", content="")}, "message_invalid"),
        ({"receivedDateTime": "2026-03-01"}, "timestamp_invalid"),
        ({"receivedDateTime": "2026-03-01T10:00:00+00:60"}, "timestamp_invalid"),
    ],
)
def test_incomplete_listing_fails(outlook, changes, error):
    with pytest.raises(ValueError, match=f"^outlook_{error}$"):
        outlook("reconcile", **changes)


def test_explicit_scope():
    for mailbox, folder in [
        ("me", FOLDER),
        (PERSONAL[:-1], FOLDER),
        (PERSONAL + "0", FOLDER),
        ("g" + PERSONAL[1:], FOLDER),
        ("ops@example.org", FOLDER),
        (MAILBOX + "\n", FOLDER),
        (MAILBOX, FOLDER + "\n"),
        (MAILBOX, ""),
        (MAILBOX, ".."),
    ]:
        with pytest.raises(ConfigError):
            Scope.parse({"mailbox_id": mailbox, "folder_id": folder})


def _user(letter):
    return f"{letter * 8}-1234-4234-8234-123456789abc"


@pytest.fixture
def team(monkeypatch):
    from types import SimpleNamespace

    from fake_http import WorldAdapter

    from fyrr_connectors import _http

    scope = {"group_id": MAILBOX, "folder_id": "inbox", "since_days": 7}
    app = {"tenant_id": MAILBOX, "client_id": MAILBOX, "client_secret": {"env": "APP_KEY"}}
    state = SimpleNamespace(
        scope=scope,
        known={},
        cursor=None,
        calls=[],
        members=[],
        pages=iter(()),
        listings=iter(()),
        denied={},
        quota={},
        messages={},
        damaged={},
        changes={},
        download=None,
        limit=4096,
    )

    def join(letter):
        state.members.append(
            graph_object(
                "user",
                id=_user(letter),
                accountEnabled=True,
                userType="Member",
                userPrincipalName=f"{letter}@example.org",
            )
        )
        state.messages[letter] = ["shared", "private"]

    for letter in "abc":
        join(letter)

    def answer(request):
        url = urlsplit(request.url)
        if request.method == "POST":
            assert url.netloc == "login.microsoftonline.com"
            return 200, {"access_token": "app", "expires_in": 3600}, {}
        assert (
            url.netloc == "graph.microsoft.com" and request.headers["Authorization"] == "Bearer app"
        )
        if url.path == f"/v1.0/groups/{MAILBOX}/members":
            if "$skip" not in url.query:
                assert "accountEnabled" in parse_qs(url.query)["$select"][0]
            page = next(state.pages, {"value": state.members})
            return (403, {}, {}) if page is None else (200, page, {})
        letter = url.path.split("/")[3][0]
        path = url.path.removeprefix(f"/v1.0/users/{_user(letter)}/mailFolders/inbox")
        state.calls.append((letter, path))
        if (
            path.startswith("/messages/")
            and letter in state.quota
            and (
                sum(u == letter and p.startswith("/messages/") for u, p in state.calls)
                > state.quota[letter]
            )
        ):
            return 429, {}, {}
        if letter in state.denied:
            return state.denied[letter], {"error": {"code": "MailboxNotEnabledForRESTAPI"}}, {}
        if not path:
            return 200, {"id": FOLDER if letter == "a" else letter, "isHidden": False}, {}
        items = [
            MESSAGE
            | {
                "id": i,
                "parentFolderId": FOLDER if letter == "a" else letter,
                "hasAttachments": i == "shared",
                "changeKey": state.changes.get((letter, i), "v1"),
            }
            for i in state.messages[letter]
        ]
        if path == "/messages":
            query = parse_qs(url.query)
            cutoff = datetime.fromisoformat(
                query["$filter"][0].removeprefix("receivedDateTime ge ")
            )
            expected = datetime.now(UTC) - timedelta(days=scope.get("since_days", 30))
            assert abs((cutoff - expected).total_seconds()) < 10
            assert "body" not in query["$select"][0]
            if letter == "a" and (listing := next(state.listings, None)):
                length, count = listing
                return 200, {"value": items[:length], "@odata.count": count}, {}
            return 200, {"value": items}, {}
        identity = path.split("/")[2]
        item = next(m for m in items if m["id"] == identity)
        file = _file("file", b"sample" * 100)
        if path.endswith("/attachments"):
            return 200, {"value": [file]}, {}
        if path.endswith("/file"):
            if isinstance(state.download, int):
                return state.download, {}, {}
            return 200, state.download or file, {}
        damage = state.damaged.get((letter, identity), {})
        if isinstance(damage, int):
            return damage, {}, {}
        return 200, damage if isinstance(damage, bytes) else item | damage, {}

    original = _http.session

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    monkeypatch.setenv("APP_KEY", "synthetic")
    monkeypatch.setattr(_http, "session", session)

    def source(full=False):
        result = scan("outlook", {"app": app}, scope, state.known, readers=(), full=full)
        result.context = replace(
            result.context, limits=replace(result.context.limits, document_max_bytes=state.limit)
        )
        return result

    def sync(full=False):
        state.calls.clear()
        rows = {}
        for batch in source(full).content(state.cursor):
            state.cursor = batch.cursor
            assert len(batch.cursor.encode()) <= 16384
            for row in batch.changes.to_pylist():
                root = row["root_id"]
                rows[root] = row["sections"]
                state.known[root] = row["source_revision"]
        return rows

    state.join, state.source, state.sync = join, source, sync
    state.grants = lambda: {
        g.root_id: g.readers for b in source().permissions(None) for g in b.documents
    }
    state.listed = lambda: {r for b in source().listing(None) for r in b.root_ids}
    return state


def test_team_mailboxes(team, monkeypatch):
    team.members.extend(graph_object(kind) for kind in ("device", "servicePrincipal", "group"))
    team.members.extend(
        [team.members[0] | {"userType": "Guest"}, graph_object("user", id=_user("d"))]
    )
    for invalid in (
        {"since_days": 0},
        {"since_days": 366},
        {"since_days": True},
        {"group_id": "not-a-guid"},
        {"mailbox_id": MAILBOX},
    ):
        with pytest.raises(ConfigError):
            Scope.parse(team.scope | invalid)
    with pytest.raises(ConfigError):
        scan("outlook", {"access_token": {"env": "TOKEN"}}, team.scope, {}, readers=())
    first = {
        "value": team.members[:1],
        "@odata.nextLink": f"https://graph.microsoft.com/v1.0/groups/{MAILBOX}/members?$skip=1",
    }
    team.pages = iter([first, {"value": team.members[1:]}])
    rows = team.sync()
    assert len(rows) == 6 and team.listed() == rows.keys()
    assert team.grants() == {r: (f"usr:graph:graph.microsoft.com:{r.split(':')[1]}",) for r in rows}
    assert not team.sync() and not any("/messages/" in p for _, p in team.calls)
    with monkeypatch.context() as patch:
        patch.setattr(team, "members", team.members[:3])
        patch.setattr("fyrr_connectors._http.MAX_ENTRIES", 4)
        with pytest.raises(ValueError, match="document_limit"):
            team.listed()
        patch.setitem(team.messages, "a", ["a", "b", "c", "d", "e"])
        patch.setitem(team.messages, "b", ["shared", "new"])
        old, new = f"outlook:{_user('b')}:private", f"outlook:{_user('b')}:new"
        assert team.listed() == (rows.keys() - {old}) | {new}
        assert {r for r, g in team.grants().items() if g} == {
            r for r in rows if _user("a") not in r and r != old
        }
        reader = team.source()
        changes = [r for b in reader.content(None) for r in b.changes.to_pylist()]
        assert reader._unread_counts() == {"document_limit": 1}
        assert {(r["op"], r["root_id"]) for r in changes} == {("delete", old), ("upsert", new)}
    # One sighting prevents deletion. Both walks must agree to grant access.
    team.listings = iter([(1, 1), (2, 2)])
    assert team.listed() == rows.keys()
    team.listings = iter([(1, 1), (2, 2)])
    assert not team.sync()
    team.listings = iter([(2, 2), (1, 1)])
    assert not team.grants()[f"outlook:{_user('a')}:private"]
    del team.scope["since_days"]
    team.changes["a", "private"] = "v2"
    changed = f"outlook:{_user('a')}:private"
    assert not team.grants()[changed]
    assert list(team.sync()) == [changed]
    assert team.grants()[changed]
    with monkeypatch.context() as patch:
        patch.delitem(team.members[0], "userType")
        assert {r for r, g in team.grants().items() if g} == {
            r for r in rows if _user("a") not in r
        }
        assert team.listed() == rows.keys() and not team.sync()
        assert all(owner != "a" for owner, _ in team.calls)
    team.members.pop(0)
    team.members[0]["accountEnabled"] = False
    kept = {r for r in rows if _user("c") in r}
    assert {r for r, g in team.grants().items() if g} == team.listed() == kept
    for partial in (
        {"value": []},
        {"value": [], "partial": True},
        {"value": [], "@odata.nextLink": None},
        {"value": [], "@odata.count": 1},
    ):
        for run in (team.grants, team.listed):
            team.pages = iter([partial, {"value": team.members}])
            with pytest.raises(ValueError):
                run()
    team.pages = iter([first, None])
    with pytest.raises(ValueError, match="http_failure"):
        team.listed()
    del team.members[1]["accountEnabled"]
    assert not any(team.grants().values()) and team.listed() == kept
    team.members.clear()
    assert not any(team.grants().values()) and not team.listed()


@pytest.mark.parametrize("length", [0, 1])
def test_team_incomplete_folder(team, length):
    known = team.sync()
    team.listings = iter([(length, 2)] * 6)
    assert team.listed() == known.keys()
    assert not team.sync()
    assert {root for root, readers in team.grants().items() if not readers} == {
        root for root in known if _user("a") in root
    }


@pytest.mark.parametrize("failure", [404, "response_limit"])
def test_team_message_failure(team, failure):
    prefix = f"outlook:{_user('a')}:"
    team.messages["a"] = ["first", "lost", "last"]
    team.sync()
    team.messages["a"].append("new")
    for identity in ("lost", "last"):
        team.changes["a", identity] = "v2"
    team.damaged["a", "lost"] = 404 if failure == 404 else b"x" * ((16 << 20) + 1)
    rows = team.sync()
    assert {prefix + "last", prefix + "new"} <= rows.keys()
    if failure == 404:
        assert prefix + "lost" not in rows
        team.messages["a"].extend(f"m{i}" for i in range(130))
        team.quota["a"] = 101  # One repeated 404 leaves room for 100 messages.
        assert [len(team.sync()) for _ in range(3)] == [100, 30, 0]
    else:
        assert rows[prefix + "lost"][0]["text"] == "\0"
    team.damaged.clear()
    assert list(team.sync()) == [prefix + "lost"]


def test_team_attachments(team):
    team.damaged["a", "private"] = {"subject": 123}
    root = f"outlook:{_user('a')}:shared"
    assert [r for r, s in team.sync().items() if s[0]["text"] == "\0"] == [
        f"outlook:{_user('a')}:private"
    ]
    team.damaged.clear()
    team.scope["include_attachments"] = True
    for limit in (4096, 512, 4096):
        team.limit = limit
        assert not any(team.grants().values())
        assert len(team.sync()[root]) == (1 if limit == 512 else 2)
        assert all(team.grants().values())
    for status in (403, 404):
        team.download = status
        assert not team.grants()[root]
    team.download = _file("file", b"sample" * 100) | {"contentBytes": "eA=="}
    assert len(team.sync(full=True)[root]) == 1
    assert "files:" not in team.known[root] and not team.grants()[root]
    team.download = {"contentBytes": "?"}
    team.sync(full=True)
    assert "files:" not in team.known[root] and not team.grants()[root]
    team.download = b"x" * ((16 << 20) + 1)
    assert len(team.sync()[root]) == 1 and team.grants()[root]
    assert not team.sync()
    team.download = None
    team.sync(full=True)
    team.scope["include_attachments"] = False
    assert not team.grants()[root]
    assert len(team.sync()[root]) == 1 and all(team.grants().values())


@pytest.mark.parametrize("status", [400, 403, 404, 429])
def test_team_resume(team, monkeypatch, status):
    from fyrr_connectors import _http

    team.join("d")
    team.messages["c"] = [f"m{i}" for i in range(12)]
    team.sync()
    team.denied = {"a": 404, "b": status}
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 10)
        team.sync(full=True)
        assert ("c", "/messages/m3") in team.calls
        del team.denied["a"]
        team.join("0")
        for letter in "ac":
            team.messages[letter].insert(0, "new")
        reads = []
        for _ in range(8):
            team.sync()
            reads.extend((u, p) for u, p in team.calls if "/messages/" in p)
        assert ("c", "/messages/m3") not in reads
        assert {
            ("a", "/messages/new"),
            ("a", "/messages/shared"),
            ("c", "/messages/new"),
            ("c", "/messages/m11"),
            ("d", "/messages/private"),
            ("0", "/messages/shared"),
        } <= set(reads)
    assert team.listed() == team.known.keys()
    assert {r for r, g in team.grants().items() if not g} == {
        r for r in team.known if _user("b") in r
    }
    team.denied.clear()
    team.sync()
    assert [u for u, p in team.calls if "/messages/" in p] == ["b", "b"]
    team.scope["include_attachments"] = True
    team.denied["b"] = status
    team.quota["c"] = 3
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 16)
        for _ in range(10):
            team.sync()
    assert all(("files:" in rev) == (_user("b") not in r) for r, rev in team.known.items())
    team.denied.clear()
    team.sync()
    assert {u for u, p in team.calls if "/messages/" in p} == {"b"}


if __name__ == "__main__":
    import json
    import sys

    requests: list[str] = []

    class Mailbox(JsonHandler):
        def do_POST(self):
            assert self.path == "/fake/request_log"
            self.send_json(200, {"result": requests})
            requests.clear()

        def do_GET(self):
            path = urlsplit(self.path).path
            requests.append(path)
            if path.endswith("/messages"):
                self.send_json(200, {"value": [MESSAGE]})
            else:
                self.send_json(200, {"id": FOLDER, "isHidden": False})

    with Serving(Mailbox) as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
