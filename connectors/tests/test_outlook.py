"""Outlook folder scans through the installed provider and a loopback Graph API."""

import base64
from dataclasses import replace
from io import BytesIO
from urllib.parse import parse_qs, quote, urlsplit

import pytest
from documents import pdf, word
from fake_http import JsonHandler, Serving
from file_scans import scan
from mail_parts import headers

from fyrr_connectors import testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.outlook.config import Scope

MAILBOX = "12345678-1234-1234-1234-123456789abc"
FOLDER = "AAMk+/A="
PERSONAL = "0123456789abcdef"
PRIVATE = "Boolean {00062008-0000-0000-C000-000000000046} Id 0x8506"
CLASS = {"id": "String 0x001A", "value": "IPM.Note"}
MESSAGE = {
    "id": "AAkX",
    "changeKey": "v1",
    "parentFolderId": FOLDER,
    "isDraft": False,
    "singleValueExtendedProperties": [CLASS],
    "subject": "Přehled",
    "body": {"contentType": "text", "content": "a < b & 東京"},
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
                return self.send_json(200, {"id": token, "accountEnabled": True})
            if (
                token not in {"test-token", *(p["user_id"] for p in profiles)}
                or self.headers.get("Prefer")
                != 'IdType="ImmutableId", outlook.body-content-type="text"'
            ):
                return self.send_json(400, {})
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
            folder = {"id": FOLDER, "isHidden": False, **(metadata or {})}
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
            {"id": "Integer 0x0036", "value": "0"},
            {"id": "Boolean 0x10F4", "value": "False"},
            CLASS,
            {"id": PRIVATE, "value": "false"},
        ],
        body={"contentType": "html", "content": "<p>Ré<b>sumé</b> 🦊</p><p>&amp; 東京</p>"},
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
        result = outlook("content", body={"contentType": "text", "content": body}, **fields)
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
        props = [CLASS, {"id": key, "value": value}]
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
            {"singleValueExtendedProperties": [{"id": "Integer 0x0036", "value": "0"}]},
            "visibility_invalid",
        ),
        ({"singleValueExtendedProperties": [{"id": PRIVATE, "value": "0"}]}, "visibility_invalid"),
        ({"singleValueExtendedProperties": [{**CLASS, "value": None}]}, "visibility_invalid"),
        ({"singleValueExtendedProperties": [{**CLASS, "value": " "}]}, "visibility_invalid"),
        (
            {"singleValueExtendedProperties": [{**CLASS, "id": "String 0x001B"}]},
            "visibility_invalid",
        ),
        ({"id": "bad:id"}, "message_invalid"),
        ({"changeKey": ""}, "message_invalid"),
        ({"body": {"contentType": "unknown", "content": ""}}, "message_invalid"),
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
