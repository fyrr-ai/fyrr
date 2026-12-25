"""Outlook folder scans through the installed provider and a loopback Graph API."""

from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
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


@pytest.fixture
def outlook(monkeypatch):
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
            if url.path == "/v1.0/me":
                return self.send_json(200, {"id": token, "accountEnabled": True})
            if (
                token not in {"test-token", *(p["user_id"] for p in profiles)}
                or self.headers.get("Prefer")
                != 'IdType="ImmutableId", outlook.body-content-type="text"'
            ):
                return self.send_json(400, {})
            if url.path == path and parse_qs(url.query) == {"$select": ["id,isHidden"]}:
                return self.send_json(200, folder)
            if url.path != path + "/messages" or folder.get("isHidden"):
                return self.send_json(400, {})
            if url.query == "$skip=25":
                row = last
                if token == profiles[0]["user_id"]:
                    row = {**last, "toRecipients": last["toRecipients"][::-1]}
                return self.send_json(200, {"value": [row]})
            if parse_qs(url.query) != {
                "$select": [
                    "id,parentFolderId,isDraft,changeKey,subject,body,webLink,"
                    "from,toRecipients,ccRecipients,sentDateTime,receivedDateTime"
                ],
                "$expand": [
                    "singleValueExtendedProperties($filter=id eq 'Integer 0x0036' or "
                    f"id eq 'Boolean 0x10F4' or id eq 'String 0x001A' or id eq '{PRIVATE}')"
                ],
                "$top": ["25"],
            }:
                return self.send_json(400, {})
            self.send_json(
                200,
                {
                    "value": [MESSAGE, {**MESSAGE, "id": "draft", "isDraft": True}],
                    "@odata.nextLink": server.endpoint + url.path + "?$skip=25",
                },
            )

    with Serving(Handler) as server:

        def sync(kind, *, account=MAILBOX, metadata=None, **changes):
            nonlocal last, path, folder
            path = f"/v1.0/users/{account}/mailFolders/AAMk%2B%2FA%3D"
            folder = {"id": FOLDER, "isHidden": False, **(metadata or {})}
            last = {**MESSAGE, "id": "AAkx", **changes}
            return testkit.run_sync(
                "outlook",
                kind,
                settings={
                    "access_token": {"env": "FYRR_OUTLOOK_TOKEN"},
                    "api_endpoint": server.endpoint,
                    "profiles": profiles if kind == "permissions" else [],
                },
                permissions="sync" if kind == "permissions" else "fixed",
                scope={"mailbox_id": account.upper(), "folder_id": FOLDER},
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
