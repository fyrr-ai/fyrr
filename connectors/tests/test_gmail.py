"""Gmail label scans through the installed provider and a loopback Gmail API."""

import json
import re
from base64 import urlsafe_b64encode
from copy import deepcopy
from dataclasses import asdict, replace
from itertools import product, repeat
from time import monotonic, time
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving, WorldAdapter
from mail_parts import bodies, check_repair, wire_headers

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.gmail.config import Scope

ACCOUNT = "ops@example.org"
LABEL = "Label_123"
TOKEN = "next+/=&"
MESSAGE = {"id": "ca11", "labelIds": [LABEL], "internalDate": "1704067200000"}


def _part(kind, value, **extra):
    data = value.encode()
    return {
        "mimeType": kind,
        "body": {"size": len(data), "data": urlsafe_b64encode(data).decode().rstrip("=")},
        **extra,
    }


def _quota(reason):
    return {"error": {"code": 403, "errors": [{"domain": "usageLimits", "reason": reason}]}}


def _label():
    responses = {
        "profile": {"emailAddress": ACCOUNT},
        f"labels/{LABEL}": {"id": LABEL},
        "messages": {"messages": [{"id": "ca11"}], "nextPageToken": TOKEN},
        TOKEN: {"messages": [{"id": key} for key in ("ca12", "d1", "d2", "d3")]},
        "messages/ca11": {
            **MESSAGE,
            "payload": {
                "mimeType": "multipart/mixed",
                "headers": [{"name": "sUbJeCt", "value": "Přehled"}],
                "parts": [
                    _part("text/plain", "private", filename="notes.txt"),
                    _part(
                        "text/plain",
                        "hidden",
                        headers=[{"name": "Content-Disposition", "value": "Attachment"}],
                    ),
                    {"mimeType": "text/plain", "body": {"attachmentId": "secret"}},
                    {"mimeType": "message/rfc822", "parts": [_part("text/plain", "forwarded")]},
                    {
                        "mimeType": "multipart/alternative",
                        "parts": [
                            {"mimeType": "text/html", "body": {"size": 1, "data": "_w"}},
                            _part("text/plain", "a < b & 東京 🦊"),
                        ],
                    },
                ],
            },
        },
        "messages/ca12": {
            **MESSAGE,
            "id": "ca12",
            "payload": _part(
                "text/html", "<p>Žluťoučký</p><script>hidden</script><p>A &amp; B</p>"
            ),
        },
        **{
            f"messages/{key}": {"id": key, "labelIds": [LABEL, status]}
            for key, status in zip(("d1", "d2", "d3"), ("DRAFT", "SPAM", "TRASH"), strict=True)
        },
    }

    views = {"Bearer test-token": responses}
    issued = {}

    class Handler(JsonHandler):
        def send_json(self, status, body, headers=None):
            # Each messages.get issues fresh download IDs. Earlier IDs still work.
            if isinstance(body, dict) and isinstance(body.get("payload"), dict):
                body = deepcopy(body)
                pending = [body["payload"]]
                while pending:
                    part = pending.pop()
                    pending.extend(part.get("parts", []))
                    if isinstance(data := part.get("body"), dict) and "attachmentId" in data:
                        prefix = f"messages/{body['id']}/attachments/"
                        token = f"download-{len(issued)}"
                        issued[prefix + token] = prefix + data["attachmentId"]
                        data["attachmentId"] = token
            super().send_json(status, body, headers)

        def do_GET(self):
            url = urlsplit(self.path)
            path = url.path.removeprefix("/gmail/v1/users/me/")
            path = issued.get(path, path)
            query = parse_qs(url.query)
            expected = {}
            if path == "messages":
                expected = {"labelIds": [LABEL], "includeSpamTrash": ["false"], "q": ["-in:drafts"]}
                if "maxResults" in query:  # diff-vs-main also runs the previous connector.
                    expected["maxResults"] = ["500"]
                if "pageToken" in query:
                    expected["pageToken"] = [TOKEN]
                    path = TOKEN
            elif path.startswith("messages/") and "/attachments/" not in path:
                expected = {"format": ["full"]}
            view = views.get(self.headers.get("Authorization"), {})
            view.setdefault("calls", []).append(path)
            if response := next(view.get("sequence", {}).get(path, iter(())), None):
                return self.send_json(*response)
            if path == "messages/gone":
                return self.send_json(404, {})
            if path not in view or query != expected:
                return self.send_json(400, {})
            self.send_json(*(next(view.get("refusals", iter(())), None) or (200, view[path])))

    return Serving(Handler), responses, views


@pytest.fixture
def gmail(monkeypatch):
    monkeypatch.setenv("FYRR_GMAIL_TOKEN", "test-token")
    server, responses, views = _label()
    with server:
        settings = {"access_token": {"env": "FYRR_GMAIL_TOKEN"}, "api_endpoint": server.endpoint}
        scope = {"account": ACCOUNT.upper(), "label_id": LABEL}

        def sync(kind, **limits):
            return testkit.run_sync(
                "gmail",
                kind,
                settings=settings,
                scope=scope,
                readers=["grp:ops"],
                limits=replace(testkit.DEFAULT_LIMITS, **limits),
            )

        yield sync, responses, settings, scope, views


def _multipart(kind, *parts):
    return {"mimeType": f"multipart/{kind}", "parts": list(parts)}


def _updated(html="<p>東京</p>"):
    payload = _multipart(
        "mixed",
        _multipart("alternative", _part("text/plain", " "), _part("text/html", html)),
    )
    payload["headers"] = [{"name": "Subject", "value": "Update"}]
    return payload


def test_message_body(gmail):
    sync, responses, *_ = gmail
    for raw, body, expected in wire_headers():
        fields = [{"name": name, "value": value} for name, value in raw]
        responses["messages/ca11"]["payload"] = _part("text/plain", body, headers=fields)
        first, _ = sync("content").documents[0]["body"]["changes"]
        assert first["sections"] == [
            {"text": "(No subject)" + ("\n\n" + expected if expected else "")}
        ]
        assert first["metadata"]["updated_at"] == "2024-01-01T00:00:00Z"
    fields = [{"name": "From", "value": "\udcff"}, {"name": "Date"}, {"name": "Bcc", "value": 1}]
    responses["messages/ca11"]["payload"] = _part("text/plain", "Body", headers=fields)
    first, _ = sync("content").documents[0]["body"]["changes"]
    assert first["sections"] == [{"text": "(No subject)\n\nBody"}]

    damaged = {"mimeType": "text/html", "body": {"size": 1, "data": "!"}}
    for payload, expected in bodies(_part, _multipart, damaged):
        payload["headers"] = [{"name": "Subject", "value": "Update"}]
        responses["messages/ca11"]["payload"] = payload
        first, _ = sync("content").documents[0]["body"]["changes"]
        assert first["sections"] == [{"text": "Update" + ("\n\n" + expected if expected else "")}]


def _file(data, name="Přehled 1.txt", **extra):
    body = {"size": len(data), "data": urlsafe_b64encode(data).decode()}
    return {"mimeType": "application/octet-stream", "filename": name, "body": body, **extra}


def test_attachments(gmail):
    from documents import word

    sync, mail, _, scope, _ = gmail
    parts = [_part("text/plain", "Body"), _file(word("first"), "Příloha.docx", partId="1")]
    mail["messages/ca11"]["payload"] = _multipart("mixed", *parts)
    parts = mail["messages/ca11"]["payload"]["parts"]
    path = "messages/ca11/attachments/second"
    mail[path] = _file(word("second"))["body"]
    parts.append(
        _file(
            b"",
            "Příloha.docx",
            partId="2",
            body={"attachmentId": "second", "size": mail[path]["size"]},
        )
    )

    def read(**limits):
        mail["calls"] = []
        return sync("content", **limits).documents[0]["body"]["changes"][0]

    plain = read()
    calls = mail["calls"]
    scope["include_attachments"] = False
    assert read() == plain and mail["calls"] == calls and path not in calls
    scope["include_attachments"] = True
    row = read()
    assert row["metadata"] == plain["metadata"] and row["readers"] == ["grp:ops"]
    assert row["source_revision"] != plain["source_revision"]
    assert [s["text"] for s in row["sections"]] == [
        "(No subject)\n\nBody",
        "Attachment 2 · Příloha.docx\nfirst",
        "Attachment 3 · Příloha.docx\nsecond",
    ]
    assert mail["calls"].count(path) == 1
    assert mail["calls"].count("messages/ca11") == 2

    text = "東京 " * 3000 + "end"
    parts[1:] = [_file(text.encode(), partId="1")]
    long = read()
    _, *sections = long["sections"]
    assert len(sections) == 2
    for i, section in enumerate(sections):
        assert section["location"] == {"kind": "attachment", "label": "2", "index": i}
        assert len(section["text"].encode()) <= 16384
    assert "".join(s["text"].split("\n", 1)[1] for s in sections) == text
    assert read(max_bytes=2048) == read(change_max_bytes=4096, record_bytes=256) == plain
    for change in ({"partId": "new"}, {"body": _file(text.encode("utf-8-sig"))["body"]}):
        parts[1:] = [_file(text.encode(), partId="1") | change]
        assert read()["source_revision"] != long["source_revision"]

    for field in (
        'filename="=?UTF-8?Q?P=C5=99ehled.txt?="',
        "filename*=UTF-8''P%C5%99ehled.txt",
        'filename="Přehled.txt"; filename="other.txt"',
    ):
        parts[1:] = [
            _file(
                b"ok",
                "",
                headers=[{"name": "Content-Disposition", "value": "attachment; " + field}],
            )
        ]
        assert read()["sections"][1]["text"] == "Attachment 2 · Přehled.txt\nok"
    parts[1:] = [_file(b" " * 99), _file(b"ok")]
    assert read(document_max_bytes=100) == plain
    body = parts[0]
    for disposition in ("inline", "attachment"):
        headers = [{"name": "Content-Disposition", "value": f'{disposition}; filename="p.txt"'}]
        damaged = _file(b"ignored", "", headers=headers)
        if disposition == "attachment":
            headers.append({"name": "Content-Type"})
        else:
            damaged["body"] = None
        for order in ([damaged, body], [body, damaged]):
            parts[:] = order
            assert read() == plain
        parts[:] = [damaged | {"mimeType": "text/plain", "headers": headers[1:]}]
        with pytest.raises(ValueError, match=r"gmail_(header|body)_invalid"):
            read()
    parts[:] = [
        _file(b"", body=None),
        _file(b"", headers=[{"name": "Content-Disposition"}]),
        _file(b"bad", "damaged.pdf"),
        _file(b"", body={"size": 1, "data": "!"}),
        _file(b"hidden", mimeType="application/pkcs7-mime"),
        _file(b"", "link.url"),
        _file(b"\xff"),
        _file(b" "),
        _multipart("encrypted", _file(b"hidden")),
        body,
    ]
    assert read() == plain


@pytest.mark.parametrize("failure", [403, 404, "changed", "different bytes", "deep forward"])
def test_attachment_proof(gmail, monkeypatch, failure):
    from file_scans import scan

    _, mail, settings, scope, views = gmail
    scope["include_attachments"] = True
    settings["profiles"] = []
    for user in ("alice", "bob"):
        monkeypatch.setenv(user.upper(), user)
        settings["profiles"].append({"user_id": user, "access_token": {"env": user.upper()}})
    path = "messages/ca11/attachments/file"
    mail[path] = _file(b"before")["body"]
    remote = _file(b"", body={"attachmentId": "file", "size": 6})
    parts = [_part("text/plain", "body"), _multipart("mixed", remote)]
    mail["messages/ca11"]["payload"] = _multipart("mixed", *parts)
    mail[TOKEN] = {"messages": [{"id": "ca12"}]}
    known = {}

    def source():
        return scan("gmail", settings, scope, known, readers=())

    [initial] = source().content(None)
    first, second = initial.changes.to_pylist()
    known.update({r["root_id"]: r["source_revision"] for r in (first, second)})
    views["Bearer alice"] = alice = {**mail, "messages": {"messages": [{"id": "ca11"}]}}
    views["Bearer bob"] = mail.copy()
    both = next(source().permissions(None)).documents[0].readers
    assert len(both) == 2
    if failure == "deep forward":
        # Send raw JSON so the test server need not recurse through the forwarded mail.
        forward = {"mimeType": "message/rfc822", "filename": "fwd.eml", "parts": [None]}
        message = {**MESSAGE, "payload": _multipart("mixed", *parts, forward)}
        nested = b'{"mimeType":"multipart/mixed","parts":[' * 1100 + b"{}" + b"]}" * 1100
        mail["messages/ca11"] = json.dumps(message).encode().replace(b"null", nested)
        views["Bearer alice"] = mail
        views["Bearer bob"] = {}
        fresh = scan("gmail", settings, scope, {}, readers=())
        invalid, sibling = next(fresh.content(None)).changes.to_pylist()
        assert invalid["root_id"] == first["root_id"] and invalid["sections"][0]["text"] == "\0"
        assert sibling == second
        withheld, other = next(source().permissions(None)).documents
        assert not withheld.readers and other.readers == both[:1]
        assert [user.id for user in next(source().members(None)).users] == [both[0][4:]]
        return
    failed = path
    if failure == "changed":
        failed = "messages/ca11"
        bad = (200, {**mail[failed], "historyId": "new"})
    elif isinstance(failure, int):
        bad = (failure, {})
    else:
        bad = (200, _file(b"edited")["body"])
    # The affected message is Alice's only grant. Bob loses the mailbox.
    views["Bearer bob"] = {}
    ok = (200, mail[failed])
    denied, valid = ([ok, bad], [ok, ok]) if failure == "changed" else ([bad], [ok])
    for view in (mail, alice):
        view["sequence"] = {failed: iter(denied + valid + valid + denied)}
        assert all(not g.readers for g in next(source().permissions(None)).documents)
        assert not next(source().members(None)).users
        del view["sequence"]
    views["Bearer bob"] = mail.copy()
    alice["sequence"] = {failed: iter(denied + valid)}
    shared, other = next(source().permissions(None)).documents
    assert shared.readers == other.readers == both[1:]
    if failure != "different bytes":
        mail["sequence"] = {failed: iter(denied)}
        known["gone"] = "previous"
        invalid, deleted = [
            r for batch in source().content(initial.cursor) for r in batch.changes.to_pylist()
        ]
        assert invalid["source_revision"].startswith("invalid:")
        assert invalid["sections"][0]["text"] == "\0"
        assert deleted["op"] == "delete" and deleted["root_id"] == "gone"
        del known["gone"]
    mail[path] = _file(b"edited")["body"]
    assert not next(source().permissions(None)).documents[0].readers
    [replacement] = next(source().content(initial.cursor)).changes.to_pylist()
    assert replacement["sections"][1]["text"].endswith("edited")
    known[first["root_id"]] = replacement["source_revision"]
    mail["messages/ca11"]["payload"]["parts"].pop()
    [detached] = next(source().content(initial.cursor)).changes.to_pylist()
    assert detached["sections"] == first["sections"][:1]


def test_attachment_budget(gmail, monkeypatch):
    from file_scans import scan

    _, mail, settings, scope, views = gmail
    scope["include_attachments"] = True
    monkeypatch.setenv("ALICE", "alice")
    settings["profiles"] = [{"user_id": "alice", "access_token": {"env": "ALICE"}}]
    views["Bearer alice"] = mail
    mail[TOKEN] = {"messages": [{"id": "ca12"}]}
    for identity in ("ca11", "ca12"):
        mail[f"messages/{identity}"]["payload"] = _multipart(
            "mixed", *[_file(b"", body={"attachmentId": str(i), "size": 1}) for i in range(9)]
        )
        for i in range(8):
            mail[f"messages/{identity}/attachments/{i}"] = _file(b"x")["body"]
    monkeypatch.setattr(_http, "MAX_PAGES", 14)
    known = {}
    for readers in ((), ("grp:testkit",)):
        known.clear()

        def source(readers=readers):
            return scan("gmail", settings, scope, known, readers=readers)

        cursor = None
        for _ in range(2):
            mail["calls"] = []
            for batch in source().content(cursor):
                for row in batch.changes.to_pylist():
                    assert row["root_id"] not in known
                    assert len(row["sections"]) == 9
                    known[row["root_id"]] = row["source_revision"]
                cursor = batch.cursor
            assert len(mail["calls"]) <= 14
        assert len(known) == (2 if readers else 1)
        if not readers:
            assert next(source().permissions(None)).documents[0].readers


def test_label_messages(gmail):
    sync, responses, *_ = gmail
    first, second = sync("content").documents[0]["body"]["changes"]
    roots = [f"gmail:{ACCOUNT}:ca11", f"gmail:{ACCOUNT}:ca12"]
    assert [first["root_id"], second["root_id"]] == roots
    assert first["readers"] == second["readers"] == ["grp:ops"]
    assert first["metadata"] == {
        "source_type": "gmail-message",
        "source_uri": "https://mail.google.com/mail/?authuser=ops%40example.org#all/ca11",
        "title": "Přehled",
        "updated_at": "2024-01-01T00:00:00Z",
        "labels": [],
    }
    assert first["sections"][0]["text"] == "Přehled\n\na < b & 東京 🦊"
    assert second["sections"][0]["text"] == "(No subject)\n\nŽluťoučký\nA & B"
    # Send raw JSON so the server's encoder never hits its own recursion limit.
    message = json.dumps({**MESSAGE, "payload": None}).encode()
    leaf = json.dumps(_part("text/plain", "deep")).encode()
    for depth in (400, 500):
        nested = b'{"mimeType":"multipart/mixed","parts":[' * depth + leaf + b"]}" * depth
        responses["messages/ca11"] = message.replace(b"null", nested)
        quarantined, following = sync("content").documents[0]["body"]["changes"]
        assert quarantined["root_id"] == roots[0] and quarantined["sections"] == [{"text": "\0"}]
        assert following == second

    responses["messages/ca11"] = dict(MESSAGE)
    responses["messages/ca11"]["payload"] = _part(
        "text/plain",
        "hidden",
        headers=[{"name": "Content-Type", "value": 'text/plain; name="note.txt"'}],
    )
    responses["messages/ca12"]["payload"]["body"] = {"size": 1, "data": "_w=="}
    subject_only, unreadable = sync("content").documents[0]["body"]["changes"]
    assert unreadable["sections"][0]["text"] == "\0"
    assert subject_only["sections"][0]["text"] == "(No subject)"
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == roots
    responses["messages"] = {"resultSizeEstimate": 0}
    empty = sync("reconcile").documents[-1]["body"]
    assert empty["complete"] and not empty["root_ids"]


@pytest.mark.parametrize(
    ("path", "response", "error"),
    [
        ("profile", {"emailAddress": "other@example.org"}, "account_mismatch"),
        (f"labels/{LABEL}", {"id": LABEL.lower()}, "label_mismatch"),
        ("messages", {}, "page_invalid"),
        ("messages", {"resultSizeEstimate": 0, "partial": True}, "page_invalid"),
        (TOKEN, {"resultSizeEstimate": 0}, "page_invalid"),
        (TOKEN, {"messages": [{"id": "ca11"}]}, "page_invalid"),
        (TOKEN, {"messages": [{"id": "d1"}], "nextPageToken": ""}, "token_invalid"),
        ("messages", {"resultSizeEstimate": False}, "page_invalid"),
        ("messages", {"messages": [{"id": "../profile"}]}, "id_invalid"),
        (TOKEN, {"messages": [{"id": "d1"}], "nextPageToken": TOKEN}, "token_invalid"),
        *[
            (
                "messages/ca11",
                {**MESSAGE, "payload": {"mimeType": "text/plain", "body": body}},
                "body_invalid",
            )
            for body in (
                {"size": 1},
                {"size": 2, "data": "_w"},
                {"size": 1, "data": "!"},
                {"size": 1, "data": "eA="},
                {"size": 1, "data": "eB"},
            )
        ],
        ("messages/ca11", {**MESSAGE, "payload": {}, "internalDate": "1_0"}, "timestamp_invalid"),
        ("messages/ca11", {"id": "different"}, "message_mismatch"),
        ("messages/ca11", {**MESSAGE, "labelIds": ["INBOX"]}, "label_mismatch"),
        ("messages/ca11", {**MESSAGE, "labelIds": LABEL}, "labels_invalid"),
        (
            "messages/ca11",
            {
                **MESSAGE,
                "payload": _part(
                    "text/plain", "x", headers=[{"name": "Subject", "value": "\udcff"}]
                ),
            },
            "header_invalid",
        ),
    ],
)
def test_incomplete_listing_fails(gmail, path, response, error):
    sync, responses, *_ = gmail
    responses[path] = response
    with pytest.raises(ValueError, match=f"^gmail_{error}$"):
        sync("reconcile")


@pytest.mark.parametrize(
    ("refusals", "waited", "error"),
    [
        ([(403, _quota("userRateLimitExceeded"))] * 5, [4, 8, 16, 32, 64], None),
        ([(403, _quota("rateLimitExceeded")), (429, {})], [4, 8], None),
        ([(403, _quota("userRateLimitExceeded"))] * 6, [4, 8, 16, 32, 64], "rate_limited"),
        ([(429, {}, {"Retry-After": "7"})], [7], None),
        ([(429, {}, {"Retry-After": "soon"})], [], "rate_header_invalid"),
        ([(429, {}, {"Retry-After": ""})], [], "rate_header_invalid"),
        ([(403, _quota("rateLimitExceeded"), {"Retry-After": "180"})], [], "http_failure"),
        ([(403, _quota("dailyLimitExceeded"))], [], "http_failure"),
        ([(403, b"denied")], [], "http_failure"),
        ([(403, b'{"error":', {"Content-Length": "150"})], [], "http_failure"),
    ],
)
def test_a_used_up_quota_waits_and_other_refusals_are_final(
    gmail, monkeypatch, refusals, waited, error
):
    sync, responses, *_ = gmail
    waits = []
    monkeypatch.setattr("time.sleep", waits.append)
    responses["refusals"] = iter(refusals)
    if error is None:
        assert len(sync("content").documents[0]["body"]["changes"]) == 2
    else:
        with pytest.raises(ValueError, match=f"^{error}$"):
            sync("content")
    assert waits == waited and next(responses["refusals"], None) is None


def test_explicit_scope():
    for account, label in [
        ("me", LABEL),
        (ACCOUNT, ""),
        (ACCOUNT, "../messages"),
        (ACCOUNT, "SPAM"),
        (ACCOUNT, "INBOX\n"),
        (ACCOUNT + "\n", LABEL),
    ]:
        with pytest.raises(ConfigError):
            Scope.parse({"account": account, "label_id": label})


@pytest.mark.parametrize(("size", "width"), [(9899, 100), (9900, 100), (10001, 37), (10500, 500)])
def test_large_label(monkeypatch, size, width):
    monkeypatch.setenv("FYRR_GMAIL_TOKEN", "test-token")
    source = {
        "source_id": "mail",
        "provider": "gmail",
        "permissions": "fixed",
        "readers": ["grp:ops"],
        "settings": {"access_token": {"env": "FYRR_GMAIL_TOKEN"}},
        "scope": {"account": ACCOUNT, "label_id": LABEL},
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }
    synchronized = size == 10500
    label = [str(i) for i in range(60 if synchronized else size)]
    revoked = False
    invalid = {"bad"}
    quarantined: set[str] = set()
    if synchronized:
        monkeypatch.setenv("FYRR_GMAIL_READER", "reader")
        source.update(permissions="sync", readers=[])
        source["settings"]["profiles"] = [
            {"user_id": "alice", "access_token": {"env": "FYRR_GMAIL_READER"}}
        ]
    known: dict[str, str] = {}
    calls: list[str] = []
    sizes: list[int] = []
    original = _http.session
    cursor = None
    interrupted = size == 10001
    expired = retry = interrupted
    remove_between_pages = False
    monkeypatch.setattr("time.sleep", lambda _: None)

    def answer(request):
        nonlocal expired, retry, remove_between_pages
        url = urlsplit(request.url)
        path = url.path.removeprefix("/gmail/v1/users/me/")
        calls.append(path)
        status = 200
        body: dict
        if revoked and request.headers["Authorization"] == "Bearer reader":
            status, body = 403, {}
        elif path == "profile":
            body = {"emailAddress": ACCOUNT}
        elif path == f"labels/{LABEL}":
            body = {"id": LABEL, "messagesTotal": len(label)}
        elif path == "messages":
            query = parse_qs(url.query)
            assert query["labelIds"] == [LABEL] and query["q"] == ["-in:drafts"]
            assert query["includeSpamTrash"] == ["false"]
            start = int(query.get("pageToken", ["0"])[0])
            if start and remove_between_pages:
                remove_between_pages = False
                label.pop(0)
            body = {"messages": [{"id": i} for i in label[start : start + width]]}
            if start + width < len(label):
                body["nextPageToken"] = str(start + width)
            if start >= 300 and expired:
                expired = False
                status, body = 400, {}
        else:
            assert path.startswith("messages/")
            identity = path.split("/")[1]
            body = {**MESSAGE, "id": identity, "payload": _part("text/plain", "Příloha 東京")}
            if identity in invalid:
                body["payload"]["body"] = {"size": 1, "data": "_w"}
            if retry:
                retry = False
                status, body = 503, {}
        data = json.dumps(body).encode()
        sizes.append(len(data))
        return status, data, {}

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    monkeypatch.setattr(_http, "session", session)

    def scan():
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(pages, []))
        )

    def load():
        nonlocal cursor
        start = len(calls)
        for batch in scan().content(cursor):
            for row in batch.changes.to_pylist():
                if row["op"] == "delete":
                    del known[row["root_id"]]
                elif row["sections"][0]["text"] == "\0":
                    quarantined.add(row["root_id"])
                else:
                    assert row["readers"] == source["readers"]
                    known[row["root_id"]] = row["source_revision"]
            cursor = batch.cursor
        assert len(calls) - start <= 10000

    def roots():
        return {f"gmail:{ACCOUNT}:{i}" for i in label}

    if synchronized:
        load()
        assert len(known) == 60
        grants = next(scan().permissions(None)).documents
        assert {g.root_id for g in grants} == known.keys()
        assert all(g.readers == ("usr:profile:mail:alice",) for g in grants)
        label[:0] = [str(i) for i in range(60, size)]
        load()
        revoked = True
        calls.clear()
        grants = [g for batch in scan().permissions(None) for g in batch.documents]
        assert len(known) == 10000 - 2 - 21
        assert {g.root_id for g in grants} == known.keys()
        assert all(not g.readers for g in grants)
        assert len(calls) == 2 * (10000 + 1)
        calls.clear()
        assert not next(scan().members(None)).users
        assert len(calls) == 2 * (10000 + 1)
        return

    started = monotonic()
    if interrupted:
        with pytest.raises(ValueError, match="http_failure"):
            load()
        assert 0 < len(known) < size
        label.reverse()
    load()
    if len(known) < size:
        load()
    assert known.keys() == roots()
    print("first", size, len(calls), sum(sizes), monotonic() - started)
    assert sum(c.startswith("messages/") for c in calls) == size + interrupted
    for new in (False, True):
        calls.clear()
        sizes.clear()
        if new:
            label.insert(0, "incoming")
        started = monotonic()
        load()
        print("update" if new else "repeat", size, len(calls), sum(sizes), monotonic() - started)
        assert known.keys() == roots()
        assert len(calls) == 2 + (len(label) + width - 1) // width + new

    if not interrupted:
        # A quarantine leaves a new message unindexed and an indexed
        # message at its prior revision. Neither should restart the refresh.
        if size == 9899:
            label.insert(0, "bad")
            invalid.add("0")
            prior = known[f"gmail:{ACCOUNT}:0"]
        settled = cursor
        source["full"] = True
        load()
        assert cursor != settled
        if size == 9899:
            assert quarantined == {f"gmail:{ACCOUNT}:{i}" for i in invalid}
        source["full"] = False
        if size == 9900:
            label.insert(0, "newest")
        calls.clear()
        load()
        assert known.keys() == roots() - {f"gmail:{ACCOUNT}:bad"}
        assert cursor == settled
        assert "messages/0" not in calls and f"messages/{size - 1}" in calls
        assert ("messages/bad" if size == 9899 else "messages/newest") in calls
        if size == 9899:
            assert known[f"gmail:{ACCOUNT}:0"] == prior
            label.remove("bad")

    if interrupted:
        expired = True
        with pytest.raises(ValueError, match="http_failure"):
            next(scan().listing(None))
        listing = list(scan().listing(None))
        assert listing[-1].complete
        assert {root for batch in listing for root in batch.root_ids} == roots()

    label.pop()
    expired = True
    with pytest.raises(ValueError, match="http_failure"):
        load()
    assert len(known) == len(label) + 1
    # Removing a message from page one shifts the first ID of page two
    # backwards. The second walk must save it, even with a real delete due.
    remove_between_pages = True
    listed = roots()
    load()
    assert known.keys() == listed
    load()
    assert known.keys() == roots()


def test_reader_revisions(gmail, monkeypatch):
    _, primary, settings, scope, views = gmail
    profiles = settings["profiles"] = []
    for user in ("alice", "bob"):
        env = f"FYRR_GMAIL_{user.upper()}"
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "access_token": {"env": env}})
    source = {
        "source_id": "mail",
        "provider": "gmail",
        "permissions": "sync",
        "settings": settings,
        "scope": scope,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }

    def scan(known):
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(pages, []))
        )

    changed = {**MESSAGE, "payload": _updated()}
    hidden = _updated("<p>東京</p><script/>private")
    for payload in (changed["payload"], hidden):
        payload["headers"].append({"name": "From", "value": "Ops <ops@example.org>"})
    states = {
        "original": primary,
        "changed": {**primary, "messages/ca11": changed},
        "foreign": {**primary, "profile": {"emailAddress": "other@example.org"}},
        "partial": {**primary, TOKEN: {}},
        "limited": {**primary, "refusals": repeat((403, _quota("rateLimitExceeded")))},
        "unreadable": {
            **primary,
            "messages/ca11": {
                **MESSAGE,
                "payload": {"mimeType": "text/plain", "body": {"size": 1, "data": "_w"}},
            },
        },
        "hidden": {**primary, "messages/ca11": {**MESSAGE, "payload": hidden}},
    }
    revisions = {}
    for version in ("original", "changed"):
        views["Bearer test-token"] = states[version]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        revisions[version] = {r["root_id"]: r["source_revision"] for r in rows}

    waits: list[float] = []
    monkeypatch.setattr("time.sleep", waits.append)
    first, second = [f"gmail:{ACCOUNT}:ca11", f"gmail:{ACCOUNT}:ca12"]
    assert revisions["original"][first] != revisions["changed"][first]
    check_repair(scan, revisions["changed"], first)
    views["Bearer alice"] = views["Bearer bob"] = states["changed"]
    assert len(next(scan(revisions["changed"]).permissions(None)).documents[0].readers) == 2
    views["Bearer bob"] = primary
    # Only the first message changes. A broken second page invalidates both.
    for main, alice, indexed in product((*revisions, "unreadable"), states, revisions):
        views["Bearer test-token"], views["Bearer alice"] = states[main], states[alice]
        known = revisions[indexed]
        grants = next(scan(known).permissions(None)).documents
        assert [grant.root_id for grant in grants] == [first, second]
        for grant in grants:
            expected = tuple(
                f"usr:profile:mail:{user}"
                for user, state in (("alice", alice), ("bob", "original"))
                if state not in ("foreign", "partial", "limited")
                and (grant.root_id == second or state == main == indexed)
            )
            assert grant.readers == expected
            prefix = f"fyrr:proof:v1:{known[grant.root_id]}:"
            assert grant.permission_revision.startswith(prefix) == bool(expected)

    known = revisions["original"]
    views["Bearer test-token"] = primary
    views["Bearer alice"] = states["partial"]
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:mail:bob"]
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0], "user_id", "bob")
        with pytest.raises(ConfigError, match="duplicate user ID"):
            scan(known)
    with monkeypatch.context() as patch:
        patch.setenv("FYRR_GMAIL_ALICE", "test-token")
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan(known).permissions(None))
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0], "access_token", settings["access_token"])
        with pytest.raises(ConfigError, match="dedicated token"):
            scan(known)
    for state, error in (("partial", "gmail_page_invalid"), ("limited", "http_failure")):
        views["Bearer test-token"] = states[state]
        with pytest.raises(ValueError, match=error):
            list(scan(known).content(None))
    # Waiting for a quota would hold up the revocations of the other readers.
    assert not waits
    # A reset requires a fresh read of both indexed messages. The budget
    # fits only one body per run, even though neither produces an upsert.
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 5)
        views["Bearer test-token"] = {**primary, TOKEN: {"messages": [{"id": "ca12"}]}}
        [partial] = scan(known).content("expired")
        [finished] = scan(known).content(partial.cursor)
        assert partial.changes.num_rows == finished.changes.num_rows == 0
        assert not list(scan(known).content(finished.cursor))
        views["Bearer test-token"] = {**states["changed"], TOKEN: {"messages": [{"id": "ca12"}]}}
        [repaired] = scan({**known, first: "older"}).content(partial.cursor)
        assert repaired.changes.to_pylist()[0]["source_revision"] == revisions["changed"][first]

    # A message disappears between listing and download. A failed backfill
    # cannot delay a reader losing access to an already published message.
    pending = {TOKEN: {"messages": [{"id": "ca12"}, {"id": "gone"}]}}
    views["Bearer test-token"] = {**primary, **pending}
    with pytest.raises(ValueError, match="http_failure"):
        list(scan(known).content(None))
    for alice, bob in (("original", "original"), ("foreign", "changed"), ("changed", "foreign")):
        views["Bearer alice"] = {**states[alice], **pending}
        views["Bearer bob"] = {**states[bob], **pending}
        grants = next(scan(known).permissions(None)).documents
        assert {g.root_id: g.readers for g in grants} == {
            root: tuple(
                f"usr:profile:mail:{user}"
                for user, state in (("alice", alice), ("bob", bob))
                if state == "original" or (state == "changed" and root == second)
            )
            for root in known
        }
    views["Bearer test-token"] = {**primary, "messages": {"resultSizeEstimate": 0}}
    assert all(not g.readers for g in next(scan(known).permissions(None)).documents)
    deleted = next(scan(known).content(None)).changes.to_pylist()
    assert [(r["op"], r["root_id"]) for r in deleted] == [("delete", first), ("delete", second)]


@pytest.fixture
def team(monkeypatch):
    from file_scans import scan
    from google_drive.fake_drive import ADMIN, TOKEN_AUDIENCE, FakeDrive, FakeServer

    world = FakeDrive()
    members = []

    def join(uid):
        email = f"{uid}@example.com"
        world.user(email)
        members.append({"id": uid, "type": "USER", "status": "ACTIVE", "email": email})

    for uid in "abc":
        join(uid)
    settings = {"service_account": {"env": "FYRR_KEY"}}
    scope = {"group": "team@example.com", "admin": ADMIN, "label_id": LABEL, "since_days": 7}
    state = SimpleNamespace(
        scope=scope,
        members=members,
        known={},
        calls=[],
        windows=[],
        failure=None,
        join=join,
        messages={},
        plain=set(),
        quota=None,
        quota_limit=2,
        refused=None,
        oversized=None,
        tail={},
        message_pages=iter(()),
        directory=iter(()),
        damaged=False,
        copies=1,
        downloads=iter(()),
    )
    original = _http.session

    def source(*, full=False):
        return scan("gmail", settings, scope, state.known, readers=(), full=full)

    def answer(request):
        if request.method == "POST":
            assert request.url == TOKEN_AUDIENCE
            status, data = login.token(
                {k: v[0] for k, v in parse_qs(request.body.decode()).items()}
            )
            return status, data, {}
        token = request.headers["Authorization"].removeprefix("Bearer ")
        account, scopes = login._tokens[token]
        url = urlsplit(request.url)
        query = parse_qs(url.query)
        state.calls.append((account, url.path))
        if account == ADMIN:
            assert scopes == {
                "https://www.googleapis.com/auth/admin.directory.group.member.readonly"
            }
            assert url.netloc == "admin.googleapis.com"
            assert url.path.endswith("/groups/team%40example.com/members")
            assert query["includeDerivedMembership"] == ["false"]
            if not members:
                return 200, {"kind": "admin#directory#members", "etag": "empty", **state.tail}, {}
            if "pageToken" not in query:
                return (
                    200,
                    {"members": [{"type": "GROUP"}, {"type": "CUSTOMER"}], "nextPageToken": TOKEN},
                    {},
                )
            assert query["pageToken"] == [TOKEN]
            return 200, {"members": next(state.directory, members), **state.tail}, {}
        assert scopes == {"https://www.googleapis.com/auth/gmail.readonly"}
        assert url.netloc == "gmail.googleapis.com"
        path = url.path.removeprefix("/gmail/v1/users/me/")
        if account == state.failure:
            return 403, {}, {}
        if path == "profile":
            return 200, {"emailAddress": account}, {}
        if path == f"labels/{LABEL}":
            return 200, {"id": LABEL}, {}
        if path == "messages":
            state.windows.append(query["q"][0])
            assert query["labelIds"] == [LABEL]
            ids = state.messages.get(account, ["shared", "private"])
            if "pageToken" not in query:
                return 200, {"messages": [{"id": ids[0]}], "nextPageToken": TOKEN}, {}
            assert query["pageToken"] == [TOKEN]
            page = next(state.message_pages, ids[1:])
            return 200, {"messages": [{"id": i} for i in page]}, {}
        identity = path.split("/")[1]
        if account == state.quota:
            reads = sum(u == account and "/messages/" in p for u, p in state.calls)
            attached = scope["include_attachments"] and identity not in state.plain
            if reads > state.quota_limit * (3 if attached else 1):
                return 403, _quota("userRateLimitExceeded"), {}
        if account == "b@example.com" and identity == state.refused:
            return 404, {}, {}
        if account == "b@example.com" and identity == state.oversized:
            return 200, b"x" * ((16 << 20) + 1), {}
        text = "Přehled 東京" if identity == "shared" else account
        if identity in state.plain:
            return 200, MESSAGE | {"id": identity, "payload": _part("text/plain", text)}, {}
        data = account.encode() * state.copies
        if "/attachments/" in path:
            status = (
                next(state.downloads, 200)
                if account == "a@example.com" and identity == "shared"
                else 200
            )
            body = _file(data)["body"]
            if status == "wrong size":
                return 200, body | {"size": len(data) + 1}, {}
            if status == "response_invalid":
                return 200, b"{", {}
            return status, body, {}
        remote = _file(b"", body={"attachmentId": "file", "size": len(data)})
        payload = _multipart("mixed", _part("text/plain", text), remote)
        if state.damaged and account == "a@example.com" and identity == "shared":
            payload["headers"] = [{"name": "X Mailer", "value": "broken"}]
        return 200, MESSAGE | {"id": identity, "payload": payload}, {}

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    def grants():
        return {
            g.root_id: g.readers for batch in source().permissions(None) for g in batch.documents
        }

    def listed():
        return {root for batch in source().listing(None) for root in batch.root_ids}

    def sync(cursor, *, full=False):
        state.calls.clear()
        for batch in source(full=full).content(cursor):
            cursor = batch.cursor
            assert len(cursor.encode()) <= 16_384
            for row in batch.changes.to_pylist():
                if row["sections"][0]["text"] == "\0":
                    # Quarantine leaves the previously published revision in place.
                    assert row["root_id"] == f"gmail:b:{state.oversized}"
                    continue
                attached = (
                    scope["include_attachments"]
                    and row["root_id"].split(":")[-1] not in state.plain
                )
                assert len(row["sections"]) == 1 + attached
                state.known[row["root_id"]] = row["source_revision"]
        return cursor

    with FakeServer(world) as login:
        key = json.loads(login.service_account)
        monkeypatch.setenv("FYRR_KEY", json.dumps(key | {"token_uri": TOKEN_AUDIENCE}))
        monkeypatch.setattr(_http, "session", session)
        state.source = source
        state.sync = sync
        state.grants = grants
        state.listed = listed
        yield state


def test_team_mailboxes(team, monkeypatch):
    known, calls, windows = team.known, team.calls, team.windows
    source, grants, listed = team.source, team.grants, team.listed
    members = team.members
    start = int(time()) - 7 * 86400
    cursor = None
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 9)
        for _ in range(10):
            calls.clear()
            batches = list(source().content(cursor))
            assert len(calls) <= 9
            for batch in batches:
                cursor = batch.cursor
                assert len(cursor.encode()) <= 16384
                for row in batch.changes.to_pylist():
                    assert row["root_id"] not in known and not row["readers"]
                    assert row["permission_revision"] == "fyrr:require-proof:v1"
                    known[row["root_id"]] = row["source_revision"]
            if len(known) == 6:
                break
    assert windows and all(
        q.startswith("-in:drafts after:")
        and start <= int(q.split(":")[-1]) <= int(time()) - 7 * 86400
        for q in windows
    )
    expected = {
        f"gmail:{u}:{msg}": (f"usr:gmail:docs:{u}",) for u in "abc" for msg in ("shared", "private")
    }
    assert known.keys() == listed() == expected.keys()
    assert grants() == expected
    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_ENTRIES", 4)
        with pytest.raises(ValueError, match="document_limit"):
            listed()
        patch.setitem(team.messages, "a@example.com", ["a", "b", "c", "d", "e"])
        patch.setitem(team.messages, "b@example.com", ["shared", "new"])
        old, new = "gmail:b:private", "gmail:b:new"
        assert listed() == (known.keys() - {old}) | {new}
        assert grants() == {
            r: () if r.startswith("gmail:a:") or r == old else v for r, v in expected.items()
        }
        reader = source()
        changes = [r for b in reader.content(None) for r in b.changes.to_pylist()]
        assert reader._unread_counts() == {"document_limit": 1}
        assert {(r["op"], r["root_id"]) for r in changes} == {("delete", old), ("upsert", new)}
    assert {u.id for b in source().members(None) for u in b.users} == {
        f"gmail:docs:{u}" for u in "abc"
    }
    members.pop(0)
    for invalid in (
        {"partial": True},
        {"nextPageToken": TOKEN},
        {"members": [members[0] | {"email": "bad"}]},
        {"members": members * 501},
    ):
        team.tail = invalid
        for kind in ("content", "reconcile", "permissions", "members"):
            with pytest.raises(ValueError, match="gmail_group"):
                next(source().run(kind, None))
    team.tail = {}
    team.failure = "b@example.com"
    retained = {r for r in known if not r.startswith("gmail:a:")}
    assert listed() == retained
    assert grants() == {r: v if r.startswith("gmail:c:") else () for r, v in expected.items()}
    known["gmail:c:shared"] = "previous"
    # An old revision cannot prove that the copy contains only the body.
    assert not grants()["gmail:c:shared"]
    changes = [r for b in source().content(cursor) for r in b.changes.to_pylist()]
    assert {r["root_id"] for r in changes if r["op"] == "delete"} == known.keys() - retained
    [updated] = [r for r in changes if r["op"] == "upsert"]
    assert updated["root_id"] == "gmail:c:shared"
    known[updated["root_id"]] = updated["source_revision"]
    team.failure = None
    assert grants() == {r: v if r in retained else () for r, v in expected.items()}
    members[0]["status"] = "SUSPENDED"
    assert listed() == {r for r in known if r.startswith("gmail:c:")}
    team.directory = iter([members, members[:1]])
    with pytest.raises(ValueError, match="gmail_group_changed"):
        grants()
    members.clear()
    team.tail = {"members": None}
    with pytest.raises(ValueError, match="gmail_group_invalid"):
        listed()
    team.tail = {}
    assert not listed() and not any(grants().values())


def test_team_external_member(team):
    team.members.append({"type": "USER", "email": "external@example.net"})
    assert len(team.listed()) == 6


def test_team_malformed_message(team):
    team.damaged = True
    rows = [r for b in team.source().content(None) for r in b.changes.to_pylist()]
    assert [r["root_id"] for r in rows if r["sections"][0]["text"] == "\0"] == ["gmail:a:shared"]
    assert len(rows) == 6 and rows[1]["root_id"] == "gmail:a:private"


@pytest.mark.parametrize("failure", [404, "response_limit"])
@pytest.mark.parametrize(("full", "omit_once"), [(False, False), (True, False), (True, True)])
def test_team_message_failure(team, monkeypatch, failure, full, omit_once):
    team.members[:] = team.members[1:2]
    team.messages["b@example.com"] = ["first", "lost", "last"]
    team.plain.add("first")
    team.scope["include_attachments"] = True
    with monkeypatch.context() as patch:
        if full:
            # Publish body-only copies while the encoded attachments exceed the limit.
            patch.setattr(_http, "MAX_RESPONSE", 4096)
            team.copies = 250
        [initial] = team.source().content(None)
    team.known.update((r["root_id"], r["source_revision"]) for r in initial.changes.to_pylist())
    # A full refresh can now add the files. A normal sync drops them instead.
    team.scope["include_attachments"] = full
    team.messages["b@example.com"].append("new")
    if failure == 404:
        team.refused = "lost"
    else:
        team.oversized = "lost"
    [batch] = team.source(full=full).content(initial.cursor)
    rows = {r["root_id"]: r for r in batch.changes.to_pylist()}
    assert {"gmail:b:last", "gmail:b:new"} <= rows.keys()
    assert len(rows["gmail:b:last"]["sections"]) == 1 + full
    if failure == 404:
        assert "gmail:b:lost" not in rows
    else:
        assert rows["gmail:b:lost"]["sections"][0]["text"] == "\0"
    # Quarantine leaves the previously published revision in place.
    for root in ("gmail:b:last", "gmail:b:new"):
        team.known[root] = rows[root]["source_revision"]
    assert {root for root, readers in team.grants().items() if not readers} == {"gmail:b:lost"}
    cursor = batch.cursor
    if omit_once:
        # Only the first walk misses lost. The second still lists it for retry.
        team.message_pages = iter([["last", "new"]])
        cursor = team.sync(cursor)
    team.refused = team.oversized = None
    cursor = team.sync(cursor)
    if full:
        assert team.known["gmail:b:lost"].startswith("files:")
    reads = [p.split("/messages/")[1] for _, p in team.calls if "/messages/" in p]
    assert reads == (["lost", "lost/attachments/file", "lost"] if full else ["lost"])
    assert all(team.grants().values())
    team.sync(cursor)
    assert not any("/messages/" in p for _, p in team.calls)


@pytest.mark.parametrize("failure", [403, 404, "refresh", "full"])
def test_team_attachments(team, monkeypatch, failure):
    if failure == "full":
        [plain] = team.source().content(None)
    team.scope["include_attachments"] = True
    [initial] = team.source().content(None)
    for row in initial.changes.to_pylist():
        uid = row["root_id"].split(":")[1]
        assert row["sections"][1]["text"].endswith(f"{uid}@example.com")
        team.known[row["root_id"]] = row["source_revision"]
    if isinstance(failure, int):
        assert all(team.grants().values())
        # Deny content, then deny only one of the two permissions passes.
        team.downloads = iter([403, 403, 200] if failure == 403 else [404, 200, 404])
        assert not list(team.source().content(initial.cursor))
        [batch] = team.source(full=True).content(initial.cursor)
        [bad] = batch.changes.to_pylist()
        assert bad["root_id"] == "gmail:a:shared" and bad["sections"][0]["text"] == "\0"
        assert [r for r, readers in team.grants().items() if not readers] == ["gmail:a:shared"]
        assert all(team.grants().values())
        return

    team.scope["include_attachments"] = False
    monkeypatch.setattr(_http, "MAX_PAGES", 9)
    cursor = plain.cursor if failure == "full" else initial.cursor
    refreshed = set()
    for i in range(10):
        source = team.source(full=i == 0 and failure == "full")
        for batch in source.content(cursor):
            cursor = batch.cursor
            for row in batch.changes.to_pylist():
                assert len(row["sections"]) == 1
                refreshed.add(row["root_id"])
                team.known[row["root_id"]] = row["source_revision"]
        if refreshed == team.known.keys():
            break
    assert refreshed == team.known.keys()


@pytest.mark.parametrize("failure", [403, 404, "quota"])
def test_team_refresh_retry(team, monkeypatch, failure):
    quota = failure == "quota"
    if quota:
        team.messages["b@example.com"] = ["shared", "private", "third", "fourth", "fifth"]
    team.scope["include_attachments"] = not quota
    cursor = team.sync(None)
    team.scope["include_attachments"] = False
    with monkeypatch.context() as patch:
        if failure == 403:
            team.failure = "b@example.com"
            # Run out of budget in the next mailbox after the failed profile.
            patch.setattr(_http, "MAX_PAGES", 16)
        elif quota:
            team.quota = "b@example.com"
        else:
            team.refused = "shared"
            team.failure = "c@example.com"
        cursor = team.sync(cursor, full=quota)
    team.failure = team.refused = team.quota = None
    if quota:
        team.messages["b@example.com"].insert(0, "new")
        # Spend the last request on a new arrival before the saved message.
        with monkeypatch.context() as patch:
            patch.setattr(_http, "MAX_PAGES", 9)
            cursor = team.sync(cursor)
        assert "gmail:b:new" in team.known
        team.messages["a@example.com"] = ["new", "shared", "private"]
    else:
        grants = team.grants()
        assert grants["gmail:a:shared"] and not grants["gmail:b:shared"]
    team.sync(cursor)
    earlier = [
        p.split("/")[-1] for u, p in team.calls if u == "a@example.com" and "/messages/" in p
    ]
    assert earlier == (["new"] if quota else [])
    reads = [
        path.split("/")[-1]
        for user, path in team.calls
        if user == "b@example.com" and "/messages/" in path
    ]
    if quota:
        assert reads == ["third", "fourth", "fifth"]
    else:
        assert reads == (["shared"] if failure == 404 else ["shared", "private"])
    assert all(team.grants().values())


def test_team_persistent_failure(team):
    team.scope["include_attachments"] = True
    cursor = team.sync(None)
    team.failure = "b@example.com"
    team.scope["include_attachments"] = False
    cursor = team.sync(cursor)
    team.join("0")
    for uid in "ac":
        team.messages[f"{uid}@example.com"] = ["new", "shared", "private"]
    cursor = team.sync(cursor)
    assert {"gmail:a:new", "gmail:c:new", "gmail:0:shared", "gmail:0:private"} <= team.known.keys()
    team.failure = None
    assert not team.grants()["gmail:b:shared"]
    team.sync(cursor)
    assert all(team.grants().values())


def test_team_enable_attachments_during_failure(team):
    team.plain.add("private")
    team.scope["include_attachments"] = False
    cursor = team.sync(None)
    assert all(team.grants().values())
    team.scope["include_attachments"] = True
    team.failure = "b@example.com"
    assert not any(team.grants().values())
    cursor = team.sync(cursor)
    expected = {root for root in team.known if not root.startswith("gmail:b:")}
    assert {root for root, readers in team.grants().items() if readers} == expected
    team.failure = None
    team.sync(cursor)
    assert all(team.grants().values())
    team.scope["include_attachments"] = False
    assert all(
        bool(readers) == root.endswith(":private") for root, readers in team.grants().items()
    )


def test_team_attachment_limit(team, monkeypatch):
    team.scope["include_attachments"] = True
    team.copies = 100
    cursor = None
    for limit, sections in [(1024, 1), (8192, 2), (1024, 1)]:
        monkeypatch.setattr(
            testkit, "DEFAULT_LIMITS", replace(testkit.DEFAULT_LIMITS, document_max_bytes=limit)
        )
        [batch] = team.source().content(cursor)
        cursor = batch.cursor
        rows = batch.changes.to_pylist()
        assert len(rows) == 6 and all(len(r["sections"]) == sections for r in rows)
        team.known.update((r["root_id"], r["source_revision"]) for r in rows)
        assert all(team.grants().values())
        team.sync(cursor)
        assert not any("/messages/" in path for _, path in team.calls)


@pytest.mark.parametrize("failure", ["wrong size", "response_invalid", "response_limit"])
def test_team_attachment_retry(team, monkeypatch, failure):
    team.scope["include_attachments"] = True
    oversized = failure == "response_limit"
    if oversized:
        # The file fits before base64 encoding, but its JSON response does not.
        monkeypatch.setattr(_http, "MAX_RESPONSE", 4096)
        team.copies = 250
    else:
        team.downloads = iter([failure])
    [batch] = team.source().content(None)
    rows = batch.changes.to_pylist()
    assert [s["text"] for s in rows[0]["sections"]] == ["(No subject)\n\nPřehled 東京"]
    team.known.update((r["root_id"], r["source_revision"]) for r in rows)
    marker = f"body:files:{testkit.DEFAULT_LIMITS.document_max_bytes}:"
    assert team.known["gmail:a:shared"].startswith(marker) == oversized
    assert bool(team.grants()["gmail:a:shared"]) == oversized
    cursor = batch.cursor
    if not oversized:
        cursor = team.sync(cursor)
        assert all(team.grants().values())
    team.sync(cursor)
    assert not any("/messages/" in path for _, path in team.calls)


@pytest.mark.parametrize("failure", [404, "response_limit"])
def test_team_full_message_retry(team, monkeypatch, failure):
    team.members.pop(0)
    team.scope["include_attachments"] = False
    team.messages["b@example.com"] = ["first", "lost"]
    initial = cursor = team.sync(None)
    if failure == 404:
        team.refused = "lost"
    else:
        team.oversized = "lost"
    tail = [f"m{i}" for i in range(10)]
    team.messages["b@example.com"].extend(tail)
    team.messages["c@example.com"] = ["shared", "private", "other"]
    reads = []
    with monkeypatch.context() as patch:
        # Directory and mailbox lists leave room for only part of the tail.
        patch.setattr(_http, "MAX_PAGES", 16)
        for i in range(3):
            cursor = team.sync(cursor, full=i == 0)
            reads.extend(p.split("/")[-1] for _, p in team.calls if "/messages/m" in p)
    assert reads == tail
    assert team.grants()["gmail:c:other"]
    cursor = team.sync(cursor)
    assert [p.split("/")[-1] for _, p in team.calls if "/messages/" in p] == ["lost"]
    team.messages["b@example.com"].remove("lost")
    [batch] = team.source().content(cursor)
    assert [r["root_id"] for r in batch.changes.to_pylist()] == ["gmail:b:lost"]
    assert batch.cursor == initial


@pytest.mark.parametrize("cut", ["denied", "quota", "budget"])
def test_team_full_checkpoints(team, monkeypatch, cut):
    team.scope["include_attachments"] = False
    ids = [str(i) for i in range(130)]
    team.messages["c@example.com"] = ids
    if cut == "budget":
        # A list of individual checkpoints for the untouched tail exceeds 16 KiB.
        for i in range(130):
            team.join(f"z{i}")
            team.members[-1]["id"] = f"z{i:0127}"
    cursor = team.sync(None)
    team.failure = "b@example.com"
    with monkeypatch.context() as patch:
        if cut == "budget":
            # Directory (4), first mailbox (6), failed profile (1), last list (4).
            patch.setattr(_http, "MAX_PAGES", 115)
        else:
            team.quota = "c@example.com"
            team.quota_limit = 0 if cut == "denied" else 100
        cursor = team.sync(cursor, full=True)
    team.quota = None
    if cut == "denied":
        team.failure = None
    cursor = team.sync(cursor)
    reads = [(u, p.split("/")[-1]) for u, p in team.calls if "/messages/" in p]
    if cut == "budget":
        assert sum(u.startswith("z") for u, _ in reads) == 260
    assert [i for u, i in reads if u == "c@example.com"] == (ids if cut == "denied" else ids[100:])
    assert not any(u == "a@example.com" for u, _ in reads)
    if cut == "denied":
        assert [i for u, i in reads if u == "b@example.com"] == ["shared", "private"]
    else:
        team.failure = None
        cursor = team.sync(cursor)
        assert [u for u, path in team.calls if "/messages/" in path] == ["b@example.com"] * 2
    team.sync(cursor)
    assert not any("/messages/" in path for _, path in team.calls)


@pytest.mark.parametrize("full", [False, True])
def test_team_plain_mail_quota_recovery(team, full):
    team.scope["include_attachments"] = True
    team.failure = "b@example.com"
    team.quota = "c@example.com"
    team.quota_limit = 100
    ids = [str(i) for i in range(130)]
    team.messages[team.quota] = ids
    team.plain.update(ids)

    def reads():
        return [(user, path.split("/")[-1]) for user, path in team.calls if "/messages/" in path]

    cursor = team.sync(None, full=full)
    assert len(team.known) == 102
    cursor = team.sync(cursor)
    assert reads() == [(team.quota, i) for i in ids[100:]]
    team.failure = team.quota = None
    cursor = team.sync(cursor)
    assert {user for user, _ in reads()} == {"b@example.com"}
    assert len(team.known) == 134
    cursor = team.sync(cursor)
    assert not reads()
    team.sync(cursor, full=True)
    assert [i for user, i in reads() if user == "c@example.com"] == ids


@pytest.mark.parametrize("attachments", [False, True])
def test_team_quota_after_failure(team, monkeypatch, attachments):
    team.scope["include_attachments"] = attachments
    team.join("d")
    team.failure = "b@example.com"
    team.quota = "c@example.com"
    ids = ["one", "two", "three", "four", "five"]
    for uid in "cd":
        team.messages[f"{uid}@example.com"] = ids
    # Two messages per run, including each download and parent recheck.
    budget = 19 if attachments else 15
    monkeypatch.setattr(_http, "MAX_PAGES", budget)
    cursor = None
    for _ in range(6):
        cursor = team.sync(cursor)
        assert len(team.calls) <= budget
    assert {f"gmail:{uid}:{i}" for uid in "cd" for i in ids} <= team.known.keys()


def test_team_configuration():
    from file_scans import scan

    key = {"service_account": {"env": "FYRR_KEY"}}
    scope = {"group": "team@example.com", "admin": ACCOUNT, "label_id": LABEL}
    scan("gmail", key, scope, {}, readers=())
    fields = Scope.json_schema()["properties"]
    for field in ("group", "admin"):
        pattern = fields[field]["pattern"]
        assert re.fullmatch(pattern, "a.b+c@sub-domain.example.com")
        for invalid in ("team@example", "a@b", "admin@-example.org", "a@example-.org", "a..b@c.d"):
            assert not re.fullmatch(pattern, invalid)
    for bad in (
        {"account": ACCOUNT},
        {"admin": "bad"},
        {"group": ""},
        {"since_days": 0},
        {"since_days": 366},
    ):
        with pytest.raises(ConfigError):
            scan("gmail", key, scope | bad, {}, readers=())
    token = {"access_token": {"env": "FYRR_TOKEN"}}
    with pytest.raises(ConfigError, match="sync"):
        scan("gmail", key, scope, {})
    for settings in (token, key | {"profiles": [{"user_id": "reader", **token}]}):
        with pytest.raises(ConfigError, match="service_account"):
            scan("gmail", settings, scope, {}, readers=())


if __name__ == "__main__":
    # Serve the same label to scripts/diff-vs-main.
    import sys

    server, responses, _ = _label()
    responses["messages/ca11"]["payload"] = _updated()
    with server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
