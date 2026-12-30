"""IMAPS through the installed provider, a TLS server and Arrow."""

import ssl
from base64 import b64encode
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from email import policy
from email.message import EmailMessage
from http.server import BaseHTTPRequestHandler
from io import BytesIO
from ipaddress import ip_address
from itertools import product

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from documents import pdf, word
from fake_http import Serving
from mail_parts import bodies, check_repair, wire_headers

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.imap.config import Scope
from fyrr_connectors.validate import MAX_CURSOR_BYTES, check_cursor


@pytest.fixture(scope="module")
def tls(tmp_path_factory):
    return _tls(tmp_path_factory.mktemp("imap") / "peer.pem")


def _tls(path):
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "localhost")])
    now = datetime.now(UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(hours=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ip_address("127.0.0.1"))]), False
        )
        .sign(key, hashes.SHA256())
    )
    pem = serialization.Encoding.PEM
    path.write_bytes(cert.public_bytes(pem))
    private = path.with_suffix(".key")
    private.write_bytes(
        key.private_bytes(pem, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(path, private)
    return context, str(path)


def _literal(before, raw, after=b"", seq=1):
    body = b"BODY[]<0> {%d}\r\n" % len(raw) + raw
    stamp = b'INTERNALDATE " 1-Jan-2024 05:30:00 +0530"'
    if before:
        before += stamp + b" "
    else:
        after += b" " + stamp
    return b"* %d FETCH (" % seq + before + body + after + b")\r\n"


def _fetch(uid):
    return b"UID FETCH %d (UID FLAGS INTERNALDATE BODY.PEEK[]<0.16777217>)" % uid


FETCH_FLAGS = b"UID FETCH 1:* (UID FLAGS)"


def _mailbox(context, commands=None):
    message = EmailMessage(policy=policy.SMTP)
    message["Subject"] = "Přehled"
    alternative = EmailMessage()
    alternative.set_content("<p>other</p>", subtype="html")
    alternative.add_alternative("a < b & 東京 🦊")
    message.add_attachment("secret", filename="private.txt", disposition="inline")
    message.add_attachment("private")
    forwarded = EmailMessage()
    forwarded.set_content("hidden")
    message.add_attachment(forwarded, disposition="inline")
    message.attach(alternative)
    html = b"Content-Type: text/html\r\n\r\n<p>B &amp; C</p><script>hidden</script>"
    responses = {
        b"CAPABILITY": b"* CAPABILITY IMAP4rev1\r\n",
        b'EXAMINE "Ops Team"': b"* 4 EXISTS\r\n* OK [UIDVALIDITY 13] epoch\r\n",
        b"UID SEARCH ALL": b"* SEARCH 7 9 10 11\r\n",
        FETCH_FLAGS: (
            b"* 1 FETCH (UID 7 FLAGS ())\r\n* 2 FETCH (FLAGS (\\Seen) UID 9)\r\n"
            b"* 3 FETCH (UID 10 FLAGS (\\Draft))\r\n* 4 FETCH (UID 11 FLAGS (\\Deleted))\r\n"
        ),
        _fetch(7): _literal(b"UID 7 FLAGS () ", message.as_bytes()),
        _fetch(9): _literal(b"", html, b" FLAGS (\\Seen) UID 9", 2),
        _fetch(10): _literal(b"UID 10 FLAGS (\\Draft) ", html, seq=3),
        _fetch(11): _literal(b"UID 11 FLAGS (\\Deleted) ", html, seq=4),
        b"NOOP": b"",
        **{b"UID SEARCH UID %d" % uid: b"* SEARCH %d\r\n" % uid for uid in (7, 9, 11)},
        b"LOGOUT": b"* BYE closing\r\n",
    }

    primary = b'LOGIN ops "test-token"'
    views = {primary: responses}

    class Handler(BaseHTTPRequestHandler):
        disable_nagle_algorithm = True

        def setup(self):
            self.request = context.wrap_socket(
                self.request, server_side=True, do_handshake_on_connect=False
            )
            super().setup()

        def handle(self):
            try:
                self.connection.do_handshake()
            except ssl.SSLError:
                return
            self.wfile.write(b"* OK IMAP ready\r\n")
            view = {key: responses[key] for key in (b"CAPABILITY", b"LOGOUT")}
            while line := self.rfile.readline():
                tag, _, command = line.rstrip().partition(b" ")
                if commands is not None:
                    commands.append(command if not command.startswith(b"LOGIN ") else b"LOGIN")
                if command in views:
                    account = view = views[command]
                    self.wfile.write(tag + b" OK logged in\r\n")
                    continue
                if command.startswith(b"EXAMINE "):
                    view = account
                    if isinstance(account.get(command), dict):
                        view = account[command]
                if view.get(command) in (b"[AUTHENTICATIONFAILED]", b"[LIMIT]"):
                    self.wfile.write(tag + b" NO " + view[command] + b" refused\r\n")
                    continue
                if view.get(command) is None:
                    self.wfile.write(tag + b" NO test-token\r\n")
                    continue
                self.wfile.write(view[command] + tag + b" OK done\r\n")
                if command == b"NOOP" and view[command]:
                    view = {**view, b"UID SEARCH UID 9": b"* SEARCH\r\n"}
                if command == b"LOGOUT" or b"{16777218}" in view[command]:
                    return

    return Serving(Handler), views, responses


@pytest.fixture
def commands():
    return []


@pytest.fixture
def mailbox(monkeypatch, tls, commands):
    context, ca = tls
    monkeypatch.setenv("SSL_CERT_FILE", ca)
    monkeypatch.setenv("FYRR_IMAP_PASSWORD", "test-token")
    server, views, responses = _mailbox(context, commands)
    with server:
        port = int(server.endpoint.rsplit(":", 1)[1])

        settings = {
            "host": "127.0.0.1",
            "port": port,
            "username": "ops",
            "password": {"env": "FYRR_IMAP_PASSWORD"},
        }
        yield settings, views, responses


SCOPE = {"mailbox": "Ops Team"}


def _part(kind, value):
    message = EmailMessage(policy=policy.SMTP)
    message.set_type(kind)
    message.set_param("charset", "utf-8")
    message.set_payload(value.encode())
    return message


def _multipart(kind, *parts):
    message = EmailMessage(policy=policy.SMTP)
    message.set_type(f"multipart/{kind}")
    for part in parts:
        message.attach(part)
    return message


def test_message_body(mailbox):
    settings, _, responses = mailbox
    for raw, body, expected in wire_headers():
        fields = "".join(f"{name}: {value}\r\n" for name, value in raw)
        raw_body = _part("text/plain", body).as_bytes()
        responses[_fetch(7)] = _literal(b"UID 7 FLAGS () ", fields.encode() + raw_body)
        content = testkit.run_sync("imap", "content", settings=settings, scope=SCOPE)
        first, _ = content.documents[0]["body"]["changes"]
        assert first["sections"] == [
            {"text": "(No subject)" + ("\n\n" + expected if expected else "")}
        ]
        assert first["metadata"]["updated_at"] == "2024-01-01T00:00:00Z"
    raw = b"To: Jos\xe9 <jose@x.org>, Hana <hana@x.org>\r\n\r\nBody"
    responses[_fetch(7)] = _literal(b"UID 7 FLAGS () ", raw)
    content = testkit.run_sync("imap", "content", settings=settings, scope=SCOPE)
    first, _ = content.documents[0]["body"]["changes"]
    assert first["sections"] == [{"text": "(No subject)\n\nTo: Hana <hana@x.org>\n\nBody"}]

    # The container, the text and the attachments total 4,096 parts.
    raw = b"Content-Type: multipart/mixed; boundary=x\r\n\r\n--x\r\n\r\nBody\r\n"
    raw += b"--x\r\nContent-Disposition: attachment\r\n\r\nfile\r\n" * 4094 + b"--x--\r\n"
    responses[_fetch(7)] = _literal(b"UID 7 FLAGS () ", raw)
    content = testkit.run_sync("imap", "content", settings=settings, scope=SCOPE)
    first, _ = content.documents[0]["body"]["changes"]
    assert first["sections"] == [{"text": "(No subject)\n\nBody"}]

    damaged = _part("text/html", "broken")
    damaged.set_payload(b"\xff")
    for message, expected in bodies(_part, _multipart, damaged):
        message["Subject"] = "Update"
        responses[_fetch(7)] = _literal(b"UID 7 FLAGS () ", message.as_bytes())
        content = testkit.run_sync("imap", "content", settings=settings, scope=SCOPE)
        first, _ = content.documents[0]["body"]["changes"]
        assert first["sections"] == [{"text": "Update" + ("\n\n" + expected if expected else "")}]


def _attached(*files):
    message = _multipart("mixed", _part("text/plain", "Body"))
    for name, data in files:
        message.add_attachment(data, maintype="application", subtype="octet-stream", filename=name)
    return message


_WORD = "=?UTF-8?B?" + b64encode("Přehled smlouvy.docx".encode()).decode() + "?="
_EXTENDED = "filename*=UTF-8''P%C5%99ehled%20smlouvy.docx"


@pytest.mark.parametrize(
    ("params", "filename", "encoding", "expected"),
    [
        (f'; name="{_WORD}"', f'filename="{_WORD}"', "base64", "Přehled smlouvy.docx"),
        (f'; name="{_WORD}"', _EXTENDED, "base64", "Přehled smlouvy.docx"),
        ("", f'filename="Prehled.docx"; {_EXTENDED}', "base64", "Prehled.docx"),
        ("", 'filename="Přehled smlouvy.docx"', "base64", "Přehled smlouvy.docx"),
        ("", 'filename="file.docx"', "BASE64 ", "file.docx"),
    ],
    ids=["quoted", "extended", "fallback", "utf8", "trailing-space"],
)
def test_attachment_headers(mailbox, params, filename, encoding, expected):
    settings, _, responses = mailbox
    raw = (
        (
            "Content-Type: multipart/mixed; boundary=x\r\n\r\n--x\r\n\r\nBody\r\n--x\r\n"
            f"Content-Type: application/octet-stream{params}\r\n"
            f"Content-Disposition: attachment; {filename}\r\n"
            f"Content-Transfer-Encoding: {encoding}\r\n\r\n"
        ).encode()
        + b64encode(word("Clause"))
        + b"\r\n--x--\r\n"
    )
    responses[_fetch(7)] = _literal(b"UID 7 FLAGS () ", raw)
    result = testkit.run_sync(
        "imap", "content", settings=settings, scope={**SCOPE, "include_attachments": True}
    )
    row, _ = result.documents[0]["body"]["changes"]
    assert row["sections"][-1]["text"] == f"Attachment 2 · {expected}\nClause"


def test_attachments(mailbox, commands):
    from pypdf import PdfWriter

    settings, _, responses = mailbox
    expected = []

    def sync(message, scope, limit=8 << 20):
        commands.clear()
        raw = message if isinstance(message, bytes) else message.as_bytes()
        responses[_fetch(7)] = _literal(b"UID 7 FLAGS () ", raw)
        result = testkit.run_sync(
            "imap",
            "content",
            settings=settings,
            scope=scope,
            limits=replace(testkit.DEFAULT_LIMITS, document_max_bytes=limit),
        )
        if not expected:
            assert [c for c in commands if c.startswith(b"UID")] == [
                b"UID SEARCH ALL",
                *map(_fetch, (7, 9, 10, 11)),
            ]
            expected.extend(commands)
        assert commands == expected
        first, _ = result.documents[0]["body"]["changes"]
        return first

    encrypted = PdfWriter(clone_from=BytesIO(pdf()))
    encrypted.encrypt("test")
    buf = BytesIO()
    encrypted.write(buf)
    name = "Přehled 1.DOCX"
    message = _attached(
        ("bad.pdf", buf.getvalue()),
        ("broken.docx", b"bad"),
        ("unknown.zip", b"secret"),
        ("empty.txt", b""),
        ("bad.txt", b"secret"),
    )
    message.get_payload()[-1].set_payload("!!!!")
    nested = _attached((name, word("First")), (name, word("東京 secondonly")))
    message.attach(nested)
    message.add_attachment(pdf(), maintype="application", subtype="pdf", filename="ok.pdf")
    message.add_attachment("ninth", filename="over.txt")
    default = sync(message, SCOPE)
    assert default["sections"] == [{"text": "(No subject)\n\nBody"}]
    scope = {**SCOPE, "include_attachments": True}
    row = sync(message, scope)
    assert row["root_id"] == default["root_id"]
    assert row["metadata"] == default["metadata"]
    assert row["source_revision"] != default["source_revision"]
    assert row["sections"] == default["sections"] + [
        {
            "text": f"Attachment {path} · {filename}\n{text}",
            "location": {"kind": "attachment", "label": path, "index": 0},
        }
        for path, filename, text in (
            ("7.2", name, "First"),
            ("7.3", name, "東京 secondonly"),
            ("8", "ok.pdf", "Document number 42"),
        )
    ]
    wrapped = _attached()
    wrapped.attach(_multipart("encrypted", _attached(("cipher.txt", b"secret"))))
    wrapped.add_attachment(_attached(("forward.txt", b"secret")))
    external = _part("message/external-body", "Content-Type: text/plain\r\n\r\nsecret")
    external.set_param("access-type", "URL")
    external.set_param("URL", "https://example.invalid/file.txt")
    external.add_header("Content-Disposition", "attachment", filename="other.txt")
    wrapped.attach(external)
    broken = _part("multipart/mixed", "no boundary")
    broken.add_header("Content-Disposition", "attachment", filename="invalid.txt")
    wrapped.attach(broken)
    assert sync(wrapped, scope) == default

    damaged_body = (
        b"Content-Type: multipart/mixed; boundary=x\r\n\r\n--x\r\n"
        b"Content-Type: multipart/alternative; boundary=y\r\n\r\n--y\r\n\r\nBody\r\n--x--\r\n"
    )
    for selection in (SCOPE, scope):
        assert sync(damaged_body, selection)["sections"] == [{"text": "\0"}]

    text = "東京 " * 2340 + "secondonly"
    large = sync(_attached(("long.md", text.encode())), scope)
    _, first, last = large["sections"]
    header = "Attachment 2 · long.md\n"
    assert first["text"].startswith(header) and last["text"].startswith(header)
    assert first["text"][len(header) :] + last["text"][len(header) :] == text
    assert last["location"] == {"kind": "attachment", "label": "2", "index": 1}
    # Invalid data spends the decoded budget too. The body always gets priority.
    for data in (b"\xff" * 60, b"x" * 65, b"x" * 60):
        limited = _attached(("big.txt", data), ("end.md", b"second"))
        assert sync(limited, scope, 64) == default


def test_read_only_folder(mailbox, monkeypatch):
    settings, _, responses = mailbox
    port = settings["port"]

    def sync(kind):
        return testkit.run_sync("imap", kind, settings=settings, scope=SCOPE, readers=["grp:ops"])

    first, second = sync("content").documents[0]["body"]["changes"]
    roots = [f"imap:ops@127.0.0.1:{port}:Ops%20Team:13:{uid}" for uid in (7, 9)]
    assert [first["root_id"], second["root_id"]] == roots
    assert first["readers"] == second["readers"] == ["grp:ops"]
    assert first["metadata"] == {
        "source_type": "imap-message",
        "source_uri": f"imaps://127.0.0.1:{port}/Ops%20Team;UIDVALIDITY=13/;UID=7",
        "title": "Přehled",
        "updated_at": "2024-01-01T00:00:00Z",
        "labels": [],
    }
    assert first["sections"][0]["text"].strip() == "Přehled\n\na < b & 東京 🦊"
    assert second["sections"][0]["text"] == "(No subject)\n\nB & C"
    original = responses[_fetch(7)]
    for stamp, expected in (
        (b"1-Jan-2024 00:00:00 -0000", first),
        (b" 1-Jan-2024 00:00:00 -0000", first),
        (b"1-Jan-2024", None),
        (b" 1-Jan-2024 05:30:60 +0530", None),
        (b" 1-Jan-2024 05:30:00 +0060", None),
        (b" 1-Jan-2024 05:30:00 +0530 (IST)", None),
        (b" 1-Jan-0000 05:30:00 +0530", None),
        (b"31-Dec-9999 23:59:59 -0700", None),
    ):
        responses[_fetch(7)] = original.replace(b" 1-Jan-2024 05:30:00 +0530", stamp)
        row, following = sync("content").documents[0]["body"]["changes"]
        assert following == second
        if expected:
            assert row == expected
        else:
            assert row["root_id"] == roots[0] and row["sections"] == [{"text": "\0"}]
    listing = sync("reconcile").documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == roots
    responses[b'EXAMINE "Ops Team"'] = b"* 0 EXISTS\r\n* OK [UIDVALIDITY 14] epoch\r\n"
    responses[b"UID SEARCH ALL"] = b"* SEARCH\r\n"
    empty = sync("reconcile").documents[-1]["body"]
    assert empty["complete"] and not empty["root_ids"]

    with monkeypatch.context() as patch:
        patch.delenv("SSL_CERT_FILE")
        with pytest.raises(ValueError, match=r"^imap_read_failed$"):
            sync("content")
    for folder in ('bad"folder', "bad\\folder", "INBOX\r\nLOGOUT", ""):
        with pytest.raises(ConfigError):
            Scope.parse({"mailbox": folder})


def _scan(settings, scope, known, *, reader="grp:ops", permissions="fixed"):
    pages = iter([list(known.items())])
    return runtime.open_connector(
        dict(
            source_id="ops",
            provider="imap",
            settings=settings,
            scope=scope,
            permissions=permissions,
            readers=[reader] if permissions == "fixed" else [],
            limits=asdict(testkit.DEFAULT_LIMITS),
        ),
        revision_view=(
            lambda roots: {r: known[r] for r in roots if r in known},
            lambda: next(pages, []),
        ),
    )


def test_incremental(mailbox, commands):
    settings, _, responses = mailbox
    select = b'EXAMINE "Ops Team"'
    [first] = _scan(settings, SCOPE, {}).content(None)
    known = {row["root_id"]: row["source_revision"] for row in first.changes.to_pylist()}
    one, two = known

    def walk():
        commands.clear()
        rows = [
            r
            for b in _scan(settings, SCOPE, known).content(first.cursor)
            for r in b.changes.to_pylist()
        ]
        return [(r["op"], r["root_id"]) for r in rows], [c for c in commands if b"BODY" in c]

    assert walk() == ([], [])
    assert commands.count(select) == commands.count(FETCH_FLAGS) == 1
    # A corrupt proof invalidates the entire cursor, including its overflow marker.
    corrupt = first.cursor.replace(":all::", ":" + "/" * 20 + ":*:")
    [repaired] = _scan(settings, SCOPE, known).content(corrupt)
    commands.clear()
    assert not list(_scan(settings, SCOPE, known).content(repaired.cursor))
    assert not any(b"BODY" in c for c in commands)
    # Even with no pending upserts, a dropped connection saves the last
    # checked UID. Resume at the failed fetch without reading UID 7 again.
    original = responses[_fetch(9)]
    responses[_fetch(9)] = b"* BYE server closing\r\n"
    interrupted = _scan(settings, SCOPE, known).content(None)
    saved = next(interrupted)
    with pytest.raises(ValueError, match="imap_read_failed"):
        next(interrupted)
    responses[_fetch(9)] = original
    commands.clear()
    list(_scan(settings, SCOPE, known).content(saved.cursor))
    assert [c for c in commands if b"BODY" in c] == [_fetch(9)]
    flags = responses[FETCH_FLAGS]
    for damaged in (
        flags.split(b"* 4")[0],
        flags.split(b"* 4")[0] + FLAGS,
        flags + b"* 5 FETCH (UID 12)\r\n",
    ):
        responses[FETCH_FLAGS] = damaged
        with pytest.raises(ValueError, match=r"imap_(fetch|search)_invalid"):
            walk()
    responses[FETCH_FLAGS] = flags
    known[two] = "unknown"
    assert walk() == ([("upsert", two)], [_fetch(9)])
    responses[select] = responses[select].replace(b"13", b"14")
    assert walk() == (
        [("upsert", root.replace(":13:", ":14:")) for root in known]
        + [("delete", one), ("delete", two)],
        [_fetch(7), _fetch(9)],
    )
    responses[select] = b"* 1 EXISTS\r\n* OK [UIDVALIDITY 13] epoch\r\n"
    responses[FETCH_FLAGS] = b"* 1 FETCH (FLAGS (\\deleted) UID 9)\r\n"
    assert walk() == ([("delete", one), ("delete", two)], [])
    assert commands.count(FETCH_FLAGS) == 2


@pytest.mark.parametrize("scope", [SCOPE, {"mailboxes": ["Ops Team"]}])
def test_unsolicited_flags(mailbox, commands, scope):
    settings, _, responses = mailbox
    responses[b'LIST "" "*"'] = b'* LIST () "/" "Ops Team"\r\n'
    [first] = _scan(settings, scope, {}).content(None)
    known = {row["root_id"]: row["source_revision"] for row in first.changes.to_pylist()}
    commands.clear()
    responses[FETCH_FLAGS] = (
        b"* 2 FETCH (FLAGS (\\Seen))\r\n"
        + responses[FETCH_FLAGS]
        + b"* 2 FETCH (UID 9 FLAGS (\\Deleted))\r\n"
    )
    [batch] = _scan(settings, scope, known).content(first.cursor)
    [row] = batch.changes.to_pylist()
    assert row["op"] == "delete" and row["root_id"] == list(known)[1]
    assert commands.count(FETCH_FLAGS) == 2 and not any(b"BODY" in c for c in commands)


@pytest.mark.parametrize(
    "refusal", [b"[AUTHENTICATIONFAILED]", b"[LIMIT]", b"missing", b"non-ascii", b"disconnect"]
)
def test_profile_refusal(mailbox, monkeypatch, refusal):
    settings, views, responses = mailbox
    scope = SCOPE
    listing = b'LIST "" "*"'
    if refusal == b"missing":
        scope = {"mailboxes": ["Ops Team", "Projects/*"]}
        responses[listing] = b'* LIST () "/" "Ops Team"\r\n* LIST () "/" Projects/A\r\n'
        responses[b'EXAMINE "Projects/A"'] = responses[b'EXAMINE "Ops Team"']
    settings["profiles"] = []
    for user in ("alice", "bob"):
        env = "FYRR_IMAP_" + user.upper()
        monkeypatch.setenv(env, user)
        settings["profiles"].append({"user_id": user, "username": "ops", "password": {"env": env}})
        views[f'LOGIN ops "{user}"'.encode()] = responses
    bob = views[b'LOGIN ops "bob"'] = responses.copy()
    if refusal == b"missing":
        bob[listing] = b'* LIST () "/" "Ops Team"\r\n'
    elif refusal == b"non-ascii":
        monkeypatch.setenv("FYRR_IMAP_BOB", "heslo-ž")
    elif refusal == b"disconnect":
        bob[b'EXAMINE "Ops Team"'] = b"* BYE server closing\r\n"
    else:
        bob[b'EXAMINE "Ops Team"'] = refusal
    [first] = _scan(settings, scope, {}, permissions="sync").content(None)
    known = {row["root_id"]: row["source_revision"] for row in first.changes.to_pylist()}
    [grants] = _scan(settings, scope, known, permissions="sync").permissions(None)
    assert len(grants.documents) == len(known) > 0
    assert all(g.readers == ("usr:profile:ops:alice",) for g in grants.documents)
    [members] = _scan(settings, scope, known, permissions="sync").members(None)
    assert [u.id for u in members.users] == ["profile:ops:alice"]
    if refusal == b"missing":
        bob[listing] = None
        with pytest.raises(ValueError, match="imap_list_invalid"):
            next(_scan(settings, scope, known, permissions="sync").permissions(None))


@pytest.mark.parametrize("limited", [True, False], ids=["budget", "quarantine"])
def test_refresh(mailbox, monkeypatch, limited, commands):
    settings, _, responses = mailbox
    scope = {"mailboxes": ["Ops Team"]}
    responses[b'LIST "" "*"'] = b'* LIST () "/" "Ops Team"\r\n'
    if limited:
        for uid in range(12, 16):
            responses[FETCH_FLAGS] += b"* %d FETCH (UID %d FLAGS ())\r\n" % (uid - 7, uid)
            responses[_fetch(uid)] = _literal(b"UID %d FLAGS () " % uid, b"\r\nBody", seq=uid - 7)
        responses[b'EXAMINE "Ops Team"'] = b"* 8 EXISTS\r\n* OK [UIDVALIDITY 13] epoch\r\n"
    [first] = _scan(settings, scope, {}).content(None)
    known = {row["root_id"]: row["source_revision"] for row in first.changes.to_pylist()}
    cursor = first.cursor
    if limited:
        # Two complete lists fit, but only four bodies after the first list.
        monkeypatch.setattr("fyrr_connectors.imap.connector.MAX_REQUESTS", 8)
        responses[FETCH_FLAGS] = responses[FETCH_FLAGS].replace(
            b"UID 15 FLAGS ()", b"UID 15 FLAGS (\\Deleted)"
        )
    pending = set(known)
    for attempt, left in enumerate([2, 1, 0] if limited else [1, 0]):
        commands.clear()
        try:
            for batch in _scan(settings, scope, known, reader="grp:new").content(cursor):
                cursor = batch.cursor
                for row in batch.changes.to_pylist():
                    root = row["root_id"]
                    if row["op"] == "delete":
                        assert limited and root.endswith(":15")
                        del known[root]
                    else:
                        assert row["readers"] == ["grp:new"]
                        if not limited and not attempt and root == next(iter(known)):
                            continue  # Quarantine kept the previous revision.
                        known[root] = row["source_revision"]
                    pending.remove(root)
        except RuntimeError as error:
            assert limited and left and str(error) == "request_limit"
        assert len(pending) == left
        if not limited and attempt:
            assert [c for c in commands if b"BODY" in c] == [_fetch(7)]
    assert not list(_scan(settings, scope, known, reader="grp:new").content(cursor))


def test_unreadable_during_refresh(mailbox, monkeypatch, commands):
    settings, _, responses = mailbox
    scope = {"mailboxes": ["Ops Team", "Reports"]}
    responses[b'LIST "" "*"'] = b'* LIST () "/" "Ops Team"\r\n* LIST () "/" Reports\r\n'
    reports = responses.copy()
    reports[b'EXAMINE "Reports"'] = responses[b'EXAMINE "Ops Team"']
    responses[b'EXAMINE "Reports"'] = reports
    [first] = _scan(settings, scope, {}).content(None)
    known = {row["root_id"]: row["source_revision"] for row in first.changes.to_pylist()}
    cursor = first.cursor
    # The writer has no revision for a new, malformed message. The two
    # complete walks needed to delete an older message cost 12 requests.
    for uid in range(12, 19):
        responses[FETCH_FLAGS] += b"* %d FETCH (UID %d FLAGS ())\r\n" % (uid - 7, uid)
        body = b"\r\n\xff" if uid == 12 else b"\r\nBody"
        responses[_fetch(uid)] = _literal(b"UID %d FLAGS () " % uid, body, seq=uid - 7)
    responses[b'EXAMINE "Ops Team"'] = b"* 11 EXISTS\r\n* OK [UIDVALIDITY 13] epoch\r\n"
    reports[FETCH_FLAGS] = reports[FETCH_FLAGS].replace(
        b"UID 7 FLAGS ()", b"UID 7 FLAGS (\\Deleted)"
    )
    monkeypatch.setattr("fyrr_connectors.imap.connector.MAX_REQUESTS", 12)
    deleted = []
    for attempt in range(4):
        commands.clear()
        try:
            for batch in _scan(settings, scope, known, reader="grp:new").content(cursor):
                cursor = batch.cursor
                for row in batch.changes.to_pylist():
                    root = row["root_id"]
                    if row["op"] == "delete":
                        del known[root]
                        deleted.append(root)
                    elif row["sections"][0]["text"] != "\0":
                        known[root] = row["source_revision"]
        except RuntimeError as error:
            assert str(error) == "request_limit" and attempt < 2
        if attempt >= 2:
            assert not any(b"BODY" in c for c in commands)
    assert len(known) == 9
    assert len(deleted) == 1 and deleted[0].endswith(":Reports:13:7")


@pytest.mark.parametrize("switch", [False, True], ids=["refused", "scope-switch"])
def test_large_refresh(mailbox, monkeypatch, commands, switch):
    settings, _, responses = mailbox
    scope = {"mailboxes": ["Archive", "Ops Team", "Reports"]}
    listing = b'LIST "" "*"'
    folders = [
        b'* LIST () "/" Archive\r\n',
        b'* LIST () "/" "Ops Team"\r\n',
        b'* LIST () "/" Reports\r\n',
    ]
    responses[listing] = b"".join(folders)
    reports = responses.copy()
    reports[b'EXAMINE "Reports"'] = reports[b'EXAMINE "Ops Team"']
    responses[b'EXAMINE "Reports"'] = reports
    # The first run reaches the end of Ops Team, beyond the exact proof budget.
    monkeypatch.setattr("fyrr_connectors.imap.connector.MAX_REQUESTS", 811)
    monkeypatch.setattr("fyrr_connectors.imap.connector.MAX_ENTRIES", 900)
    responses[b'EXAMINE "Ops Team"'] = b"* 805 EXISTS\r\n* OK [UIDVALIDITY 13] epoch\r\n"
    responses[FETCH_FLAGS] = b""
    prefix = f"imap:ops@127.0.0.1:{settings['port']}:Ops%20Team:13:"
    old = "a" * 64
    known = {f"old:{i}": old for i in range(500 if switch else 1)}
    archive = prefix.replace("Ops%20Team", "Archive")
    known[archive + "7"] = known[archive + "9"] = old
    refused = set()
    for uid in range(1, 806):
        responses[FETCH_FLAGS] += b"* %d FETCH (UID %d FLAGS ())\r\n" % (uid, uid)
        responses[_fetch(uid)] = _literal(b"UID %d FLAGS () " % uid, b"\r\nBody", seq=uid)
        if not switch:
            if uid > 3:
                known[prefix + str(uid)] = old
            if uid <= 6:
                refused.add(prefix + str(uid))

    cursor = None
    for attempt in range(3):
        commands.clear()
        if attempt:
            responses[listing] = b"".join(reversed(folders))
        if attempt == 2:
            # Archive was inaccessible before the saved position. It still
            # needs the new readers when the server lets us back in.
            reports[b'EXAMINE "Archive"'] = reports[b'EXAMINE "Reports"']
            responses[b'EXAMINE "Archive"'] = reports
        try:
            for batch in _scan(settings, scope, known, reader="grp:new").content(cursor):
                cursor = batch.cursor
                assert len(cursor.encode()) <= MAX_CURSOR_BYTES
                for row in batch.changes.to_pylist():
                    root = row["root_id"]
                    if row["op"] == "delete":
                        del known[root]
                    elif root not in refused:
                        known[root] = row["source_revision"]
        except RuntimeError as error:
            assert not attempt and str(error) == "request_limit"
        bodies = [c for c in commands if b"BODY" in c]
        if attempt == 1:
            assert bodies == [_fetch(7), _fetch(9)]
            assert sum(":Reports:" in root for root in known) == 2
            assert not any(root.startswith("old:") for root in known)
        if attempt == 2:
            assert bodies[:2] == [_fetch(7), _fetch(9)]
            assert bodies[2:] == ([] if switch else [_fetch(1), _fetch(2), _fetch(3)])
    assert len(known) == (809 if switch else 806)
    assert {root for root, revision in known.items() if revision == old} == {
        prefix + str(uid) for uid in (() if switch else (4, 5, 6))
    }


def _refresh_mailbox(mailbox, monkeypatch, scope, earlier, count=6):
    settings, _, responses = mailbox
    monkeypatch.setattr("fyrr_connectors.imap.connector._MAX_PROOFS", 3)
    listing = b'LIST "" "*"'
    responses[listing] = b'* LIST (\\Trash) "/" Trash\r\n* LIST () "/" Z\r\n'
    select = b"* %d EXISTS\r\n* OK [UIDVALIDITY 13] epoch\r\n" % count
    responses[b'EXAMINE "Ops Team"'] = responses[b'EXAMINE "Z"'] = select
    for folder in earlier:
        responses[listing] += f'* LIST () "/" {folder}\r\n'.encode()
        responses[f'EXAMINE "{folder}"'.encode()] = select
    ids = range(5, 5 + count)
    responses[b"UID SEARCH ALL"] = b"* SEARCH " + b" ".join(str(i).encode() for i in ids) + b"\r\n"
    responses[FETCH_FLAGS] = b""
    for uid in ids:
        responses[FETCH_FLAGS] += b"* %d FETCH (UID %d FLAGS ())\r\n" % (uid - 4, uid)
        responses[_fetch(uid)] = _literal(b"UID %d FLAGS () " % uid, b"\r\nBody", seq=uid - 4)

    [first] = _scan(settings, scope, {}, reader="grp:old").content(None)
    known = {row["root_id"]: row["source_revision"] for row in first.changes.to_pylist()}
    pending = set(known)
    cursors = [first.cursor]

    def sync(*expected_deletes):
        deleted = set()
        before = len(cursors)
        for batch in _scan(settings, scope, known, reader="grp:new").content(cursors[-1]):
            check_cursor("cursor", batch.cursor)
            cursors.append(batch.cursor)
            for row in batch.changes.to_pylist():
                if row["op"] == "delete":
                    root = row["root_id"]
                    deleted.add(int(root.rsplit(":", 1)[1]))
                    pending.discard(root)
                    del known[root]
                    continue
                assert row["op"] == "upsert" and row["readers"] == ["grp:new"]
                pending.remove(row["root_id"])
                known[row["root_id"]] = row["source_revision"]
        assert deleted == set(expected_deletes)
        return len(cursors) - before

    return responses, pending, cursors, sync


@pytest.mark.parametrize("gap", ["unflagged", "relisted", "legacy", "overflow"])
def test_refresh_gaps(mailbox, monkeypatch, commands, gap):
    scope = SCOPE if gap == "legacy" else {"mailboxes": ["*"]}
    earlier = {"relisted": ["Archive"], "overflow": ["F1", "F2", "F3", "F4"]}.get(gap, [])
    responses, pending, _, sync = _refresh_mailbox(mailbox, monkeypatch, scope, earlier)
    listing = b'LIST "" "*"'
    original = responses.copy()
    if gap == "legacy":
        # The body fetch hides UID 5, but confirmation already sees it again.
        responses[_fetch(5)] = _literal(b"UID 5 FLAGS (\\Deleted) ", b"\r\nBody")
    elif gap == "unflagged":
        responses[FETCH_FLAGS] = responses[FETCH_FLAGS].replace(
            b"UID 5 FLAGS ()", b"UID 5 FLAGS (\\Deleted)"
        )
    elif gap == "relisted":
        responses[listing] = responses[listing].split(b'* LIST () "/" Archive')[0]
    else:
        for folder in earlier:
            responses[f'EXAMINE "{folder}"'.encode()] = None

    # Four bodies in Z fit after LIST and folder checks. Interrupt the
    # overflow case once more after all four earlier folders have returned.
    budgets = {"legacy": [], "overflow": [12, 13]}.get(gap, [8])
    for attempt in range(len(budgets) + 2):
        with monkeypatch.context() as patch:
            if attempt < len(budgets):
                patch.setattr("fyrr_connectors.imap.connector.MAX_REQUESTS", budgets[attempt])
            try:
                sync()
            except RuntimeError as error:
                assert attempt < len(budgets) and str(error) == "request_limit"
            else:
                assert attempt >= len(budgets)
        responses.update(original)
    assert not pending
    commands.clear()
    assert not sync()
    assert not any(b"BODY" in command for command in commands)


def test_expunges_during_retry(mailbox, monkeypatch, commands):
    responses, pending, _, sync = _refresh_mailbox(
        mailbox, monkeypatch, {"mailboxes": ["*"]}, ["Archive"], count=18
    )
    select = b'EXAMINE "Archive"'
    archive = responses.copy()
    responses[select] = None
    sync()  # The reader change reached Z. Archive still needs a full pass.
    responses[select] = archive
    monkeypatch.setattr("fyrr_connectors.imap.connector._MAX_PROOFS", 8)
    monkeypatch.setattr("fyrr_connectors.imap.connector.MAX_REQUESTS", 12)
    # Eight bodies fit before the next request fails. Expunge one UID
    # behind each saved position, but restore UID 6 after the first run.
    live = list(range(5, 23))
    for removed in (5, 7, 15):
        live.remove(removed)
        archive[select] = b"* %d EXISTS\r\n* OK [UIDVALIDITY 13] epoch\r\n" % len(live)
        archive[FETCH_FLAGS] = b"".join(
            b"* %d FETCH (UID %d FLAGS (%s))\r\n"
            % (seq, uid, b"\\Deleted" if removed == 5 and uid == 6 else b"")
            for seq, uid in enumerate(live, 1)
        )
        if removed != 15:
            with pytest.raises(RuntimeError, match="request_limit"):
                sync()
    sync(5, 7, 15)
    commands.clear()
    sync()
    assert not pending
    assert [c for c in commands if b"BODY" in c] == [_fetch(6)]
    commands.clear()
    assert not sync()
    assert not any(b"BODY" in c for c in commands)


@pytest.mark.parametrize("gap", ["folder", "unflagged", "legacy", "overflow"])
def test_interrupted_retry(mailbox, monkeypatch, commands, gap):
    scope = SCOPE if gap == "legacy" else {"mailboxes": ["*"]}
    earlier = {"folder": ["Archive", "F2"], "overflow": ["Archive", "F2", "F3"]}.get(gap, [])
    responses, pending, cursors, sync = _refresh_mailbox(mailbox, monkeypatch, scope, earlier)
    original = responses.copy()

    # Finish a refresh with folders to retry. The UID flags in the second
    # walk already show the messages hidden in the first walk.
    if earlier:
        for folder in earlier:
            responses[f'EXAMINE "{folder}"'.encode()] = None
    else:
        monkeypatch.setattr("fyrr_connectors.imap.connector._MAX_PROOFS", 4)
        for uid in (5, 6, 9):
            responses[_fetch(uid)] = _literal(
                b"UID %d FLAGS (\\Deleted) " % uid, b"\r\nBody", seq=uid - 4
            )
    sync()
    assert pending

    # Miss Archive or UID 5 again, then stop after advancing beyond it.
    responses.update(original)
    if earlier:
        responses[b'EXAMINE "Archive"'] = None
    else:
        responses[FETCH_FLAGS] = responses[FETCH_FLAGS].replace(
            b"UID 5 FLAGS ()", b"UID 5 FLAGS (\\Deleted)"
        )
    if gap == "legacy":
        responses[_fetch(9)] = b"* BYE server closing\r\n"
        with pytest.raises(ValueError, match="imap_read_failed"):
            sync()
    else:
        with monkeypatch.context() as patch:
            patch.setattr("fyrr_connectors.imap.connector.MAX_REQUESTS", 7 if earlier else 5)
            with pytest.raises(RuntimeError, match="request_limit"):
                sync()
    if gap == "overflow":
        # Three deferred folders plus one new gap cannot share three slots.
        assert ":*:" in cursors[-1]
    responses.update(original)
    commands.clear()
    sync()
    if not earlier:
        # The interrupted pass saved UID 6 even when the connection dropped.
        assert [c for c in commands if b"BODY" in c] == [_fetch(9)]
    sync()
    assert not pending
    commands.clear()
    assert not sync()
    assert not any(b"BODY" in command for command in commands)


def test_folders(mailbox, commands):
    settings, _, responses = mailbox
    scope = {"mailboxes": ["*"], "exclude": ["Private/*"]}
    select = responses[b'EXAMINE "Ops Team"']
    listing = b'LIST "" "*" RETURN (SPECIAL-USE)'
    responses[b"CAPABILITY"] = b"* CAPABILITY IMAP4rev1 SPECIAL-USE\r\n"
    responses[listing] = (
        b'* LIST () "/" "Ops Team"\r\n* LIST (\\Sent) "/" Sent\r\n'
        b'* LIST () "/" "Private/Notes"\r\n'
        b'* LIST () "/" "Other trash/HR/Salaries"\r\n'
        b'* LIST () "/" "Other Junk/2024"\r\n* LIST () "/" "Other Drafts/x"\r\n'
        b'* LIST () "." "Bin.mail"\r\n* LIST (\\Trash) "." Bin\r\n'
        + b"".join(
            b'* LIST (\\HasNoChildren \\%s) "/" "Other %s"\r\n' % (flag, flag)
            for flag in (
                b"trash",
                b"Junk",
                b"Drafts",
                b"All",
                b"Flagged",
                b"Important",
                b"Noselect",
            )
        )
    )
    responses[b'EXAMINE "Sent"'] = select
    [first] = _scan(settings, scope, {}).content(None)
    rows = first.changes.to_pylist()
    known = {row["root_id"]: row["source_revision"] for row in rows}
    assert [c for c in commands if c.startswith(b"EXAMINE")] == [
        b'EXAMINE "Ops Team"',
        b'EXAMINE "Sent"',
    ]
    assert len(known) == 4
    [legacy] = _scan(settings, SCOPE, {}).content(None)
    assert rows[:2] == legacy.changes.to_pylist()

    # An unread folder survives both walks while a sibling disappears and a new one arrives.
    responses[b'EXAMINE "Ops Team"'] = None
    original = responses[listing]
    responses[listing] = original.replace(b'(\\Sent) "/" Sent', b'() "/" Projects/A')
    responses[b'EXAMINE "Projects/A"'] = select
    # A folder missing only from the first LIST must not be deleted.
    pending = _scan(settings, scope, known).content(first.cursor)
    assert next(pending).changes.num_rows == 2
    new_listing = responses[listing]
    responses[listing] = original
    assert not list(pending)
    responses[listing] = new_listing
    commands.clear()
    source = _scan(settings, scope, known)
    changes = [r for batch in source.content(first.cursor) for r in batch.changes.to_pylist()]
    assert commands.count(listing) == 2
    assert source._unread_counts() == {"transient_failure": 1}
    assert [(r["op"], r["root_id"].rsplit(":", 3)[1]) for r in changes] == [
        ("upsert", "Projects%2FA"),
        ("upsert", "Projects%2FA"),
        ("delete", "Sent"),
        ("delete", "Sent"),
    ]
    assert [c for c in commands if b"BODY" in c] == [_fetch(7), _fetch(9)]
    [page] = _scan(settings, scope, known).listing(None)
    assert page.complete and set(page.root_ids) == {r["root_id"] for r in rows[:2] + changes[:2]}

    responses[b'EXAMINE "Ops Team"'] = select
    scope = {"mailboxes": ["Ops Team", "Projects/*"], "exclude": ["Ops Team"]}
    [page] = _scan(settings, scope, known).listing(None)
    assert page.root_ids == [r["root_id"] for r in changes[:2]]


def test_folder_selection(mailbox, commands):
    settings, _, responses = mailbox
    all_folders = {"mailboxes": ["*"]}
    for invalid in (
        {},
        {**SCOPE, **all_folders},
        {**SCOPE, "exclude": ["A"]},
        {"mailboxes": []},
        {**all_folders, "exclude": []},
        *(
            {**all_folders, key: [bad]}
            for key in ("mailboxes", "exclude")
            for bad in ("", "a\n", "a\x00", 'a"', "a\\", "[bad")
        ),
    ):
        with pytest.raises(ConfigError):
            Scope.parse(invalid)
        with pytest.raises(AssertionError):
            testkit.check_config(testkit.check_provider("imap"), settings, invalid)

    listing = b'LIST "" "*"'
    folders = b'* LIST () "/" "Ops Team"\r\n* LIST () "/" Private\r\n'
    for reply, selection, code in (
        (None, all_folders, "list_invalid"),
        (b"", all_folders, "list_invalid"),
        (folders + b"* LIST broken\r\n", all_folders, "list_invalid"),
        (folders, all_folders, "exclude_required"),
        (folders, {**all_folders, "exclude": ["*"]}, "selection_empty"),
        (folders, {**all_folders, "exclude": ["Missing*"]}, "selection_empty"),
        (folders, {"mailboxes": ["Ops Team", "Missing"]}, "selection_empty"),
        (folders, {"mailboxes": ["Ops Team", "Projects/*"]}, "selection_empty"),
    ):
        responses[listing] = reply
        with pytest.raises(ValueError, match=f"^imap_{code}$"):
            next(_scan(settings, selection, {"previous": "revision"}).content(None))
    assert not any(c.startswith(b"EXAMINE") for c in commands)
    safe = {**all_folders, "exclude": ["Private"]}
    [page] = _scan(settings, safe, {}).listing(None)
    assert len(page.root_ids) == 2


def _mixed_parts(disposition, count):
    part = b"--x\r\nContent-Disposition: " + disposition + b"\r\n\r\nhi\r\n"
    return b"Content-Type: multipart/mixed; boundary=x\r\n\r\n" + part * count + b"--x--\r\n"


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(b"broken header\r\n\r\nbody", id="strict"),
        pytest.param(b"Content-Transfer-Encoding: base64\r\n\r\n!!!!", id="base64"),
        pytest.param(b"Content-Type: text/plain; charset=unknown\r\n\r\nhi", id="charset"),
        pytest.param(b"Content-Type: text/plain" + b";" * 512 + b"\r\n\r\nhi", id="parameters"),
        pytest.param(b"Content-Type: text/plain" + b"(a)" * 256 + b";\r\n\r\nhi", id="comments"),
        pytest.param(_mixed_parts(b"inline" + b"(a);" * 128, 16), id="multipart-delimiters"),
        pytest.param(_mixed_parts(b"inline".ljust(128), 2048), id="multipart-bytes"),
        pytest.param(_mixed_parts(b"inline".ljust(4096, b"."), 4), id="multipart-lengths"),
        pytest.param(
            b"Content-Type: multipart/mixed; boundary=x\r\n\r\n"
            + b"--x\r\n\r\n" * 4096
            + b"--x--\r\n",
            id="multipart-count",
        ),
        pytest.param(
            b"Content-Type: multipart/mixed; boundary=x\r\n\r\n--x\r\n\r\nhi\r\n"
            b"--x\r\ncOntent-Disposition: inline" + b"\r\n\t;" * 300 + b"\r\n\r\ntext\r\n--x--\r\n",
            id="folded-disposition",
        ),
        pytest.param(
            b"Content-Transfer-Encoding: 8bit" + b"\r\n " * 1500 + b"\r\n\r\nhi",
            id="long-encoding",
        ),
        pytest.param(b"Subject: " + b"a" * 32769 + b"\r\n\r\nhi", id="long-subject"),
        pytest.param(b"\r\n\xff", id="eight-bit"),
        pytest.param(
            b"Content-Type: text/plain; charset=punycode\r\n\r\n" + b"9" * 22 + b"a", id="overflow"
        ),
        pytest.param(b"Content-Type: message/rfc822\r\n\r\n" * 16 + b"\r\nBody", id="nested"),
        pytest.param(b"Subject: =?unicode-escape?Q?=5Cud800?=\r\n\r\nhi", id="subject"),
        pytest.param(
            b"Content-Type: text/plain; charset=unicode-escape\r\n\r\n\\ud800", id="surrogate"
        ),
    ],
)
def test_malformed_message(mailbox, raw):
    settings, _, responses = mailbox
    responses[_fetch(7)] = _literal(b"UID 7 FLAGS () ", raw)
    content = testkit.run_sync("imap", "content", settings=settings, scope=SCOPE)
    first, second = content.documents[0]["body"]["changes"]
    assert first["root_id"] == f"imap:ops@127.0.0.1:{settings['port']}:Ops%20Team:13:7"
    assert first["sections"] == [{"text": "\0"}]
    assert second["sections"] == [{"text": "(No subject)\n\nB & C"}]
    reconcile = testkit.run_sync("imap", "reconcile", settings=settings, scope=SCOPE)
    listing = reconcile.documents[-1]["body"]
    assert listing["complete"] and listing["root_ids"] == [first["root_id"], second["root_id"]]


@pytest.mark.parametrize(
    ("command", "response", "error"),
    [
        (b'EXAMINE "Ops Team"', b"* 4 EXISTS\r\n", "mailbox_invalid"),
        (b'EXAMINE "Ops Team"', b"* 4 EXISTS\r\n* OK [UIDVALIDITY 0] epoch\r\n", "mailbox_invalid"),
        (
            b'EXAMINE "Ops Team"',
            b"* 4 EXISTS\r\n* OK [UIDVALIDITY 13] epoch\r\n* OK [UIDNOTSTICKY] volatile\r\n",
            "mailbox_invalid",
        ),
        (
            b"UID SEARCH ALL",
            b"* SEARCH 7 9 10 11\r\n* OK [UIDVALIDITY 14] reset\r\n",
            "mailbox_changed",
        ),
        (b"UID SEARCH ALL", b"* SEARCH 7 9 10 11\r\n* NO [ALERT] incomplete\r\n", "read_failed"),
        (b"UID SEARCH ALL", b"* SEARCH 7 9 10\r\n", "search_invalid"),
        (b"UID SEARCH ALL", b"* 5 EXISTS\r\n* SEARCH 7 9 10\r\n", "search_invalid"),
        (b"UID SEARCH ALL", b"* SEARCH 7 9 9 11\r\n", "search_invalid"),
        (_fetch(7), b"", "fetch_invalid"),
        (
            _fetch(7),
            _literal(b"UID 70 FLAGS () ", b"x"),
            "fetch_invalid",
        ),
        (
            _fetch(7),
            b"* 1 FETCH (BODY[]<0> {16777218}\r\n",
            "literal_limit",
        ),
    ],
)
def test_incomplete_listing(mailbox, command, response, error):
    settings, _, responses = mailbox
    responses[command] = response
    with pytest.raises(ValueError, match=f"^imap_{error}$"):
        testkit.run_sync("imap", "content", settings=settings, scope=SCOPE)


FLAGS = b"* 2 FETCH (UID 9 FLAGS (\\Seen))\r\n"


@pytest.mark.parametrize(
    ("changes", "uids"),
    [
        (
            {
                b"UID SEARCH ALL": b"* 5 EXISTS\r\n* SEARCH 7 9 10 11 12\r\n" + FLAGS,
                _fetch(12): _literal(b"UID 12 FLAGS () ", b"\r\nnew", seq=5) + FLAGS,
            },
            [7, 9, 12],
        ),
        ({b"UID SEARCH ALL": b"* 2 EXPUNGE\r\n* SEARCH 7 10 11\r\n"}, [7]),
        # The server can hold the notice back until NOOP.
        ({b"UID SEARCH ALL": b"* SEARCH 7 10 11\r\n", b"NOOP": b"* 2 EXPUNGE\r\n"}, [7]),
        # The answers for a message that is gone: https://www.rfc-editor.org/rfc/rfc2180#section-4.1
        *(
            ({_fetch(9): gone, b"NOOP": b"* 2 EXPUNGE\r\n"}, [7])
            for gone in (
                b"",
                b'* 2 FETCH (UID 9 FLAGS () BODY[]<0> "")\r\n',
                _literal(b"UID 9 FLAGS () ", b"", seq=2),
                None,
            )
        ),
        # A message of zero bytes that is still there. Dovecot answers so for an empty file.
        ({_fetch(9): _literal(b"UID 9 FLAGS () ", b"", seq=2)}, [7, 9]),
    ],
)
def test_mailbox_in_use(mailbox, changes, uids):
    settings, _, responses = mailbox
    responses.update(changes)
    content = testkit.run_sync("imap", "content", settings=settings, scope=SCOPE)
    changes = content.documents[0]["body"]["changes"]
    assert sorted(int(row["root_id"].rpartition(":")[2]) for row in changes) == uids


def test_size_limit(mailbox):
    settings, _, responses = mailbox

    def check(raw, expected):
        responses[_fetch(7)] = _literal(b"UID 7 FLAGS () ", raw)
        content = testkit.run_sync("imap", "content", settings=settings, scope=SCOPE)
        first, second = content.documents[0]["body"]["changes"]
        assert first["sections"] == [{"text": expected}]
        assert second["sections"] == [{"text": "(No subject)\n\nB & C"}]

    head = (
        b"Subject: Big\r\nContent-Type: multipart/mixed; boundary=b\r\n\r\n--b\r\n\r\nshort\r\n"
        b"--b\r\nContent-Disposition: attachment\r\n\r\n"
    )
    for size, expected in ((16 << 20, "Big\n\nshort"), ((16 << 20) + 1, "\0")):
        raw = head.ljust(size - 7, b"x") + b"\r\n--b--"
        assert len(raw) == size
        check(raw, expected)

    leaf = message = _part("text/plain", "Přehled")
    for _ in range(15):
        message = _multipart("mixed", message)
    check(message.as_bytes(), "(No subject)\n\nPřehled")
    leaf.set_payload(b"line\r\n" * 350_000)
    check(_multipart("mixed", message).as_bytes(), "\0")


def test_delegated_mailbox(mailbox, monkeypatch):
    settings, views, original = mailbox
    profiles = []
    for user in ("alice", "bob"):
        env = "FYRR_IMAP_" + user.upper()
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "username": "ops", "password": {"env": env}})
    settings["profiles"] = profiles
    source = dict(
        source_id="ops",
        provider="imap",
        settings=settings,
        scope=SCOPE,
        permissions="sync",
        limits=asdict(testkit.DEFAULT_LIMITS),
    )

    def scan(known):
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(pages, []))
        )

    primary, alice, bob = (
        f'LOGIN ops "{password}"'.encode() for password in ("test-token", "alice", "bob")
    )
    select = b'EXAMINE "Ops Team"'
    first = _fetch(7)
    last = _fetch(11)
    changed = _multipart(
        "mixed",
        _multipart("alternative", _part("text/plain", " "), _part("text/html", "<p>東京</p>")),
    )
    changed["Subject"] = "Update"
    changed["From"] = "Ops <ops@example.org>"
    states = {
        "full": original,
        "changed": {**original, first: _literal(b"UID 7 FLAGS () ", changed.as_bytes())},
        "malformed": {**original, first: _literal(b"UID 7 FLAGS () ", b"\r\n\xff")},
        "partial": {**original, last: b""},
        "reset": {**original, select: original[select].replace(b"13", b"14")},
    }
    revisions = {}
    for version in ("full", "changed"):
        views[primary] = states[version]
        rows = next(scan({}).content(None)).changes.to_pylist()
        assert all(
            not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            for row in rows
        )
        revisions[version] = {r["root_id"]: r["source_revision"] for r in rows}
    one, two = revisions["full"]
    assert revisions["full"][one] != revisions["changed"][one]
    assert revisions["full"][two] == revisions["changed"][two]
    check_repair(scan, revisions["changed"], one)

    # Only the first message changes. A failed last FETCH invalidates both.
    views[alice] = views[bob] = states["changed"]
    assert len(next(scan(revisions["changed"]).permissions(None)).documents[0].readers) == 2
    views[bob] = original
    for indexed, current, personal in product(revisions, (*revisions, "malformed"), states):
        views[primary], views[alice] = states[current], states[personal]
        known = revisions[indexed]
        grants = next(scan(known).permissions(None)).documents
        assert [grant.root_id for grant in grants] == [one, two]
        for grant in grants:
            expected = tuple(
                f"usr:profile:ops:{user}"
                for user, view in (("alice", personal), ("bob", "full"))
                if view not in ("partial", "reset")
                and (grant.root_id == two or view == current == indexed)
            )
            assert grant.readers == expected
            assert grant.permission_revision.startswith(
                f"fyrr:proof:v1:{known[grant.root_id]}:"
            ) == bool(expected)

    with monkeypatch.context() as patch:
        patch.setitem(source, "scope", {**SCOPE, "include_attachments": True})

        def attached(*files):
            raw = _attached(*[("note.txt", data) for data in files]).as_bytes()
            return {**original, first: _literal(b"UID 7 FLAGS () ", raw)}

        views[primary] = views[alice] = attached(b"first", b"secondonly")
        # With a UTF-8 BOM the text is identical but the attachment bytes differ.
        views[bob] = attached(b"first", b"\xef\xbb\xbfsecondonly")
        rows = next(scan({}).content(None)).changes.to_pylist()
        indexed = {r["root_id"]: r["source_revision"] for r in rows}
        assert rows[0]["sections"][-1]["text"].endswith("secondonly")
        assert next(scan(indexed).permissions(None)).documents[0].readers == (
            "usr:profile:ops:alice",
        )
        del views[alice]
        assert not next(scan(indexed).permissions(None)).documents[0].readers
        views[alice] = views[primary]
        for current in (attached(b"first", b"replacement"), attached(b"first"), attached()):
            views[primary] = current
            assert not next(scan(indexed).permissions(None)).documents[0].readers
            [row] = next(scan(indexed).content(None)).changes.to_pylist()
            assert row["root_id"] == one and row["source_revision"] != indexed[one]
            assert all("secondonly" not in s["text"] for s in row["sections"])
        views[primary] = {
            **original,
            first: _literal(b"UID 7 FLAGS (\\Deleted) ", b"\r\n"),
            FETCH_FLAGS: original[FETCH_FLAGS].replace(
                b"UID 7 FLAGS ()", b"UID 7 FLAGS (\\Deleted)"
            ),
        }
        [row] = next(scan(indexed).content(None)).changes.to_pylist()
        assert row["op"] == "delete" and row["root_id"] == one
        views[bob] = original

    known = revisions["full"]
    views[primary] = {**states["malformed"], last: b""}
    with pytest.raises(ValueError, match=r"^imap_fetch_invalid$"):
        next(scan(known).permissions(None))
    views[primary] = views[alice] = views[b'LOGIN other "alice"'] = original
    profiles[0]["username"] = "other"
    assert [u.id for u in next(scan(known).members(None)).users] == ["profile:ops:bob"]
    views[primary] = states["reset"]
    assert all(not g.readers for g in next(scan(known).permissions(None)).documents)
    rows = [r for batch in scan(known).content(None) for r in batch.changes.to_pylist()]
    assert [r["root_id"] for r in rows if r["op"] == "delete"] == [one, two]
    assert [r["root_id"] for r in rows if r["op"] == "upsert"] == [
        root.replace(":13:", ":14:") for root in known
    ]
    with monkeypatch.context() as patch:
        patch.setenv("FYRR_IMAP_ALICE", "test-token")
        with pytest.raises(ConfigError, match="dedicated token"):
            next(scan(known).permissions(None))
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0], "password", settings["password"])
        with pytest.raises(ConfigError, match="dedicated password"):
            scan(known)
    profiles[0]["user_id"] = "bob"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan(known)


if __name__ == "__main__":
    # Serve the same mailbox to scripts/diff-vs-main.
    import json
    import sys
    from pathlib import Path
    from tempfile import TemporaryDirectory

    with TemporaryDirectory() as directory:
        context, ca = _tls(Path(directory) / "peer.pem")
        server, _, _ = _mailbox(context)
        with server:
            port = server.endpoint.rsplit(":", 1)[1]
            print(json.dumps({"endpoint": port, "ca": ca}), flush=True)
            sys.stdin.read()
