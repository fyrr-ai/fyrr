"""Installed provider and Arrow output with controlled SMB protocol responses."""

import hashlib
import sys
from collections import Counter
from dataclasses import asdict
from itertools import product
from unittest.mock import Mock
from urllib.parse import quote

import pytest
from documents import pdf, word
from file_scans import TALK, check_content, check_quarantine, only_quarantined, talk_sections
from file_scans import scan as file_scan
from smbprotocol.connection import Connection
from smbprotocol.exceptions import (
    AccessDenied,
    InvalidInfoClass,
    NoMoreFiles,
    NoSuchFile,
    SharingViolation,
    SMBException,
)
from smbprotocol.file_info import (
    FileAttributes,
    FileIdFullDirectoryInformation,
    FileInformationClass,
)
from smbprotocol.header import SMB2HeaderResponse
from smbprotocol.open import CreateDisposition, CreateOptions, Open, ShareAccess
from smbprotocol.session import Session
from smbprotocol.tree import TreeConnect

from fyrr_connectors import _http, _snapshot, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.smb import connector
from fyrr_connectors.smb.config import Scope, Settings

NAME = " Úvod\u00a0👩‍💻 #1.MD"
BODY = "\ufeffPříručka 🐇".encode()
SETTINGS = {
    "host": "files.example.org",
    "username": "primary",
    "password": {"env": "FYRR_TEST_SMB"},
}
SCOPE = {"share": "Team", "folder": "Docs"}
DIRECTORY = FileAttributes.FILE_ATTRIBUTE_DIRECTORY
LINK = FileAttributes.FILE_ATTRIBUTE_REPARSE_POINT


def entry(name=NAME, attrs=0, size=None, version=1):
    item = FileIdFullDirectoryInformation()
    item["file_name"] = name.encode("utf-16-le")
    item["file_attributes"] = attrs
    item["end_of_file"] = len(BODY) if size is None else size
    item["change_time"] = 130000000000000000 + version * 10000000
    item["last_write_time"] = 130000000000000000
    return item


@pytest.fixture
def smb(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_SMB", "primary-secret")
    listed = entry()
    names = [entry(".", DIRECTORY), entry("sub.txt", DIRECTORY), entry("ignore.pdf")]
    pages = [[*names, entry("Screenshot 10.00.00\u202fAM.png")], [listed]]
    state: dict = {"encryption": True, "dfs": False, "body": BODY, "link": False, "change": None}
    opened = []
    ops = state["ops"] = Counter()

    def connect(connection, timeout):
        assert connection.server_name == SETTINGS["host"] and connection.port == 445
        connection.supports_encryption = state["encryption"]
        connection.max_read_size = 5
        connection.verify_signature(SMB2HeaderResponse(), 0)

    def authenticate(session):
        assert state["encryption"] and session.require_encryption
        assert session.password == session.username + "-secret"
        if state.get(session.username) == "denied":
            raise AccessDenied()

    def mount(tree):
        assert tree.share_name == r"\\files.example.org\Team"
        with pytest.raises(SMBException, match="smb_encryption_required"):
            tree.session.connection.verify_signature(SMB2HeaderResponse(), 1)
        tree.is_dfs_share = state["dfs"]

    def receive(connection, request, wait=True, timeout=None, resolve_symlinks=True):
        assert timeout and not resolve_symlinks

    def create(handle, **kwargs):
        handle.connection.send(None)
        handle.connection.receive(None)
        assert kwargs["create_disposition"] == CreateDisposition.FILE_OPEN
        assert kwargs["share_access"] == ShareAccess.FILE_SHARE_READ
        assert kwargs["create_options"] & CreateOptions.FILE_OPEN_REPARSE_POINT
        ops["open"] += 1
        opened.append(handle.file_name)
        if handle.file_name == state.get("blocked"):
            raise SharingViolation()
        handle.file_attributes = LINK if handle.file_name == state["link"] else 0
        user = handle.tree_connect.session.username
        if (user, handle.file_name) == state.get("denied"):
            raise AccessDenied()
        view = state.get(handle.file_name, state.get(user, pages))
        responses = Mock(side_effect=[*view, NoMoreFiles()])

        def query(pattern, info):
            handle.connection.send(None)
            ops["list"] += 1
            if (user, handle.file_name) == state.get("no_traverse"):
                raise NoSuchFile()
            if (user, handle.file_name) == state.get("partial") and responses.called:
                raise AccessDenied()
            if (
                state.get("no_ids")
                and info == FileInformationClass.FILE_ID_FULL_DIRECTORY_INFORMATION
            ):
                raise InvalidInfoClass()
            return responses()

        handle.query_directory = query
        handle.end_of_file = state.get("size", len(BODY))
        handle.change_time = (
            view[1][0]["change_time"].get_value() if len(view) > 1 and view[1] else None
        )
        handle.last_write_time = listed["last_write_time"].get_value()

    def close(handle, get_attributes):
        handle.connection.send(None)
        ops["close"] += 1
        assert get_attributes
        if handle.file_name == state["change"]:
            handle.change_time = None
        return True

    def read(handle, offset, length):
        handle.connection.send(None)
        ops["read"] += 1
        if state.get("locked") in ("all", handle.tree_connect.session.username):
            raise SharingViolation()
        assert length <= 5
        return state["body"][offset : offset + length]

    monkeypatch.setattr(Connection, "send", lambda *_: None)
    monkeypatch.setattr(Connection, "receive", receive)
    monkeypatch.setattr(Connection, "connect", connect)
    monkeypatch.setattr(Connection, "disconnect", Mock())
    monkeypatch.setattr(Session, "connect", authenticate)
    monkeypatch.setattr(TreeConnect, "connect", mount)
    monkeypatch.setattr(Open, "create", create)
    monkeypatch.setattr(Open, "close", close)
    monkeypatch.setattr(Open, "read", read)

    def run(kind="content", documents=False):
        scope = dict(SCOPE, include_documents=documents)
        result = testkit.run_sync("smb", kind, settings=SETTINGS, scope=scope)
        return result.documents[-1]["body"] if result.documents else {"changes": []}

    return run, pages, state, opened


def test_direct_files_and_bounded_reads(smb, monkeypatch):
    run, pages, state, opened = smb
    [change] = run()["changes"]
    uri = "smb://files.example.org:445/Team/Docs/" + quote(NAME)
    assert opened == ["Docs", "Docs\\" + NAME]
    assert change["readers"] == ["grp:testkit"]
    assert change["root_id"] == "smb:" + hashlib.sha256(uri.encode()).hexdigest()
    assert change["metadata"] == {
        "title": NAME.strip(),
        "source_type": "smb-file",
        "source_uri": uri,
        "project": "Team",
        "labels": [],
    }
    assert change["sections"] == [{"text": NAME + "\n\nPříručka 🐇"}]
    known = {change["root_id"]: change["source_revision"]}
    assert state["ops"] == dict(open=2, list=3, read=4, close=2)
    state["ops"].clear()
    assert not list(file_scan("smb", SETTINGS, SCOPE, known).content(None))
    assert state["ops"] == dict(open=1, list=3, close=1)
    state["body"] = b"x" * len(BODY)
    [updated] = file_scan("smb", SETTINGS, SCOPE, known, full=True).content(None)
    assert updated.changes.column("source_revision")[0].as_py() != change["source_revision"]
    state["body"] = b" " * len(BODY)
    assert not run()["changes"]
    state["body"] = b"\xff" * len(BODY)
    only_quarantined("smb", SETTINGS, SCOPE)
    monkeypatch.setattr(_http, "MAX_RESPONSE", len(BODY) - 1)
    state["body"] = b""
    only_quarantined("smb", SETTINGS, SCOPE)
    pages.pop()
    result = run("reconcile")
    assert result["complete"] and not result["root_ids"]


@pytest.mark.parametrize(
    ("key", "value", "reason"),
    [
        ("encryption", False, "smb_encryption_required"),
        ("dfs", True, "smb_dfs_unsupported"),
        ("link", "Docs", "smb_reparse_point"),
        ("link", "Docs\\" + NAME, "smb_reparse_point"),
        ("change", "Docs", "smb_changed"),
        ("change", "Docs\\" + NAME, "smb_changed"),
        ("body", BODY[:-1], "smb_short_read"),
    ],
)
def test_refuse_unsafe_or_changed_share(smb, key, value, reason):
    run, _, state, _ = smb
    state[key] = value
    with pytest.raises(ValueError, match=reason):
        run()


@pytest.mark.parametrize(
    ("page", "reason"),
    [
        ([], "smb_empty_page"),
        ([entry("ignore.pdf")], "smb_invalid_listing"),
        ([entry(r"..\file.txt")], "smb_invalid_entry"),
        ([entry("other:file.txt")], "smb_invalid_entry"),
        ([entry(attrs=LINK)], "smb_invalid_entry"),
    ],
)
def test_refuse_malformed_listing(smb, page, reason):
    run, pages, _, _ = smb
    pages[1] = page
    with pytest.raises(ValueError, match=reason):
        run("reconcile")


def test_listing_cannot_truncate_or_change(smb):
    run, pages, _, _ = smb
    pages.append(NoSuchFile())
    with pytest.raises(NoSuchFile):
        run()
    pages.pop()
    pages[1][0]["end_of_file"] = len(BODY) + 1
    with pytest.raises(ValueError, match="smb_changed"):
        run()


@pytest.mark.parametrize("name", ["..\\bad.md", "bad\0.md", "bad\x85.md", b"\x00\xd8"])
def test_mixed_files(smb, name):
    run, pages, state, opened = smb
    bad = entry()
    bad["file_name"] = name if isinstance(name, bytes) else name.encode("utf-16-le")
    pages[1] = [entry("first.txt"), bad, entry(), entry("last.txt")]
    state["blocked"] = "Docs\\" + NAME
    expected = ["Docs", r"Docs\first.txt", state["blocked"], r"Docs\last.txt"]
    check_quarantine(
        "smb",
        SETTINGS,
        SCOPE,
        opened,
        expected,
        lambda: state.pop("blocked"),
        lambda: state.update(blocked=expected[2]),
    )
    state["primary"] = "denied"
    with pytest.raises(AccessDenied):
        run()


def test_documents(smb, monkeypatch):
    run, pages, state, opened = smb
    pages[0] = [entry(".")]
    for suffix, data, expected in (
        ("PDF", pdf(), "Document number 42"),
        ("docx", word("Příliš"), "Příliš"),
        ("docx", word(""), None),
        ("xlsx", b"broken", "\0"),
        ("pptx", b"broken", "\0"),
        ("docx", b"broken", "\0"),
    ):
        name = "Notes." + suffix
        state.update(body=data, size=len(data))
        pages[1] = [entry(name, size=len(data))]
        opened.clear()
        assert not run()["changes"] and opened == ["Docs"]
        if expected == "\0":
            only_quarantined("smb", SETTINGS, dict(SCOPE, include_documents=True))
            continue
        changes = run(documents=True)["changes"]
        if expected is None:
            assert not changes
        else:
            [change] = changes
            assert change["sections"][0]["text"].endswith(expected)
    for executable in ("/bin/false", "/missing/smb-worker"):
        monkeypatch.setattr(sys, "executable", executable)
        with pytest.raises(RuntimeError, match="document_worker_failed"):
            run(documents=True)


def test_subtitles(smb):
    run, pages, state, _ = smb
    state.update(body=TALK, size=len(TALK))
    pages[:] = [[entry(".")], [entry("talk.vtt", size=len(TALK))]]
    [change] = run()["changes"]
    assert change["sections"] == talk_sections("talk.vtt")


def test_changed_files(smb, monkeypatch):
    _, pages, state, opened = smb

    def edit():
        pages[1][0]["file_id"] = 42

    def rename():
        pages[1][0]["file_name"] = "新 name.md".encode("utf-16-le")

    check_content(monkeypatch, "smb", SETTINGS, SCOPE, opened, 1, edit, rename)
    state["no_ids"] = True
    [first] = next(file_scan("smb", SETTINGS, SCOPE, {}).content(None)).changes.to_pylist()
    known = {first["root_id"]: first["source_revision"]}
    opened.clear()
    assert not list(file_scan("smb", SETTINGS, SCOPE, known).content(None))
    assert opened == ["Docs"]
    pages[1] = [entry(r"..\unsafe.md")]
    with pytest.raises(ValueError, match="smb_invalid_entry"):
        next(file_scan("smb", SETTINGS, SCOPE, known).listing(None))
    pages[1] = [entry("新 name.md", version=2)]
    assert next(file_scan("smb", SETTINGS, SCOPE, known).content(None)).changes.num_rows == 1


def test_tree_moves_and_incomplete_listings(smb):
    _, pages, state, opened = smb
    scope = dict(SCOPE, include_subfolders=True)
    pages[0] = [entry("..", DIRECTORY), entry("Tým A", DIRECTORY)]
    state[r"Docs\Tým A"] = [[entry("old", DIRECTORY)]]
    state[r"Docs\Tým A\old"] = [[entry()]]
    known = {}

    def sync():
        return [
            row
            for batch in file_scan("smb", SETTINGS, scope, known).content(None)
            for row in batch.changes.to_pylist()
        ]

    nested, direct = sync()
    assert nested["source_uri"].endswith(quote("/Team/Docs/Tým A/old/" + NAME))
    assert nested["root_id"] != direct["root_id"]
    for row in (nested, direct):
        known[row["root_id"]] = row["source_revision"]
    state[""] = [[entry("Docs", DIRECTORY), entry("root.txt")]]
    del scope["folder"]
    [added] = sync()
    assert added["source_uri"] == "smb://files.example.org:445/Team/root.txt"
    assert opened.count("Docs\\" + NAME) == 1
    scope["folder"] = "Docs"
    state[r"Docs\Tým A"] = [[entry("new", DIRECTORY)]]
    state[r"Docs\Tým A\new"] = state.pop(r"Docs\Tým A\old")
    moved, gone = sync()
    assert moved["source_uri"].endswith(quote("/Team/Docs/Tým A/new/" + NAME))
    assert moved["root_id"] not in known
    assert gone["op"] == "delete" and gone["root_id"] == nested["root_id"]
    del known[nested["root_id"]]
    known[moved["root_id"]] = moved["source_revision"]
    state[r"Docs\Tým A\new"] = [[entry("ignore.pdf")]]
    for key, error in (
        ("denied", AccessDenied),
        ("partial", AccessDenied),
        ("no_traverse", NoSuchFile),
    ):
        state[key] = ("primary", r"Docs\Tým A\new")
        with pytest.raises(error):
            next(file_scan("smb", SETTINGS, scope, known).content(None))
        with pytest.raises(error):
            next(file_scan("smb", SETTINGS, scope, known).listing(None))
        del state[key]
    [removed] = sync()
    assert removed["op"] == "delete" and removed["root_id"] == moved["root_id"]


def test_tree_bounds_and_links(smb, monkeypatch):
    _, pages, state, opened = smb
    scope = dict(SCOPE, include_subfolders=True)
    pages[0] = [entry("child", DIRECTORY)]
    state[r"Docs\child"] = [
        [entry("back", DIRECTORY | LINK), entry("shortcut.lnk"), entry("..", DIRECTORY)]
    ]

    def sync():
        return list(file_scan("smb", SETTINGS, scope, {}).content(None))

    [batch] = sync()
    link, good = batch.changes.to_pylist()
    assert link["source_revision"].startswith("invalid:")
    assert not good["source_revision"].startswith("invalid:")
    assert opened == ["Docs", r"Docs\child", "Docs\\" + NAME]
    state["link"] = r"Docs\child"
    with pytest.raises(ValueError, match="smb_reparse_point"):
        sync()
    state["link"] = False
    for limit, allowed, code in (
        ("MAX_DEPTH", 1, "smb_invalid_listing"),
        ("MAX_ENTRIES", 4, "invalid_snapshot"),
        ("MAX_REQUESTS", 15, "response_limit"),
    ):
        with monkeypatch.context() as patch:
            patch.setattr(connector, limit, allowed)
            sync()
            patch.setattr(connector, limit, allowed - 1)
            with pytest.raises(RuntimeError, match=code):
                sync()

    for name in ("child.", "child "):
        pages[0] = [entry(name, DIRECTORY)]
        with pytest.raises(ValueError, match="smb_invalid_entry"):
            sync()

    # The URI limit applies after percent encoding, across the entire path.
    folder = "界" * 220
    pages[0] = [entry(folder, DIRECTORY)]
    state[f"Docs\\{folder}"] = [[entry(folder, DIRECTORY)]]
    prefix = "smb://files.example.org:445/Team/Docs/" + 2 * (quote(folder) + "/")
    name = "x" * (4096 - len(prefix) - 3) + ".md"
    state[f"Docs\\{folder}\\{folder}"] = [[entry(name), entry("x" + name)]]
    [batch] = sync()
    exact, oversized, _ = batch.changes.to_pylist()
    assert exact["source_uri"] == prefix + name
    assert oversized["source_revision"].startswith("invalid:")
    assert f"Docs\\{folder}\\{folder}\\x{name}" not in opened


def test_tree_readers(smb, monkeypatch):
    _, pages, state, opened = smb
    monkeypatch.setenv("FYRR_TEST_ALICE", "alice-secret")
    profile = dict(user_id="alice", username="alice", password={"env": "FYRR_TEST_ALICE"})
    settings = dict(SETTINGS, profiles=[profile])
    scope = dict(SCOPE, include_subfolders=True)
    pages[0] = [entry("private", DIRECTORY), entry("public", DIRECTORY)]
    state[r"Docs\private"] = state[r"Docs\public"] = [[entry()]]
    known = {}

    def scan():
        return file_scan("smb", settings, scope, known, readers=())

    [batch] = scan().content(None)
    for row in batch.changes.to_pylist():
        known[row["root_id"]] = row["source_revision"]
    private, public, direct = known

    def grants():
        return {doc.root_id: doc.readers for doc in next(scan().permissions(None)).documents}

    reader = ("usr:profile:docs:alice",)
    assert grants() == dict.fromkeys(known, reader)
    for key in ("denied", "partial", "no_traverse"):
        state[key] = ("alice", r"Docs\private")
        assert grants() == {private: (), public: reader, direct: reader}
        del state[key]
    state["denied"] = ("alice", "Docs\\private\\" + NAME)
    assert grants() == {private: (), public: reader, direct: reader}
    del state["denied"]
    # A probe after a failed personal read must reopen every ancestor.
    state["locked"] = "alice"
    opened.clear()
    assert grants() == dict.fromkeys(known, ())
    assert opened[-3:] == ["Docs", r"Docs\private", "Docs\\private\\" + NAME]
    del state["locked"]
    # The listing alone fits, but the profile also has to read the files.
    monkeypatch.setattr(connector, "MAX_REQUESTS", 14)
    with pytest.raises(RuntimeError, match="response_limit"):
        grants()


def test_resume_after_slow_read(smb, monkeypatch):
    _, pages, _, opened = smb
    pages[1].append(entry("two.txt"))
    monkeypatch.setattr(_snapshot, "monotonic", lambda: 61 if len(opened) > 1 else 0)
    batches = file_scan("smb", SETTINGS, SCOPE, {}).content(None)
    batch = next(batches)
    [first] = batch.changes.to_pylist()
    batches.close()
    known = {first["root_id"]: first["source_revision"]}
    opened.clear()
    [rest] = file_scan("smb", SETTINGS, SCOPE, known).content(batch.cursor)
    assert rest.changes.num_rows == 1 and opened == ["Docs", r"Docs\two.txt"]


def test_reader_revisions(smb, monkeypatch):
    _, pages, state, _ = smb
    profiles = []
    for user in ("alice", "bob"):
        env = "FYRR_TEST_SMB_" + user.upper()
        monkeypatch.setenv(env, user + "-secret")
        profiles.append(dict(user_id=user, username=user, password={"env": env}))
    source = dict(
        source_id="docs",
        provider="smb",
        permissions="sync",
        settings=dict(SETTINGS, profiles=profiles),
        scope=SCOPE,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    versions = {}
    for version in (1, 2):
        pages[1] = [entry(version=version)]
        [row] = next(runtime.open_connector(source).content(None)).changes.to_pylist()
        assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
        versions[version] = row["source_revision"]
    assert versions[1] != versions[2]
    root = row["root_id"]

    def scan(indexed):
        known = {root: versions[indexed]}
        batches = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(batches, []))
        )

    assert len(next(scan(2).permissions(None)).documents[0].readers) == 2
    state["ops"].clear()
    assert len(next(scan(2).permissions(None)).documents[0].readers) == 2
    assert state["ops"] == dict(open=10, list=18, read=16, close=10)
    state["body"] = b"x" * len(BODY)
    assert not next(scan(2).permissions(None)).documents[0].readers
    state["body"] = BODY
    state["locked"] = "alice"
    assert next(scan(2).permissions(None)).documents[0].readers == ("usr:profile:docs:bob",)
    state["locked"] = "all"
    with pytest.raises(SharingViolation):
        next(scan(2).permissions(None))
    state.pop("locked")
    legacy = "875463d2d99caf4567890967af408a09520409934aae7798e61d4a426bb4deab"
    versions["legacy"] = legacy
    assert (
        next(scan("legacy").permissions(None))
        .documents[0]
        .permission_revision.startswith(f"fyrr:proof:v1:{legacy}:")
    )
    del versions["legacy"]
    views = (1, 2, "partial", "denied")
    for indexed, current, alice, bob in product(versions, versions, views, views):
        pages[1] = [entry(version=current)]
        readers = {"alice": alice, "bob": bob}
        for user, view in readers.items():
            if view == "denied":
                state[user] = "denied"
            elif view == "partial":
                state[user] = [*pages, NoSuchFile()]
            else:
                state[user] = [pages[0], [entry(version=view)]]
        [batch] = scan(indexed).permissions(None)
        [grant] = batch.documents
        expected = tuple(
            f"usr:profile:docs:{user}"
            for user, version in readers.items()
            if indexed == current == version
        )
        assert grant.root_id == root and grant.readers == expected
        proof = f"fyrr:proof:v1:{versions[indexed]}:"
        assert grant.permission_revision.startswith(proof) == bool(expected)
    pages[1] = [entry()]
    state["bob"] = pages
    state["alice"] = "denied"
    assert [u.id for u in next(scan(1).members(None)).users] == ["profile:docs:bob"]
    monkeypatch.setenv("FYRR_TEST_SMB_ALICE", "primary-secret")
    with pytest.raises(ConfigError, match="dedicated token"):
        next(scan(1).permissions(None))
    profiles[0]["username"] = "PRIMARY"
    with pytest.raises(ConfigError, match="dedicated SMB account"):
        scan(1)
    profiles[0]["user_id"] = "bob"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan(1)


def test_refuse_unsafe_scope():
    info = testkit.check_provider("smb")
    share = {"share": "Team"}
    for scope in (share, dict(share, include_subfolders=False)):
        with pytest.raises(ConfigError, match="folder"):
            Scope.parse(scope)
        with pytest.raises(AssertionError, match=r"scope.*required"):
            testkit.check_config(info, SETTINGS, scope)
    for scope in (
        SCOPE,
        dict(SCOPE, include_subfolders=True),
        dict(share, include_subfolders=True),
    ):
        Scope.parse(scope)
        testkit.check_config(info, SETTINGS, scope)
    with pytest.raises(ConfigError):
        Settings.parse(SETTINGS | {"host": "files.example.org\n"})
    for overrides in ({"folder": ".."}, {"folder": "a/b"}, {"share": "ipc$"}, {"share": "bad."}):
        with pytest.raises(ConfigError):
            Scope.parse(SCOPE | overrides)
