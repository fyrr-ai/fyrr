"""Installed provider and Arrow output with controlled SMB protocol responses."""

import hashlib
import sys
from dataclasses import asdict
from itertools import product
from unittest.mock import Mock
from urllib.parse import quote

import pytest
from documents import pdf, word
from smbprotocol.connection import Connection
from smbprotocol.exceptions import AccessDenied, NoMoreFiles, NoSuchFile, SMBException
from smbprotocol.file_info import FileAttributes, FileDirectoryInformation
from smbprotocol.header import SMB2HeaderResponse
from smbprotocol.open import CreateDisposition, CreateOptions, Open, ShareAccess
from smbprotocol.session import Session
from smbprotocol.tree import TreeConnect

from fyrr_connectors import runtime, testkit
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
    item = FileDirectoryInformation()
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
        handle.connection.receive(None)
        assert kwargs["create_disposition"] == CreateDisposition.FILE_OPEN
        assert kwargs["share_access"] == ShareAccess.FILE_SHARE_READ
        assert kwargs["create_options"] & CreateOptions.FILE_OPEN_REPARSE_POINT
        opened.append(handle.file_name)
        handle.file_attributes = LINK if handle.file_name == state["link"] else 0
        user = handle.tree_connect.session.username
        view = state.get(user, pages)
        handle.query_directory = Mock(side_effect=[*view, NoMoreFiles()])
        handle.end_of_file = state.get("size", len(BODY))
        handle.change_time = (
            view[1][0]["change_time"].get_value() if len(view) > 1 and view[1] else None
        )
        handle.last_write_time = listed["last_write_time"].get_value()

    def close(handle, get_attributes):
        assert get_attributes
        if handle.file_name == state["change"]:
            handle.change_time = None
        return True

    def read(handle, offset, length):
        assert length <= 5
        return state["body"][offset : offset + length]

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
    state["body"] = b" " * len(BODY)
    assert not run()["changes"]
    state["body"] = b"\xff" * len(BODY)
    assert run()["changes"][0]["sections"] == [{"text": "\0"}]
    monkeypatch.setattr(connector, "MAX_RESPONSE", len(BODY) - 1)
    state["body"] = b""
    assert run()["changes"][0]["sections"] == [{"text": "\0"}]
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
    with pytest.raises(ConfigError):
        Settings.parse(SETTINGS | {"host": "files.example.org\n"})
    for overrides in ({"folder": ".."}, {"folder": "a/b"}, {"share": "ipc$"}, {"share": "bad."}):
        with pytest.raises(ConfigError):
            Scope.parse(SCOPE | overrides)
