"""Read direct files over one encrypted SMB session, without DFS referrals."""

import hashlib
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from urllib.parse import quote
from uuid import uuid4

from smbprotocol import MAX_PAYLOAD_SIZE
from smbprotocol.connection import Connection
from smbprotocol.exceptions import NoMoreFiles, SMBException
from smbprotocol.file_info import FileAttributes, FileInformationClass
from smbprotocol.open import (
    CreateDisposition,
    CreateOptions,
    DirectoryAccessMask,
    FilePipePrinterAccessMask,
    ImpersonationLevel,
    Open,
    ShareAccess,
)
from smbprotocol.session import Session
from smbprotocol.tree import TreeConnect

from .._delegated import DelegatedSnapshot
from .._files import FORMATS, file_text, require_documents
from .._profiles import Principal
from .._snapshot import MAX_ENTRIES, Document
from ..arrow import Upsert
from .config import Scope, Settings, listed_name

MAX_RESPONSE = 16 << 20


class _Connection(Connection):
    established = False

    def verify_signature(self, header, session_id, force=False):
        # smbprotocol only calls this hook for responses outside an encrypted envelope.
        if self.established:
            raise SMBException("smb_encryption_required")
        return super().verify_signature(header, session_id, force=force)

    # The low-level Open API otherwise reissues CREATE on a symlink target.
    def receive(self, request, wait=True, timeout=None, resolve_symlinks=False):
        return super().receive(request, wait=wait, timeout=timeout or 30, resolve_symlinks=False)


@contextmanager
def _share(settings: Settings, share: str):
    connection = _Connection(uuid4(), settings.host, port=settings.port)
    try:
        connection.connect(timeout=30)
        if not connection.supports_encryption:
            raise ValueError("smb_encryption_required")
        session = Session(
            connection, settings.username, settings.password.reveal(), require_encryption=True
        )
        session.connect()
        connection.established = True
        tree = TreeConnect(session, rf"\\{settings.host}\{share}")
        tree.connect()
        if tree.is_dfs_share:
            raise ValueError("smb_dfs_unsupported")
        yield tree
    finally:
        connection.disconnect(close=False)


def _version(handle):
    return handle.end_of_file, handle.change_time, handle.last_write_time


@contextmanager
def _open(tree, path: str, *, directory: bool):
    handle = Open(tree, path)
    access = (
        DirectoryAccessMask.FILE_LIST_DIRECTORY
        if directory
        else FilePipePrinterAccessMask.FILE_READ_DATA
    )
    kind = CreateOptions.FILE_DIRECTORY_FILE if directory else CreateOptions.FILE_NON_DIRECTORY_FILE
    handle.create(
        impersonation_level=ImpersonationLevel.Impersonation,
        desired_access=access | FilePipePrinterAccessMask.FILE_READ_ATTRIBUTES,
        file_attributes=0,
        share_access=ShareAccess.FILE_SHARE_READ,
        create_disposition=CreateDisposition.FILE_OPEN,
        create_options=kind | CreateOptions.FILE_OPEN_REPARSE_POINT,
    )
    version = _version(handle)
    try:
        if handle.file_attributes & FileAttributes.FILE_ATTRIBUTE_REPARSE_POINT:
            raise ValueError("smb_reparse_point")
        yield handle
    finally:
        closed = handle.close(get_attributes=True)
    if closed is None or version != _version(handle):
        raise ValueError("smb_changed")


def _files(directory, scope, listed):
    listed(0)
    seen: set[str] = set()
    while True:
        try:
            page = directory.query_directory("*", FileInformationClass.FILE_DIRECTORY_INFORMATION)
        except NoMoreFiles:
            return
        if not page:
            raise ValueError("smb_empty_page")
        for item in page:
            name = item["file_name"].get_value().decode("utf-16-le")
            if name in seen or len(seen) >= MAX_ENTRIES:
                raise ValueError("smb_invalid_listing")
            seen.add(name)
            if name in (".", ".."):
                continue
            listed(1)
            attrs = item["file_attributes"].get_value()
            if not listed_name(name) or attrs & FileAttributes.FILE_ATTRIBUTE_REPARSE_POINT:
                raise ValueError("smb_invalid_entry")
            if attrs & FileAttributes.FILE_ATTRIBUTE_DIRECTORY:
                continue
            if name.lower().endswith((".txt", ".md")) or (
                scope.include_documents and name.lower().endswith(FORMATS)
            ):
                fields = ("end_of_file", "change_time", "last_write_time")
                yield name, tuple(item[k].get_value() for k in fields)


def _text(handle, version, name: str, limit: int) -> str:
    if _version(handle) != version:
        raise ValueError("smb_changed")
    size = handle.end_of_file
    if size > min(limit, MAX_RESPONSE):
        return "\0"
    body = bytearray()
    while len(body) < size:
        length = min(size - len(body), MAX_PAYLOAD_SIZE, handle.connection.max_read_size)
        chunk = handle.read(len(body), length)
        if not chunk or len(chunk) != length:
            raise ValueError("smb_short_read")
        body.extend(chunk)
    if name.lower().endswith(FORMATS):
        try:
            return file_text(name, body, limit)
        except (ValueError, OSError) as error:
            # Parser failure must not look like a denied personal read.
            raise RuntimeError("document_worker_failed") from error
    try:
        return body.decode("utf-8-sig")
    except UnicodeDecodeError:
        return "\0"


@dataclass(frozen=True)
class _File(Document):
    version: tuple[int, datetime, datetime]

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # A replacement can render to the same text.
        change = super().upsert(readers, limit)
        size, changed, written = self.version
        revision = f"{change.source_revision}:{size}:{changed.isoformat()}:{written.isoformat()}"
        return replace(change, source_revision=hashlib.sha256(revision.encode()).hexdigest())


class SMB(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        try:
            return super()._visible(profile, current)
        except (SMBException, OSError):
            return set()

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        limit = self.context.limits.document_max_bytes
        origin = f"smb://{settings.host}:{settings.port}"
        with (
            _share(settings, scope.share) as tree,
            _open(tree, scope.folder, directory=True) as directory,
        ):
            for name, version in _files(directory, scope, self._listed):
                with _open(tree, scope.folder + "\\" + name, directory=False) as handle:
                    text = _text(handle, version, name, limit)
                if not text.strip():
                    continue
                uri = origin + quote(f"/{scope.share}/{scope.folder}/{name}")
                root = "smb:" + hashlib.sha256(uri.encode()).hexdigest()
                yield _File(root, "smb-file", uri, name, text, project=scope.share, version=version)
