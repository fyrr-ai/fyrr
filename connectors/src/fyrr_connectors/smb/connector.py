"""Read direct files over one encrypted SMB session, without DFS referrals."""

import hashlib
from collections.abc import Iterator
from contextlib import contextmanager
from functools import partial
from urllib.parse import quote
from uuid import uuid4

from smbprotocol import MAX_PAYLOAD_SIZE, exceptions
from smbprotocol.connection import Connection
from smbprotocol.exceptions import InvalidInfoClass, NoMoreFiles, NotSupported, SMBException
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

from .._delegated import DelegatedFiles
from .._file_scan import BlockedFile, FileScan
from .._files import FORMATS, require_documents
from .._item_scan import ItemError
from .._profiles import Principal
from .._snapshot import MAX_ENTRIES, File
from .config import Scope, Settings, listed_name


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
            raise ItemError("smb_reparse_point")
        yield handle
    finally:
        closed = handle.close(get_attributes=True)
    if closed is None or version != _version(handle):
        raise ItemError("smb_changed")


def _files(directory, scope, listed):
    listed(0)
    seen: set[bytes] = set()
    info = FileInformationClass.FILE_ID_FULL_DIRECTORY_INFORMATION
    while True:
        try:
            page = directory.query_directory("*", info)
        except (InvalidInfoClass, NotSupported):
            if seen or info == FileInformationClass.FILE_DIRECTORY_INFORMATION:
                raise
            info = FileInformationClass.FILE_DIRECTORY_INFORMATION
            continue
        except NoMoreFiles:
            return
        if not page:
            raise ValueError("smb_empty_page")
        for item in page:
            raw = item["file_name"].get_value()
            if raw in seen or len(seen) >= MAX_ENTRIES:
                raise ValueError("smb_invalid_listing")
            seen.add(raw)
            try:
                name = raw.decode("utf-16-le")
            except UnicodeDecodeError:
                listed(1)
                yield raw, None, None
                continue
            if name in (".", ".."):
                continue
            listed(1)
            attrs = item["file_attributes"].get_value()
            if not listed_name(name) or attrs & FileAttributes.FILE_ATTRIBUTE_REPARSE_POINT:
                yield name, None, None
                continue
            if attrs & FileAttributes.FILE_ATTRIBUTE_DIRECTORY:
                continue
            if name.lower().endswith((".txt", ".md")) or (
                scope.include_documents and name.lower().endswith(FORMATS)
            ):
                fields = ("end_of_file", "change_time", "last_write_time")
                identity = (
                    item["file_id"].get_value()
                    if info == FileInformationClass.FILE_ID_FULL_DIRECTORY_INFORMATION
                    else None
                )
                yield name, identity, tuple(item[k].get_value() for k in fields)


def _read(tree, path: str, version) -> bytes:
    with _open(tree, path, directory=False) as handle:
        if _version(handle) != version:
            raise ItemError("smb_changed")
        size = handle.end_of_file
        body = bytearray()
        while len(body) < size:
            length = min(size - len(body), MAX_PAYLOAD_SIZE, handle.connection.max_read_size)
            chunk = handle.read(len(body), length)
            if not chunk or len(chunk) != length:
                raise ItemError("smb_short_read")
            body.extend(chunk)
        return bytes(body)


class _File(File):
    def legacy_revision(self, digest: str) -> str:
        # The old revision covered size and both timestamps, without the file ID.
        return hashlib.sha256((digest + ":" + self.version.split(":", 1)[1]).encode()).hexdigest()


class SMB(DelegatedFiles[Settings, Scope], FileScan[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _read_errors = (ValueError, SMBException, OSError)
    _item_errors = (
        ItemError,
        exceptions.AccessDenied,
        exceptions.NoSuchFile,
        exceptions.SharingViolation,
        exceptions.ObjectNameNotFound,
        exceptions.ObjectNameInvalid,
        exceptions.NotFound,
        exceptions.ObjectPathNotFound,
        exceptions.DeletePending,
        exceptions.EndOfFile,
        exceptions.FileIsADirectory,
        exceptions.StoppedOnSymlink,
        FileNotFoundError,
        PermissionError,
        IsADirectoryError,
    )

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        try:
            return super()._visible(profile, current)
        except (SMBException, OSError):
            return set()

    def documents(self) -> Iterator[File]:
        settings = self.context.settings
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        origin = f"smb://{settings.host}:{settings.port}"
        with (
            self._session(_share(settings, scope.share)) as tree,
            _open(tree, scope.folder, directory=True) as directory,
        ):
            for name, identity, version in _files(directory, scope, self._listed):
                # Invalid UTF-16 must not alias a valid UTF-8 name with the same bytes.
                suffix = "%FF" + name.hex() if isinstance(name, bytes) else quote(name)
                uri = origin + quote(f"/{scope.share}/{scope.folder}/") + suffix
                root = "smb:" + hashlib.sha256(uri.encode()).hexdigest()
                if version is None:
                    yield BlockedFile(root, "smb-file", ItemError("smb_invalid_entry"))
                    continue
                size, changed, written = version
                yield _File(
                    root,
                    "smb-file",
                    uri,
                    name,
                    project=scope.share,
                    version=f"{identity}:{size}:{changed.isoformat()}:{written.isoformat()}",
                    size=size,
                    read=partial(_read, tree, scope.folder + "\\" + name, version),
                )
