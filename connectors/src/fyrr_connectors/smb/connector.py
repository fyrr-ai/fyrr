"""Read files over one encrypted SMB session, without DFS referrals."""

import hashlib
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from functools import partial
from typing import Self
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
from .._files import FORMATS, TEXT, require_documents
from .._item_scan import ItemError
from .._profiles import Principal
from .._snapshot import MAX_ENTRIES, File
from ..validate import MAX_URI_BYTES
from .config import Scope, Settings, listed_name

# Exhaustion must escape the per-file and per-profile ValueError handlers.
MAX_DEPTH = 100
MAX_REQUESTS = 10_000


class _Connection(Connection):
    established = False
    remaining: int | None = None

    def send(self, *args, **kwargs):
        if self.remaining is not None:
            if not self.remaining:
                raise RuntimeError("request_limit")
            self.remaining -= 1
        return super().send(*args, **kwargs)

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


def _entries(directory, scope, listed):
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
            if raw in seen:
                raise ValueError("smb_invalid_listing")
            if not scope.include_subfolders and len(seen) >= MAX_ENTRIES:
                raise ValueError("document_limit")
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
                if scope.include_subfolders:
                    if name.endswith((".", " ")):
                        raise ValueError("smb_invalid_entry")
                    yield name
                continue
            if name.lower().endswith(TEXT) or (
                scope.include_documents and name.lower().endswith(FORMATS)
            ):
                fields = ("end_of_file", "change_time", "last_write_time")
                identity = (
                    item["file_id"].get_value()
                    if info == FileInformationClass.FILE_ID_FULL_DIRECTORY_INFORMATION
                    else None
                )
                yield name, identity, tuple(item[k].get_value() for k in fields)


def _read(tree, path: str, version, *, reopen: bool) -> bytes:
    with ExitStack() as stack:
        # A deferred primary probe runs after the listing handles have closed.
        # Check each ancestor again before opening a path through it.
        if reopen:
            parts = path.split("\\")
            for end in range(1, len(parts)):
                stack.enter_context(_open(tree, "\\".join(parts[:end]), directory=True))
        handle = stack.enter_context(_open(tree, path, directory=False))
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


class _PersonalFile(_File):
    def download(self, limit: int) -> bytes | None:
        try:
            return super().download(limit)
        except (exceptions.AccessDenied, PermissionError):
            return None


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

    _personal = False

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        delegate._personal = self.context.scope.include_subfolders
        return delegate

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
        with self._session(_share(settings, scope.share)) as tree:
            if scope.include_subfolders:
                tree.session.connection.remaining = MAX_REQUESTS
            yield from self._folder(tree, scope.folder or "", 0)

    def _listed(self, entries: int) -> None:
        super()._listed(entries)
        if (self._entries or 0) > MAX_ENTRIES:
            raise RuntimeError("document_limit")

    def _folder(self, tree, path: str, depth: int) -> Iterator[File]:
        scope = self.context.scope
        settings = self.context.settings
        prefix = path + "\\" if path else ""
        origin = f"smb://{settings.host}:{settings.port}"
        base = origin + quote(f"/{scope.share}/" + prefix.replace("\\", "/"))

        # Keep each ancestor open without share-delete during descent.
        with ExitStack() as stack:
            try:
                directory = stack.enter_context(_open(tree, path, directory=True))
                entries = _entries(directory, scope, self._listed)
                if self._personal and depth:
                    # A denial on a later page invalidates the entire folder.
                    entries = list(entries)
            except (exceptions.AccessDenied, exceptions.NoSuchFile, PermissionError):
                # Samba can report NoSuchFile when the reader cannot traverse the folder.
                if self._personal and depth:
                    return
                raise
            for entry in entries:
                if isinstance(entry, str):
                    if depth >= MAX_DEPTH:
                        raise RuntimeError("smb_invalid_listing")
                    yield from self._folder(tree, prefix + entry, depth + 1)
                    continue
                name, identity, version = entry
                # Invalid UTF-16 must not alias a valid UTF-8 name with the same bytes.
                suffix = "%FF" + name.hex() if isinstance(name, bytes) else quote(name)
                uri = base + suffix
                root = "smb:" + hashlib.sha256(uri.encode()).hexdigest()
                if version is None or len(uri) > MAX_URI_BYTES:
                    yield BlockedFile(root, "smb-file", ItemError("smb_invalid_entry"))
                    continue
                size, changed, written = version
                file = _PersonalFile if self._personal else _File
                yield file(
                    root,
                    "smb-file",
                    uri,
                    name,
                    project=scope.share,
                    version=f"{identity}:{size}:{changed.isoformat()}:{written.isoformat()}",
                    size=size,
                    read=partial(
                        _read,
                        tree,
                        prefix + name,
                        version,
                        reopen=scope.include_subfolders and self._primary is not None,
                    ),
                )
