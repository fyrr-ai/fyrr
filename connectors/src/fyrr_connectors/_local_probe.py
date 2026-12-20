"""Standard library only. Run after dropping credentials, without site imports."""

import hashlib
import json
import os
import stat
import sys
from datetime import UTC, datetime
from pathlib import Path


def _mtime(fd: int) -> datetime | None:
    try:
        return datetime.fromtimestamp(os.fstat(fd).st_mtime, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


def _open(path: str, flags: int) -> int:
    # Traverse from / under this account. Never inherit a directory descriptor
    # from the writer or follow a replaced path component.
    absolute = Path(path).absolute()
    directory = os.open("/", os.O_DIRECTORY)
    try:
        for part in absolute.parts[1:-1]:
            child = os.open(part, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            os.close(directory)
            directory = child
        fd = os.open(absolute.name, flags | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory)
    finally:
        os.close(directory)
    if not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise PermissionError
    return fd


def read(
    path: Path,
    limit: int,
    extract: bool,
    metadata: bool,
    markdown: bool,
    readers: tuple[str, ...] = (),
    *,
    sync: bool = True,
) -> tuple[str, bytearray | None, datetime | None]:
    fingerprint = hashlib.sha256(b"documents-v1\0" if extract else b"")
    # Moving an ID to another URI republishes it.
    for token in [*sorted(readers), path.absolute().as_uri()]:
        encoded = token.encode("utf-8")
        fingerprint.update(len(encoded).to_bytes(8, "big"))
        fingerprint.update(encoded)
    data: bytearray | None = bytearray()
    with open(path, "rb", opener=_open if sync else None) as stream:
        while piece := stream.read(65536):
            fingerprint.update(piece)
            if data is not None and len(data) + len(piece) <= limit:
                data.extend(piece)
            else:
                data = None
        updated_at = _mtime(stream.fileno()) if metadata else None
    if metadata or markdown:
        timestamp = updated_at.isoformat(timespec="microseconds") if updated_at else "none"
        tag = f"v1:meta={int(metadata)}:md={int(markdown)}:mtime={timestamp}".encode()
        fingerprint.update(len(tag).to_bytes(8, "big"))
        fingerprint.update(tag)
    return fingerprint.hexdigest(), data, updated_at


if __name__ == "__main__":
    uid, gid, groups, limit, metadata, markdown, files = json.load(sys.stdin)
    if (
        uid <= 0
        or os.getresuid() != (uid, uid, uid)
        or os.getresgid() != (gid, gid, gid)
        or not set(os.getgroups()).issubset(groups)
    ):
        sys.exit(1)
    # A Python binary with file capabilities could bypass file ACLs.
    status = Path("/proc/self/status").read_text()
    if int(next(line.split()[1] for line in status.splitlines() if line.startswith("CapEff:")), 16):
        sys.exit(1)
    for name, extract in files:
        try:
            revision, body, _ = read(Path(name), limit, extract, metadata, markdown)
            print(revision if body is not None else "-")
        except OSError:
            print("-")
