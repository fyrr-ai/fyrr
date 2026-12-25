"""Standard library only. Run after dropping credentials, without site imports."""

import hashlib
import json
import os
import stat
import sys
from datetime import UTC, datetime
from functools import partial
from pathlib import Path


def _mtime(fd: int) -> datetime | None:
    try:
        return datetime.fromtimestamp(os.fstat(fd).st_mtime, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


def _open(path: str, flags: int, *, root: tuple[Path, int] | None = None) -> int:
    # Traverse under this account without following replaced components. The
    # standalone permissions probe always starts at / after dropping credentials.
    search = os.O_DIRECTORY | os.O_NOFOLLOW
    if root is None:
        relative = Path(path).absolute().relative_to("/")
        directory = os.open("/", search)
    else:
        base, handle = root
        relative = Path(path).relative_to(base)
        directory = os.dup(handle)
    try:
        for part in relative.parts[:-1]:
            child = os.open(part, search, dir_fd=directory)
            os.close(directory)
            directory = child
        fd = os.open(relative.name or ".", flags | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=directory)
    finally:
        os.close(directory)
    if not flags & os.O_DIRECTORY and not stat.S_ISREG(os.fstat(fd).st_mode):
        os.close(fd)
        raise PermissionError
    return fd


def read(
    path: Path,
    limits: tuple[int, int, int, int],
    extract: bool,
    metadata: bool,
    markdown: bool,
    readers: tuple[str, ...] = (),
    *,
    sync: bool = True,
    root: tuple[Path, int] | None = None,
) -> tuple[str, bytearray | None, datetime | None]:
    limit, batch, change, record = limits
    fingerprint = hashlib.sha256(b"documents-v1\0" if extract else b"")
    # Moving an ID to another URI republishes it.
    for token in [*sorted(readers), path.absolute().as_uri()]:
        encoded = token.encode("utf-8")
        fingerprint.update(len(encoded).to_bytes(8, "big"))
        fingerprint.update(encoded)
    data: bytearray | None = bytearray()
    opener = partial(_open, root=root) if root is not None or sync else None
    with open(path, "rb", opener=opener) as stream:
        while piece := stream.read(65536):
            fingerprint.update(piece)
            if data is not None and len(data) + len(piece) <= limit:
                data.extend(piece)
            else:
                data = None
        updated_at = _mtime(stream.fileno()) if metadata else None
    if metadata or markdown:
        timestamp = updated_at.isoformat(timespec="microseconds") if updated_at else "none"
        # A larger budget can make room for a previously omitted file name.
        version = f"v2:{limit}:{batch}:{change}:{record}" if metadata else "v1"
        tag = f"{version}:meta={int(metadata)}:md={int(markdown)}:mtime={timestamp}".encode()
        fingerprint.update(len(tag).to_bytes(8, "big"))
        fingerprint.update(tag)
    return fingerprint.hexdigest(), data, updated_at


if __name__ == "__main__":
    uid, gid, groups, limits, metadata, markdown, files = json.load(sys.stdin)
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
            revision, body, _ = read(Path(name), limits, extract, metadata, markdown)
            print(revision if body is not None else "-")
        except OSError:
            print("-")
