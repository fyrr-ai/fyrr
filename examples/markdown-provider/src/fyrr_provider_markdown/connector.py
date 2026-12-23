"""Markdown files in a local directory, as a fixed connection.

Content: one document per file, ordered by (modification time, path), in
batches of at most `batch_size` and the writer's row and byte limits; the
cursor after a batch is the place, `mtime_ns:path`, of the newest file sent so
far, so a later sync resumes after it. A file that was renamed, or copied or
put back with its time, can have a place before the cursor: it is sent if fyrr
does not have its revision. One that is gone when it is read is skipped.
A file without text (empty or headings only) is sent as a delete; one whose
row alone is over a batch's bytes is sent as an invalid document (a single
`"\\0"` section), which fyrr quarantines. Front-matter values and headings
are cut to the metadata limits (1,024 bytes, 32 labels), control characters
becoming spaces; lines end only at `\\n`, `\\r\\n` and `\\r`. A file
without a title or heading takes its stem, then its root ID. A directory over
the attribute limit, or with surrounding whitespace, gets no
`markdown.directory` attribute; a file whose URI is over 4,096 bytes is sent
as an invalid document. Removed files
are not seen by content syncs; the full-ID listing (reconcile) lists every
file in scope, in parts within the writer's limits, and is complete, so fyrr
derives them.
A file whose path is not a valid root ID (surrounding whitespace, control
characters, over 512 bytes) is skipped by both, as it was never stored.
Unavailable roots, directory symlinks and enumeration failures refuse the read.
"""

from __future__ import annotations

import hashlib
import os
import re
import stat
import unicodedata
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from pathlib import Path, PurePath
from urllib.parse import quote

from fyrr_connectors import (
    ConfigModel,
    Connector,
    ContentBatch,
    ContentBatcher,
    ContractViolation,
    Delete,
    ListingBatch,
    Location,
    Metadata,
    Section,
    Upsert,
    setting,
)
from fyrr_connectors.validate import (
    MAX_ATTRIBUTE_BYTES,
    MAX_ID_BYTES,
    MAX_LABELS,
    MAX_METADATA_VALUE_BYTES,
    MAX_URI_BYTES,
    check_text,
)


class Settings(ConfigModel):
    """How files are read."""

    max_file_bytes: int = setting(
        description="Files larger than this are skipped.", default=1 << 20, minimum=1
    )
    batch_size: int = setting(
        description="Documents per batch.", default=100, minimum=1, maximum=10_000
    )


class Scope(ConfigModel):
    """Which files are synced."""

    root: str = setting(description="Directory to read.")
    pattern: str = setting(
        description="Nonempty relative file glob below the root.", default="**/*.md"
    )

    def __post_init__(self) -> None:
        if (
            not self.pattern
            or "\0" in self.pattern
            or self.pattern.endswith("/")
            or Path(self.pattern).is_absolute()
            or ".." in Path(self.pattern).parts
        ):
            raise ValueError("scope_pattern_invalid")


def _matches(parts: tuple[str, ...], pattern: tuple[str, ...]) -> bool:
    """`PurePath.full_match`, which needs Python 3.13: `*` stays inside one
    path part and a `**` part matches any number of parts."""
    if not pattern:
        return not parts
    if pattern == ("**",):
        return bool(parts)
    if pattern[0] == "**":
        return any(_matches(parts[skip:], pattern[1:]) for skip in range(len(parts) + 1))
    return bool(parts) and fnmatchcase(parts[0], pattern[0]) and _matches(parts[1:], pattern[1:])


def _is_root_id(relative: str) -> bool:
    try:
        check_text("root_id", relative, MAX_ID_BYTES)
    except (ContractViolation, UnicodeEncodeError):
        return False
    return True


def _fit(value: str) -> str | None:
    """A display value as the contract takes it: control characters become
    spaces, the value is cut on a character boundary and stripped."""
    spaced = "".join(" " if unicodedata.category(c) == "Cc" else c for c in value)
    return spaced.encode()[:MAX_METADATA_VALUE_BYTES].decode("utf-8", "ignore").strip() or None


def _lines(text: str) -> list[str]:
    """Lines split at Markdown line endings only; `str.splitlines` also splits
    at form feeds, vertical tabs and other separators inside a line."""
    return re.split(r"\r\n|\r|\n", text)


def _front_matter(text: str) -> tuple[dict[str, str], str]:
    if not text.startswith("---\n"):
        return {}, text
    head, separator, body = text[4:].partition("\n---\n")
    if not separator:
        return {}, text
    fields = {}
    for line in _lines(head):
        key, _, value = line.partition(":")
        if key.strip() and value.strip():
            fields[key.strip().lower()] = value.strip()
    return fields, body


def _sections(body: str) -> list[Section]:
    sections: list[Section] = []
    heading: str | None = None
    lines: list[str] = []

    def flush() -> None:
        text = "\n".join(lines).strip()
        if text:
            label = _fit(heading) if heading else None
            location = Location(kind="heading", label=label) if label else None
            sections.append(Section(text=text, location=location))

    for line in _lines(body):
        if line.startswith("#"):
            flush()
            heading = line.lstrip("#").strip() or None
            lines = []
        else:
            lines.append(line)
    flush()
    return sections


class MarkdownConnector(Connector[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _files(self) -> list[tuple[int, str, Path, str | None]]:
        """The files in scope, oldest first: modification time, root ID, path, and
        the file's URI unless it is a symlink, whose target is resolved as it is
        read. No directory below the root is a symlink, so a file's URI is its
        path below the resolved root."""
        root = Path(self.context.scope.root)
        if not root.is_dir():
            raise ValueError("source_unavailable")
        pattern = PurePath(self.context.scope.pattern).parts

        def unavailable(error: OSError) -> None:
            raise error

        found = []
        try:
            resolved = root.resolve()
            for parent, directories, names in os.walk(root, onerror=unavailable):
                # `os.walk` lists a directory symlink with the directories, not
                # the files; it must still refuse the read.
                for name in (*directories, *names):
                    path = Path(parent, name)
                    relative = path.relative_to(root)
                    try:
                        # One `lstat`, which stands for the `stat` of a file that is
                        # not a symlink.
                        own: os.stat_result | None = path.lstat()
                    except OSError:
                        own = None
                    linked = own is not None and stat.S_ISLNK(own.st_mode)
                    if linked and stat.S_ISDIR(path.stat().st_mode):
                        raise ValueError("source_unavailable")
                    if not _matches(relative.parts, pattern) or not _is_root_id(
                        relative.as_posix()
                    ):
                        continue
                    info = own if own is not None and not linked else path.stat()
                    if (
                        stat.S_ISREG(info.st_mode)
                        and info.st_size <= self.context.settings.max_file_bytes
                    ):
                        uri = None if linked else (resolved / relative).as_uri()
                        found.append((info.st_mtime_ns, relative.as_posix(), path, uri))
        except OSError as error:
            raise ValueError("source_unavailable") from error
        return sorted(found)

    def _document(self, relative: str, path: Path, uri: str | None) -> Upsert | Delete:
        # Read with one open and one `fstat`, which gives the modification time
        # after the read, as a `stat` of the path did.
        descriptor = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
        try:
            chunks = []
            while chunk := os.read(descriptor, 1 << 20):
                chunks.append(chunk)
            raw = b"".join(chunks)
            try:
                info: os.stat_result | None = os.fstat(descriptor)
            except OSError:
                info = None
        finally:
            os.close(descriptor)
        fields, body = _front_matter(raw.decode("utf-8", errors="replace"))
        sections = _sections(body)
        if not sections:
            # A file without text (empty, or headings only) is no document;
            # deleting it removes what an earlier version of it published.
            return Delete(root_id=relative)
        # Front matter is cut to the metadata limits, as the bundled connectors
        # cut theirs: a value over them would refuse the whole read.
        title = _fit(fields.get("title", ""))
        if title is None and sections[0].location is not None:
            title = sections[0].location.label
        # A stem such as "notes " is not a title as it stands; the root ID is one.
        title = title or _fit(path.stem) or relative
        labels = [label for part in fields.get("labels", "").split(",") if (label := _fit(part))]
        try:
            if info is None:
                raise OSError
            modified: datetime | None = datetime.fromtimestamp(info.st_mtime, tz=UTC)
        except (OverflowError, OSError, ValueError):
            # A modification time no datetime holds (before year 1, after 9999) is
            # no reason to refuse the read: the document goes without `updated_at`.
            modified = None
        # A directory that is no attribute value as it stands has none: a cut
        # value would name another directory in a filter.
        directory = f"markdown.directory={Path(relative).parent.as_posix()}"
        fits = len(directory.encode()) <= MAX_ATTRIBUTE_BYTES and directory == directory.strip()
        uri = uri or path.resolve().as_uri()
        if len(uri.encode()) > MAX_URI_BYTES:
            # A file below a root too deep for a URI cannot be linked to: it is sent
            # as an invalid document, which fyrr quarantines, under a URI of its
            # root ID (at most 512 bytes, three when quoted), so later files sync.
            uri = "markdown-dir:" + quote(relative)
            sections = [Section(text="\0")]
        return Upsert(
            root_id=relative,
            source_revision="sha256:" + hashlib.sha256(raw).hexdigest(),
            metadata=Metadata(
                source_uri=uri,
                source_type="markdown.file",
                title=title,
                author=_fit(fields.get("author", "")),
                labels=labels[:MAX_LABELS],
                updated_at=modified,
            ),
            attributes=[directory] if fits else [],
            sections=sections,
        )

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        after: tuple[int, str] | None = None
        if cursor:
            cursor_mtime, _, relative = cursor.partition(":")
            after = (int(cursor_mtime), relative)
        # A batch holds at most `batch_size` changes and the writer's limits.
        batcher = ContentBatcher(self.context.limits, max_rows=self.context.settings.batch_size)
        last = cursor or ""
        files = self._files()
        lookup = self.context.lookup_revisions
        known = lookup([relative for _, relative, _, _ in files]) if after and lookup else {}
        for mtime, relative, path, uri in files:
            older = after is not None and (mtime, relative) <= after
            if older and lookup is None:
                continue
            try:
                change = self._document(relative, path, uri)
            except (FileNotFoundError, NotADirectoryError, IsADirectoryError):
                continue
            if older and known.get(relative) == change.source_revision:
                continue
            encoded = batcher.encode(change)
            if batcher.oversized(encoded) and isinstance(change, Upsert):
                # Its own row is over a batch, say of many short sections: it is sent
                # as an invalid document, which fyrr quarantines, keeping its last
                # good revision, so later files still sync.
                change = replace(change, sections=[Section(text="\0")])
                encoded = batcher.encode(change)
            if not batcher.fits(encoded):
                yield ContentBatch(changes=batcher.take()[1], cursor=last)
            batcher.add(encoded)
            if not older:
                last = f"{mtime}:{relative}"
            if batcher.full:
                yield ContentBatch(changes=batcher.take()[1], cursor=last)
        if batcher:
            yield ContentBatch(changes=batcher.take()[1], cursor=last)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        roots = (relative for _, relative, _, _ in self._files())
        yield from self.listing_batches(cursor, roots, lambda: True)
