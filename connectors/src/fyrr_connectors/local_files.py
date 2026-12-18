"""Local text acquisition; durable revisions are supplied by the Rust worker."""

from __future__ import annotations

import errno
import hashlib
import os
import re
import unicodedata
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from pathlib import Path

from .arrow import Delete, Location, Metadata, Section, Upsert
from .config import ConfigModel, setting
from .connector import Connector, ContentBatch, ContentBatcher, ListingBatch
from .validate import MAX_METADATA_VALUE_BYTES

# Extracted text keeps tabs and line boundaries; other C0 controls become spaces.
_CONTROLS = {code: " " for code in range(32) if code not in (9, 10, 13)}
_MARKDOWN = frozenset({".md", ".markdown"})
_LINES = re.compile(r"\r\n|\r|\n")
_FRONTMATTER_TITLE = re.compile(r"^title[ \t]*:(.*)$")
_YAML_BLOCK_SCALARS = frozenset({"|", ">", "|-", ">-", "|+", ">+"})
_FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
_ATX_HEADING = re.compile(r"^ {0,3}(#{1,6})(?:[ \t]+(.*))?$")
_HEX = frozenset("0123456789abcdefABCDEF")


class LocalFilesSettings(ConfigModel):
    """Optional metadata and Markdown section extraction for local files."""

    metadata: bool = setting(
        description="Populate title and updated_at from file contents and mtime",
        default=False,
    )
    markdown_sections: bool = setting(
        description="Split Markdown files into heading-delimited sections",
        default=False,
    )


class LocalFilesScope(ConfigModel):
    """Directory roots and relative include/exclude patterns for local files."""

    paths: list[str] = setting(description="Text roots", min_items=1)
    include: list[str] = setting(description="Relative patterns", default_factory=lambda: ["**/*"])
    exclude: list[str] = setting(description="Relative patterns to skip", default_factory=list)


@dataclass(frozen=True)
class _Pattern:
    """A compiled relative exclude glob pattern over POSIX path segments."""

    parts: tuple[str, ...]
    file_parts: tuple[str, ...]
    dir_only: bool

    @classmethod
    def parse(cls, raw: str) -> _Pattern | None:
        anchored = raw.startswith("/")
        dir_only = raw.endswith("/")
        cleaned = raw.strip("/")
        raw_parts = [part for part in cleaned.split("/") if part and part != "."]
        if not raw_parts:
            return None
        if not anchored and "/" not in cleaned:
            raw_parts = ["**", *raw_parts]
        # Collapse adjacent `**` so matching stays linear in pattern length.
        parts_list: list[str] = []
        for part in raw_parts:
            if part == "**" and parts_list and parts_list[-1] == "**":
                continue
            parts_list.append(part)
        parts = tuple(parts_list)
        file_parts = (*parts, "*") if parts[-1] == "**" else parts
        return cls(parts=parts, file_parts=file_parts, dir_only=dir_only)

    def matches_file(self, parts: tuple[str, ...]) -> bool:
        return not self.dir_only and _match_parts(parts, self.file_parts)

    def matches_dir(self, parts: tuple[str, ...]) -> bool:
        return _match_parts(parts, self.parts)


def _match_parts(parts: tuple[str, ...], pattern: tuple[str, ...]) -> bool:
    """Match path segments against glob segments; `**` matches zero or more segments."""

    def expand(states: set[int]) -> set[int]:
        changed = True
        while changed:
            changed = False
            for idx in list(states):
                if idx < len(pattern) and pattern[idx] == "**" and idx + 1 not in states:
                    states.add(idx + 1)
                    changed = True
        return states

    states = expand({0})
    for part in parts:
        nxt: set[int] = set()
        for idx in states:
            if idx >= len(pattern):
                continue
            token = pattern[idx]
            if token == "**":
                nxt.add(idx)
            elif fnmatchcase(part, token):
                nxt.add(idx + 1)
        if not nxt:
            return False
        states = expand(nxt)
    return len(pattern) in states


def _compile_excludes(raw_patterns: list[str] | tuple[str, ...]) -> tuple[_Pattern, ...]:
    compiled = []
    for raw in raw_patterns:
        pattern = _Pattern.parse(raw)
        if pattern is not None:
            compiled.append(pattern)
    return tuple(compiled)


def _fit(value: str, max_bytes: int = MAX_METADATA_VALUE_BYTES) -> str | None:
    """A contract-valid metadata/location string: Cc controls become spaces,
    cut on a UTF-8 codepoint boundary and stripped, or None when empty."""
    spaced = "".join(" " if unicodedata.category(ch) == "Cc" else ch for ch in value)
    return spaced.encode("utf-8")[:max_bytes].decode("utf-8", "ignore").strip() or None


def _mtime(fd: int) -> datetime | None:
    try:
        return datetime.fromtimestamp(os.fstat(fd).st_mtime, tz=UTC)
    except (OverflowError, OSError, ValueError):
        return None


def _decode_double_quoted(value: str) -> str | None:
    chars: list[str] = []
    i = 1
    while i < len(value):
        ch = value[i]
        if ch == "\\" and i + 1 < len(value):
            nxt = value[i + 1]
            if nxt in ("u", "U"):
                width = 4 if nxt == "u" else 8
                digits = value[i + 2 : i + 2 + width]
                if len(digits) == width and all(d in _HEX for d in digits):
                    code = int(digits, 16)
                    if 0 <= code <= 0x10FFFF and not (0xD800 <= code <= 0xDFFF):
                        chars.append(chr(code))
                        i += 2 + width
                        continue
            chars.append(
                {"n": " ", "r": " ", "t": " ", '"': '"', "\\": "\\", "/": "/", "0": " "}.get(
                    nxt, nxt
                )
            )
            i += 2
            continue
        if ch == '"':
            trailing = value[i + 1 :].strip()
            if not trailing or trailing.startswith("#"):
                return _fit("".join(chars))
            return None
        chars.append(ch)
        i += 1
    return None


def _strip_inline_comment(value: str) -> str:
    """Strip an unquoted YAML inline `# comment` preceded by whitespace in O(n)."""
    index = value.find("#")
    while index != -1:
        if index > 0 and value[index - 1] in (" ", "\t"):
            return value[:index].rstrip(" \t")
        index = value.find("#", index + 1)
    return value


def _yaml_scalar(raw: str) -> str | None:
    value = raw.strip()
    if not value or value.startswith(("#", "[", "{")) or value in _YAML_BLOCK_SCALARS:
        return None
    if value.startswith('"'):
        return _decode_double_quoted(value)
    if value.startswith("'"):
        chars: list[str] = []
        i = 1
        while i < len(value):
            ch = value[i]
            if ch == "'":
                if i + 1 < len(value) and value[i + 1] == "'":
                    chars.append("'")
                    i += 2
                    continue
                trailing = value[i + 1 :].strip()
                if not trailing or trailing.startswith("#"):
                    return _fit("".join(chars))
                return None
            chars.append(ch)
            i += 1
        return None
    stripped = _strip_inline_comment(value).strip()
    if not stripped or stripped in _YAML_BLOCK_SCALARS:
        return None
    return _fit(stripped)


def _frontmatter(lines: list[str]) -> tuple[str | None, int]:
    """Return `(title, body_start)` if `lines` opens with YAML frontmatter."""
    if not lines or lines[0].rstrip(" \t") != "---":
        return None, 0
    end: int | None = None
    for index in range(1, len(lines)):
        if lines[index].rstrip(" \t") in ("---", "..."):
            end = index
            break
    if end is None:
        return None, 0
    title: str | None = None
    for line in lines[1:end]:
        match = _FRONTMATTER_TITLE.match(line)
        if match is not None:
            title = _yaml_scalar(match.group(1))
            if title is not None:
                break
    return title, end + 1


def _atx_heading(line: str) -> tuple[int, str] | None:
    """CommonMark ATX heading `(level, text)` or None in O(n) time."""
    trimmed = line.rstrip(" \t")
    match = _ATX_HEADING.match(trimmed)
    if match is None:
        return None
    level = len(match.group(1))
    body = (match.group(2) or "").lstrip(" \t")
    if body:
        without_hashes = body.rstrip("#")
        if not without_hashes:
            body = ""
        elif len(without_hashes) < len(body) and without_hashes[-1] in (" ", "\t"):
            body = without_hashes.rstrip(" \t")
    return level, body


def _markdown_lines(lines: Iterable[str]) -> Iterator[tuple[str, tuple[int, str] | None]]:
    """Yield `(line, heading)` outside CommonMark fenced code blocks."""
    opened: str | None = None
    for line in lines:
        fence = _FENCE.match(line)
        if opened is not None:
            if (
                fence is not None
                and fence.group(1)[0] == opened[0]
                and len(fence.group(1)) >= len(opened)
                and not fence.group(2).strip(" \t")
            ):
                opened = None
            yield line, None
        elif fence is not None and not (fence.group(1)[0] == "`" and "`" in fence.group(2)):
            opened = fence.group(1)
            yield line, None
        else:
            yield line, _atx_heading(line)


def _markdown(
    text: str, stem: str, *, want_title: bool, split_sections: bool
) -> tuple[str | None, list[Section]]:
    """Extract optional title and optional heading-delimited sections from Markdown."""
    all_lines = _LINES.split(text)
    if all_lines and all_lines[0].startswith("\ufeff"):
        all_lines[0] = all_lines[0].removeprefix("\ufeff")
    fm_title, body_start = _frontmatter(all_lines)
    first_h1: str | None = None
    has_heading = False
    sections: list[Section] = []
    buffer: list[str] = list(all_lines[:body_start])
    current_label: str | None = None
    in_heading = False

    def flush() -> None:
        body = "\n".join(buffer).strip()
        if not body:
            return
        location = (
            Location(kind="heading", label=current_label, index=len(sections))
            if in_heading
            else None
        )
        sections.append(Section(text=body, location=location))

    for line, heading in _markdown_lines(all_lines[body_start:]):
        if heading is not None:
            level, raw_label = heading
            label = _fit(raw_label)
            if first_h1 is None and level == 1 and label is not None:
                first_h1 = label
            if split_sections:
                flush()
                has_heading = True
                in_heading = True
                current_label = label
                buffer = [line]
        elif split_sections:
            buffer.append(line)

    title = (fm_title or first_h1 or _fit(stem)) if want_title else None
    if not split_sections or not has_heading:
        return title, [Section(text=text)]
    flush()
    return title, sections or [Section(text=text)]


def _walk(base: Path, skip_dir: Callable[[tuple[str, ...]], bool] | None = None) -> Iterator[Path]:
    """The regular files beneath `base`, in name order, a directory's own files
    before its subdirectories. Links are not followed, not even a directory
    replaced by one before the walk descends into it. Directories matched by
    `skip_dir` are pruned before being opened. A directory or entry that
    vanishes, or stops being a directory, is skipped. Any other entry that
    cannot be listed or classified fails the walk with `source_unavailable`: a
    file the walk misses would be deleted."""
    stack: list[tuple[Path, tuple[str, ...]]] = [(base, ())]
    while stack:
        directory, rel_parts = stack.pop()
        try:
            flags = os.O_RDONLY | os.O_DIRECTORY
            handle = os.open(directory, flags if directory is base else flags | os.O_NOFOLLOW)
        except OSError as error:
            gone = isinstance(error, FileNotFoundError | NotADirectoryError)
            if directory is not base and (gone or error.errno == errno.ELOOP):
                continue
            raise ValueError("source_unavailable") from error
        files: list[Path] = []
        children: list[tuple[Path, tuple[str, ...]]] = []
        try:
            with os.scandir(handle) as entries:
                for entry in sorted(entries, key=lambda entry: entry.name):
                    try:
                        if entry.is_symlink():
                            continue
                        if entry.is_dir(follow_symlinks=False):
                            child_parts = (*rel_parts, entry.name)
                            if skip_dir is None or not skip_dir(child_parts):
                                children.append((directory / entry.name, child_parts))
                        elif entry.is_file(follow_symlinks=False):
                            files.append(directory / entry.name)
                    except FileNotFoundError:
                        continue
        except OSError as error:
            raise ValueError("source_unavailable") from error
        finally:
            os.close(handle)
        yield from files
        stack.extend(reversed(children))


class LocalFiles(Connector[LocalFilesSettings, LocalFilesScope]):
    Settings = LocalFilesSettings
    Scope = LocalFilesScope

    def _files(self) -> Iterator[tuple[str, Path]]:
        scope = self.context.scope
        assert isinstance(scope, LocalFilesScope)
        excludes = _compile_excludes(scope.exclude)
        skip_dir = (
            (lambda parts: any(pattern.matches_dir(parts) for pattern in excludes))
            if excludes
            else None
        )
        for index, directory in enumerate(scope.paths):
            base = Path(directory)
            if not base.is_dir():
                raise ValueError("source_unavailable")

            walked = _walk(base) if skip_dir is None else _walk(base, skip_dir)
            for path in walked:
                relative = path.relative_to(base)
                if not any(
                    relative.match(p) or relative.match(p.removeprefix("**/"))
                    for p in scope.include
                ):
                    continue
                if excludes and any(pattern.matches_file(relative.parts) for pattern in excludes):
                    continue
                root = str(relative) if len(scope.paths) == 1 else f"{index}/{relative}"
                yield root, path

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        settings = self.context.settings
        assert isinstance(settings, LocalFilesSettings)
        width = min(256, self.context.limits.max_rows)
        batcher = ContentBatcher(self.context.limits, max_rows=width)
        batch_number = 0

        def batch() -> ContentBatch:
            nonlocal batch_number
            batch_number += 1
            changes, rows = batcher.take()
            fingerprint = hashlib.sha256()
            fingerprint.update((cursor or "").encode())
            fingerprint.update(str(batch_number).encode())
            for change in changes:
                fingerprint.update(change.root_id.encode())
                fingerprint.update((change.source_revision or "delete").encode())
            return ContentBatch(changes=rows, cursor=fingerprint.hexdigest())

        def hand(change: Upsert | Delete) -> Iterator[ContentBatch]:
            encoded = batcher.encode(change)
            if batcher.oversized(encoded) and isinstance(change, Upsert):
                # Its own row is over a batch: quarantined, as a file over the text limit is.
                change = replace(change, sections=[Section(text="\0")])
                encoded = batcher.encode(change)
                if batcher.oversized(encoded):
                    change = replace(
                        change,
                        metadata=replace(change.metadata, title=None, updated_at=None),
                    )
                    encoded = batcher.encode(change)
            if not batcher.fits(encoded):
                yield batch()
            batcher.add(encoded)
            if batcher.full:
                yield batch()

        # The IDs this walk found. Every other ID the revision view holds is
        # deleted, whatever form the roots gave it when it was written.
        found: set[str] = set()
        page: list[tuple[str, Path]] = []
        files = iter(self._files())
        while True:
            page.clear()
            for _ in range(width):
                item = next(files, None)
                if item is None:
                    break
                page.append(item)
            if not page:
                break
            known = (
                self.context.lookup_revisions([root for root, _ in page])
                if self.context.lookup_revisions
                else {}
            )
            for root, path in page:
                source_uri = path.absolute().as_uri()
                fingerprint = hashlib.sha256()
                # The URI is part of the revision: a root that moves to
                # another path under the same ID is republished.
                for token in [*sorted(self.context.readers), source_uri]:
                    encoded = token.encode("utf-8")
                    fingerprint.update(len(encoded).to_bytes(8, "big"))
                    fingerprint.update(encoded)
                data = bytearray()
                oversized = False
                try:
                    stream = path.open("rb")
                except FileNotFoundError:
                    # Gone since the walk listed it: deleted below like any other.
                    continue
                with stream:
                    while piece := stream.read(65536):
                        fingerprint.update(piece)
                        if len(data) + len(piece) <= self.context.limits.document_max_bytes:
                            data.extend(piece)
                        else:
                            oversized = True
                    updated_at = _mtime(stream.fileno()) if settings.metadata else None
                # Default settings keep the original raw-bytes revision formula;
                # opt-in extraction hashes its mode and mtime so metadata and
                # section changes always advance source_revision.
                if settings.metadata or settings.markdown_sections:
                    mtime_tag = (
                        updated_at.isoformat(timespec="microseconds")
                        if updated_at is not None
                        else "none"
                    )
                    tag = (
                        f"v1:meta={int(settings.metadata)}:"
                        f"md={int(settings.markdown_sections)}:mtime={mtime_tag}"
                    ).encode()
                    fingerprint.update(len(tag).to_bytes(8, "big"))
                    fingerprint.update(tag)
                found.add(root)
                revision = fingerprint.hexdigest()
                if known.get(root) == revision:
                    continue
                text: str | None
                if oversized:
                    text = None
                else:
                    try:
                        # Normalize extracted text, never the bytes used for source revisions.
                        # Keep tabs and line boundaries; replace other C0 controls
                        # with spaces so words on either side do not concatenate.
                        text = data.decode("utf-8").translate(_CONTROLS)
                    except UnicodeDecodeError:
                        text = None
                if text is None:
                    title = _fit(path.stem) if settings.metadata else None
                    sections = [Section(text="\0")]
                elif path.suffix.lower() in _MARKDOWN and (
                    settings.metadata or settings.markdown_sections
                ):
                    title, sections = _markdown(
                        text,
                        path.stem,
                        want_title=settings.metadata,
                        split_sections=settings.markdown_sections,
                    )
                else:
                    title = _fit(path.stem) if settings.metadata else None
                    sections = [Section(text=text)]
                yield from hand(
                    Upsert(
                        root_id=root,
                        source_revision=revision,
                        metadata=Metadata(
                            source_uri=source_uri,
                            source_type="local-files",
                            title=title,
                            updated_at=updated_at,
                        ),
                        sections=sections,
                        readers=self.context.readers,
                    )
                )
        if self.context.next_revisions:
            while revisions := self.context.next_revisions():
                missing = [root for root, _ in revisions if root not in found]
                if not missing:
                    continue
                if self.context.lookup_revisions is None:
                    raise ValueError("local_files_revision_view_unavailable")
                # A delete still pending in the view has no revision.
                live = self.context.lookup_revisions(missing)
                for root in missing:
                    if live.get(root) is not None:
                        yield from hand(Delete(root_id=root))
        if batcher:
            yield batch()

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        yield from self.listing_batches(cursor, (root for root, _ in self._files()), lambda: True)
