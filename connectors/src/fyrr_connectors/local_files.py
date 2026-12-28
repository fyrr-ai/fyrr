"""Local text acquisition; durable revisions are supplied by the Rust worker."""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import unicodedata
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from fnmatch import fnmatchcase
from html import unescape
from pathlib import Path
from urllib.parse import unquote_to_bytes, urlsplit

from . import _local_probe
from ._files import FORMATS, HTML, FileScope, file_sections, file_text, require_documents
from ._local_probe import SUBTITLES, named_revision
from ._snapshot import MAX_ENTRIES, Grant, SyncedSnapshot
from .arrow import Delete, Location, Metadata, Section, Upsert, rows_to_json
from .config import ConfigError, ConfigModel, setting
from .connector import ContentBatch, ContentBatcher, ListingBatch, _scan_batches
from .validate import MAX_ID_BYTES, MAX_METADATA_VALUE_BYTES, MAX_URI_BYTES, check_text

# Extracted text keeps tabs and line boundaries; other C0 controls become spaces.
_CONTROLS = {code: " " for code in range(32) if code not in (9, 10, 13)}
_MARKDOWN = frozenset({".md", ".markdown"})
_LINES = re.compile(r"\r\n|\r|\n")
_FRONTMATTER_TITLE = re.compile(r"^title[ \t]*:(.*)$")
_YAML_BLOCK_SCALARS = frozenset({"|", ">", "|-", ">-", "|+", ">+"})
_FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
_ATX_HEADING = re.compile(r"^ {0,3}(#{1,6})(?:[ \t]+(.*))?$")
_HEX = frozenset("0123456789abcdefABCDEF")
_STAMP = (
    r"-?(?:[0-9]{1,4}:[0-9]{1,2}:[0-9]{1,2}(?:[.,][0-9]{1,9})?|[0-9]{1,2}:[0-9]{1,2}[.,][0-9]{1,9})"
)
_CUE = re.compile(rf"[ \t]*({_STAMP})[ \t]*-->[ \t]*({_STAMP})(?:[ \t]|$)")
_BROKEN_CUE = re.compile(r"[ \t]*-?[0-9]+:[0-9]+[:.,][0-9:., \t]*-{1,3}>[ \t]*-?[0-9]")
_ENTITY = re.compile(r"&#?[a-zA-Z0-9]{1,32};")
_VOICE = re.compile(r"<v(?:\.[^\s<>]*)?[ \t]+([^\s<>][^<>]*)>")
_TAG = re.compile(
    r"</?(?:[bcisu]|rt|ruby)(?:\.[^\s<>]*)?>|</?(?:font|lang|v)(?:[.\s][^<>]*)?>"
    r"|<[0-9:.]+>|\{\\[^{}]*\}",
    re.IGNORECASE,
)
_SECTION_SECONDS = 30
_CUE_GAP_SECONDS = 0.1


class LocalProfile(ConfigModel):
    username: str = setting(
        description="Local login name", pattern=r"^[a-zA-Z_][a-zA-Z0-9._-]{0,63}$"
    )
    uid: int = setting(description="Matching non-root Unix user ID", minimum=1, maximum=4294967294)


class LocalFilesSettings(ConfigModel):
    """Local file metadata, Markdown sections and local access profiles."""

    metadata: bool = setting(
        description="Index the file name and populate title and updated_at",
        default=False,
    )
    markdown_sections: bool = setting(
        description="Split Markdown files into heading-delimited sections",
        default=False,
    )

    personal_folder: str = setting(
        description="Device and inode of the private MCP folder to mirror, separated by a colon",
        default="",
        pattern=r"^([0-9]+:[0-9]+)?$",
    )
    profiles: list[LocalProfile] = setting(
        description="Local accounts to check for effective access in sync mode",
        default_factory=list,
        max_items=256,
    )

    def __post_init__(self):
        if len({profile.uid for profile in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")


class LocalFilesScope(FileScope):
    """Directory roots and relative include/exclude patterns for local files."""

    paths: list[str] = setting(description="Directory roots", min_items=1)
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
    """A contract-valid metadata/location string: Cc controls become spaces and
    lone surrogates `?`, cut on a UTF-8 codepoint boundary and stripped, or None
    when empty."""
    spaced = "".join(" " if unicodedata.category(ch) == "Cc" else ch for ch in value)
    return spaced.encode("utf-8", "replace")[:max_bytes].decode("utf-8", "ignore").strip() or None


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


def _frontmatter(lines: list[str]) -> tuple[str | None, int, bool]:
    """Return the title, body start and whether the title occurs literally in the YAML."""
    if not lines or lines[0].rstrip(" \t") != "---":
        return None, 0, False
    end: int | None = None
    for index in range(1, len(lines)):
        if lines[index].rstrip(" \t") in ("---", "..."):
            end = index
            break
    if end is None:
        return None, 0, False
    for line in lines[1:end]:
        match = _FRONTMATTER_TITLE.match(line)
        if match is not None:
            title = _yaml_scalar(match.group(1))
            if title is not None:
                return title, end + 1, title in match.group(1)
    return None, end + 1, False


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


def _name_words(value: str) -> str:
    """Compare a file name with a heading written with spaces instead of separators."""
    return re.sub(r"[\s_-]+", " ", value.lower()).strip()


def _composed(name: str) -> str:
    """macOS writes an accent in a name as a character of its own; a query does not.
    Letters that normalization takes apart, such as Devanagari क़, stay as they are."""
    composed = unicodedata.normalize("NFC", name)
    return min(name, composed, key=lambda text: len(text.encode("utf-8", "replace")))


def _prepend_name(change: Upsert, name: str, limit: int) -> Upsert:
    """Keep the original text if adding the name would exceed the text limit."""
    prefix = f"{name}\n\n"
    sections = change.sections
    if len(prefix.encode()) + sum(len(section.text.encode()) for section in sections) <= limit:
        first = replace(sections[0], text=prefix + sections[0].text)
        return replace(
            change,
            source_revision=named_revision(change.source_revision),
            sections=[first, *sections[1:]],
        )
    return change


def _markdown(
    text: str, stem: str | None, *, split_sections: bool
) -> tuple[str | None, list[Section], str | None]:
    """Return the title, sections and the file name still missing from the text."""
    all_lines = _LINES.split(text)
    if all_lines and all_lines[0].startswith("\ufeff"):
        all_lines[0] = all_lines[0].removeprefix("\ufeff")
    fm_title, body_start, literal_title = _frontmatter(all_lines)
    first_h1: str | None = None
    first_line = ""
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
        if stem and not first_line:
            first_line = heading[1] if heading else line.strip()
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

    if has_heading:
        flush()
    else:
        sections = [Section(text=text)]

    if stem is None:
        return None, sections, None
    indexed_title = fm_title if literal_title else first_h1
    name = _fit(stem)
    title = fm_title or first_h1 or name
    if name and _name_words(name) in (
        _name_words(indexed_title or ""),
        _name_words(first_line),
    ):
        name = None
    return title, sections, name


def _seconds(stamp: str) -> float:
    total = 0.0
    for part in stamp.replace(",", ".").split(":"):
        total = total * 60 + float(part)
    return 0.0 if stamp.startswith("-") else total


def _subtitles(text: str, *, vtt: bool) -> list[Section] | None:
    text = text.lstrip("\ufeff").replace("\r\r\n", "\n")
    if not text.strip():
        return []
    lines = _LINES.split(text)
    if vtt and not re.match(r"WEBVTT(?:[ \t]|$)", lines[0]):
        return None
    cues: list[tuple[float, float, list[str]]] = []
    reading = numbered = ignored = False
    stray: list[str] = []
    before = ""
    for line in lines:
        if match := _CUE.match(line):
            if numbered:
                cues[-1][2].pop()
            if stray and before.strip():
                stray.pop()
            cues.append((_seconds(match[1]), _seconds(match[2]), []))
            reading, numbered = True, False
        elif _BROKEN_CUE.match(line):
            return None
        elif reading:
            if line:
                spoken = _TAG.sub("", _VOICE.sub(r"\1: ", line))
                spoken = _ENTITY.sub(lambda entity: unescape(entity[0]), spoken)
                cues[-1][2].append(spoken.strip())
            elif vtt:
                reading = False
            numbered = line.strip().isdigit() and not before.strip()
        elif line.strip():
            if not before.strip():
                ignored = line.startswith(("WEBVTT", "NOTE", "STYLE", "REGION"))
            if not ignored:
                stray.append(line)
        before = line
    if not cues and not vtt:
        return None
    sections: list[tuple[int, list[str]]] = []
    shown_until, shown = -1.0, set[str]()
    for start, end, words in sorted(cues, key=lambda cue: cue[0]):
        fresh = [line for line in words if line and line not in shown]
        rolling = start <= shown_until + _CUE_GAP_SECONDS and (
            fresh or end - start < _CUE_GAP_SECONDS
        )
        for line in fresh if rolling else filter(None, words):
            if not sections or int(start) - sections[-1][0] >= _SECTION_SECONDS:
                sections.append((int(start), []))
            sections[-1][1].append(line)
        shown_until, shown = end, set(words)
    if stray and not sections:
        return None
    return [
        Section(
            text="\n".join([f"[{label}]", *spoken]),
            location=Location(kind="time", label=label, index=start),
        )
        for start, spoken in sections
        for label in [f"{start // 3600}:{start % 3600 // 60:02}:{start % 60:02}"]
    ]


def _personal_root(base: Path, expected: str) -> int:
    """Check the directory we actually opened, including search permission."""
    handle = os.open(base, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.stat(".", dir_fd=handle)
        if f"{info.st_dev}:{info.st_ino}" != expected:
            raise OSError("folder replaced")
        return handle
    except OSError:
        os.close(handle)
        raise


def _walk(
    base: Path,
    skip_dir: Callable[[tuple[str, ...]], bool] | None = None,
    *,
    personal: tuple[Path, int] | None = None,
) -> Iterator[Path]:
    """The regular files beneath `base`, in name order, a directory's own files
    before its subdirectories. Links are not followed, not even a directory
    replaced by one before the walk descends into it. Directories matched by
    `skip_dir` are pruned before being opened. A directory or entry that
    vanishes, or stops being a directory, is skipped. Any other entry that
    cannot be listed or classified fails the walk with `source_unavailable`: a
    file the walk misses would be deleted. Personal folders omit denied entries
    but still require a readable root."""
    stack: list[tuple[Path, tuple[str, ...]]] = [(base, ())]
    while stack:
        directory, rel_parts = stack.pop()
        try:
            flags = os.O_RDONLY | os.O_DIRECTORY
            if personal:
                handle = _local_probe._open(str(directory), flags, root=personal)
            else:
                handle = os.open(directory, flags if directory is base else flags | os.O_NOFOLLOW)
        except OSError as error:
            gone = isinstance(error, FileNotFoundError | NotADirectoryError)
            if directory is not base and (
                gone
                or error.errno == errno.ELOOP
                or (personal and isinstance(error, PermissionError))
            ):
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
                    except PermissionError:
                        if not personal:
                            raise
        except OSError as error:
            if personal and directory is not base and isinstance(error, PermissionError):
                continue
            raise ValueError("source_unavailable") from error
        finally:
            os.close(handle)
        yield from files
        stack.extend(reversed(children))


def _root_id(relative: str) -> str:
    """The relative path, or its digest when the contract refuses the path as an
    ID: a name can hold any byte but NUL and `/`, and a path 4,096 bytes."""
    try:
        check_text("root_id", relative, MAX_ID_BYTES)
    except ValueError:  # Also UnicodeEncodeError: the name is not UTF-8.
        # A relative path never holds `//`, so the digest is no other file's ID.
        return "sha256//" + hashlib.sha256(os.fsencode(relative)).hexdigest()
    return relative


class LocalFiles(SyncedSnapshot[LocalFilesSettings, LocalFilesScope]):
    Settings = LocalFilesSettings
    Scope = LocalFilesScope

    @contextmanager
    def _scan_root(self) -> Iterator[tuple[Path, int] | None]:
        expected = self.context.settings.personal_folder
        if not expected:
            yield None
            return
        (directory,) = self.context.scope.paths
        base = Path(directory)
        try:
            handle = _personal_root(base, expected)
        except OSError as error:
            raise ValueError("source_unavailable") from error
        try:
            yield base, handle
        finally:
            os.close(handle)

    def _files(self, personal: tuple[Path, int] | None) -> Iterator[tuple[str, Path]]:
        scope = self.context.scope
        assert isinstance(scope, LocalFilesScope)
        excludes = _compile_excludes(
            [pattern.casefold() for pattern in scope.exclude] if personal else scope.exclude
        )

        def match_parts(parts: tuple[str, ...]) -> tuple[str, ...]:
            return tuple(part.casefold() for part in parts) if personal else parts

        def skip_dir(parts: tuple[str, ...]) -> bool:
            parts = match_parts(parts)
            return any(pattern.matches_dir(parts) for pattern in excludes)

        for index, directory in enumerate(scope.paths):
            base = Path(directory)
            if personal:
                walked = _walk(base, skip_dir, personal=personal)
            else:
                walked = _walk(base, skip_dir) if excludes else _walk(base)
            for path in walked:
                relative = path.relative_to(base)
                if not any(
                    relative.match(p) or relative.match(p.removeprefix("**/"))
                    for p in scope.include
                ):
                    continue
                parts = match_parts(relative.parts)
                if excludes and any(pattern.matches_file(parts) for pattern in excludes):
                    continue
                if len(path.absolute().as_uri()) > MAX_URI_BYTES:
                    continue
                root = str(relative) if len(scope.paths) == 1 else f"{index}/{relative}"
                yield _root_id(root), path

    def _empty_roots(self) -> set[int]:
        """The configured roots that hold no entry at all, or are gone. An unmounted
        disk and a folder created for a mistyped mount look like an emptied folder."""
        empty = set()
        personal = self.context.settings.personal_folder
        for index, directory in enumerate(self.context.scope.paths):
            try:
                if personal:
                    os.close(_personal_root(Path(directory), personal))
                    continue
                with os.scandir(directory) as entries:
                    if next(entries, None) is not None:
                        continue
            except OSError as error:
                if personal:
                    raise ValueError("source_unavailable") from error
            empty.add(index)
        return empty

    def _gone(self, found: set[str], empty: set[int]) -> Iterator[str]:
        """The live documents this walk did not find. Fails after the last one if an
        empty root may hold others: `empty` are the roots empty before the walk, and
        an ID that names no other root may be of any of them."""
        if not self.context.next_revisions:
            if self.context.settings.personal_folder:
                self._empty_roots()
            return
        # A disk can also go away during the walk, which then skips its files.
        empty = empty | self._empty_roots()
        paths = len(self.context.scope.paths)
        filled = {str(index) for index in range(paths) if paths > 1 and index not in empty}
        held = False
        while revisions := self.context.next_revisions():
            missing = [root for root, _ in revisions if root not in found]
            if not missing:
                continue
            if self.context.lookup_revisions is None:
                raise ValueError("local_files_revision_view_unavailable")
            # A delete still pending in the view has no revision.
            live = self.context.lookup_revisions(missing)
            for root in missing:
                if live.get(root) is None:
                    continue
                if empty and root.split("/", 1)[0] not in filled:
                    held = True
                else:
                    yield root
        if held:
            raise ValueError("local_files_root_empty")

    _blank = 0

    def _without_text(self) -> int:
        return self._blank

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        self._blank = 0
        batcher = ContentBatcher(self.context.limits, max_rows=256)
        with self._scan_root() as anchor:
            changes = self._content(cursor, batcher, skip_denied=anchor is not None, anchor=anchor)
            yield from _scan_batches(changes, batcher, cursor)

    def _content(
        self,
        cursor: str | None,
        batcher: ContentBatcher,
        *,
        skip_denied: bool,
        prove_published: bool = False,
        anchor: tuple[Path, int] | None = None,
    ) -> Iterator[ContentBatch]:
        if self.context.permissions not in ("fixed", "sync"):
            raise ValueError("fixed_readers_required")
        readers = self.context.readers if self.context.permissions == "fixed" else ()
        settings = self.context.settings
        assert isinstance(settings, LocalFilesSettings)
        if self.context.scope.include_documents:
            require_documents()
        limit = self.context.limits.document_max_bytes
        width = min(256, self.context.limits.max_rows)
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

        def hand(
            change: Upsert | Delete,
            name: str | None = None,
            known: dict[str, str] | None = None,
            html_proof: tuple[str, bytearray] | None = None,
        ) -> Iterator[ContentBatch]:
            candidate = (
                _prepend_name(change, name, limit)
                if name and isinstance(change, Upsert)
                else change
            )
            encoded = batcher.encode(candidate) if candidate is not change else None
            if (
                encoded is None
                or batcher.oversized(encoded)
                or not self._fits_preparation(encoded, known)
            ):
                # Even an identical replacement costs the bytes of its prior revision.
                if known and known.get(change.root_id) == change.source_revision:
                    return
                encoded = batcher.encode(change)
                if (
                    html_proof is not None
                    and isinstance(change, Upsert)
                    and batcher.oversized(encoded)
                ):
                    # Only the rendered row could have fit. Replay it before denying a reader.
                    reserve = len(name.encode()) + 2 if name else 0
                    rendered = file_sections(*html_proof, limit, reserve=reserve)
                    if rendered:
                        encoded = batcher.encode(replace(change, sections=rendered))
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
        empty = set() if anchor else self._empty_roots()
        page: list[tuple[str, Path]] = []
        files = iter(self._files(anchor))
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
                suffix = path.suffix.lower()
                extract = self.context.scope.include_documents and suffix in FORMATS
                # HTML was ordinary UTF-8. Keep its digest and prove the original bytes.
                html = suffix in HTML
                try:
                    revision, data, updated_at = _local_probe.read(
                        path,
                        limit,
                        extract,
                        settings.metadata,
                        settings.markdown_sections,
                        readers,
                        sync=self.context.permissions == "sync",
                        root=anchor,
                    )
                except FileNotFoundError:
                    continue
                except PermissionError:
                    if skip_denied:
                        continue
                    raise
                found.add(root)
                # Even an unnamed HTML revision may contain markup only. Keep
                # that layout until an edit, including on full reads.
                if html and known.get(root) == revision:
                    continue
                # Reconsider a v1 file on each scan: the name may now fit.
                unchanged = known.get(root) == (
                    named_revision(revision) if settings.metadata else revision
                )
                # Older writers could publish whitespace without metadata. Any
                # printable ASCII character above space rules it out without
                # decoding and normalizing the whole unchanged file.
                if unchanged and (
                    extract or settings.metadata or (data and re.search(rb"[!-~]", data))
                ):
                    continue
                stem = _composed(path.stem) if settings.metadata else None
                title = _fit(stem) if stem else None
                parsed: list[Section] | None = None
                text: str | None
                if data is None:
                    text = None
                elif extract and prove_published:
                    # Check the original text budget. An unchanged published revision
                    # may predate the repeated page and heading labels.
                    text = file_text(path.name, data, limit)
                elif extract or (html and not prove_published):
                    # Leave room for the optional name that hand() adds after checking budgets.
                    reserve = len(title.encode()) + 2 if title else 0
                    parsed = file_sections(path.name, data, limit, reserve=reserve)
                    text = parsed[0].text if parsed else ""
                else:
                    try:
                        # Normalize extracted text, never the bytes used for source revisions.
                        # Keep tabs and line boundaries; replace other C0 controls
                        # with spaces so words on either side do not concatenate.
                        text = data.decode("utf-8").translate(_CONTROLS)
                    except UnicodeDecodeError:
                        text = None
                if text and path.suffix.lower() in SUBTITLES:
                    parsed = _subtitles(text, vtt=path.suffix.lower() == ".vtt")
                    text = text if parsed else None if parsed is None else ""
                if text is not None and not text.lstrip("\ufeff").strip():
                    self._blank += 1
                    found.remove(root)
                    continue
                if unchanged:
                    continue
                if (
                    text is not None
                    and path.suffix.lower() in _MARKDOWN
                    and (settings.metadata or settings.markdown_sections)
                ):
                    title, sections, name = _markdown(
                        text, stem, split_sections=settings.markdown_sections
                    )
                else:
                    sections = parsed or [Section(text=text or "\0")]
                    name = title if text is not None and text != "\0" else None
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
                        readers=readers,
                        permission_revision="fyrr:require-proof:v1"
                        if self.context.permissions == "sync"
                        else None,
                    ),
                    name,
                    known,
                    html_proof=(path.name, data)
                    if html and prove_published and data is not None
                    else None,
                )
        try:
            for root in self._gone(found, empty):
                yield from hand(Delete(root_id=root))
        except ValueError:
            # The deletes in the other roots are certain.
            if batcher:
                yield batch()
            raise
        if batcher:
            yield batch()

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        def walk() -> Iterator[str]:
            found: set[str] = set()
            empty = set() if anchor else self._empty_roots()
            for root, path in self._files(anchor):
                if anchor:
                    try:
                        os.close(_local_probe._open(str(path), os.O_RDONLY, root=anchor))
                    except (FileNotFoundError, PermissionError):
                        continue
                found.add(root)
                yield root
            # A complete listing deletes what it does not name.
            if empty or self._empty_roots():
                for _ in self._gone(found, empty):
                    pass

        with self._scan_root() as anchor:
            yield from self.listing_batches(cursor, walk(), lambda: True)

    def access(self) -> dict[str, Grant]:
        settings = self.context.settings
        if not settings.profiles:
            return {}
        if sys.platform != "darwin" and not sys.platform.startswith("linux"):
            raise ValueError("local_permissions_require_linux")
        import fcntl
        import pwd

        # Replay extraction and batch limits without the skip-unchanged filter.
        # A quarantined replacement must never authorize the previous content.
        scan = LocalFiles(replace(self.context, lookup_revisions=None, next_revisions=None))
        files = []
        current = {}
        try:
            batcher = ContentBatcher(self.context.limits, max_rows=256)
            for batch in scan._content(
                None, batcher, skip_denied=True, prove_published=bool(self.context.next_revisions)
            ):
                for row in rows_to_json(batch.changes):
                    root, revision = row["root_id"], row["source_revision"]
                    if self.context.next_revisions:
                        # Preparation may have omitted the name to fit a replacement.
                        # Prove the same bytes and bind the grant to the published form.
                        published = self._known.get(root)
                        if not published or named_revision(published) != named_revision(revision):
                            continue
                        revision = published
                    if any("\0" in section["text"] for section in row["sections"]):
                        continue
                    uri = urlsplit(row["metadata"]["source_uri"])
                    # The probe runs in UTF-8 mode, whatever the locale of this process.
                    path = unquote_to_bytes(uri.path).decode("utf-8", "surrogateescape")
                    files.append(
                        (
                            path,
                            self.context.scope.include_documents
                            and Path(path).suffix.lower() in FORMATS,
                        )
                    )
                    current[root] = revision
                    if len(files) > MAX_ENTRIES:
                        raise ValueError("revision_limit")
        except ValueError as error:
            if isinstance(error.__cause__, PermissionError):
                return {}
            raise
        if not files:
            return {}
        grants: dict[str, list[str]] = {}
        code = Path(_local_probe.__file__).read_text()
        for profile in settings.profiles:
            try:
                account = pwd.getpwnam(profile.username)
            except KeyError:
                continue
            if (
                account.pw_uid != profile.uid
                or account.pw_name != profile.username
                or not profile.uid
            ):
                continue
            groups = os.getgrouplist(profile.username, account.pw_gid)
            switch = os.geteuid() != profile.uid
            # Drop credentials before exec. The probe verifies them, starts
            # without site, inherited environment or writer descriptors and
            # gets paths through stdin. Never send the expected revisions.
            try:
                # One hex SHA-256 digest and a newline per file. On Darwin,
                # cap the anonymous file before the isolated probe runs.
                size = 65 * len(files)
                with (
                    tempfile.TemporaryFile(buffering=0)
                    if sys.platform == "darwin"
                    else os.fdopen(
                        os.memfd_create("local-probe", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING),
                        "w+b",
                        buffering=0,
                    )
                ) as output:
                    fd = output.fileno()
                    script = code
                    if sys.platform == "darwin":
                        script = (
                            "import resource\n"
                            f"resource.setrlimit(resource.RLIMIT_FSIZE, ({size}, {size}))\n" + code
                        )
                    else:
                        os.ftruncate(fd, size)
                        # Some standalone Python builds omit these Linux UAPI constants.
                        fcntl.fcntl(
                            fd,
                            getattr(fcntl, "F_ADD_SEALS", 1033),
                            getattr(fcntl, "F_SEAL_GROW", 4),
                        )
                    probe = subprocess.run(
                        [sys.executable, "-I", "-S", "-c", script],
                        user=profile.uid if switch else None,
                        group=account.pw_gid if switch else None,
                        extra_groups=groups if switch else None,
                        cwd="/",
                        env={},
                        timeout=60,
                        stdout=output,
                        stderr=subprocess.DEVNULL,
                        input=json.dumps(
                            [
                                profile.uid,
                                account.pw_gid,
                                groups,
                                self.context.limits.document_max_bytes,
                                settings.metadata,
                                settings.markdown_sections,
                                files,
                            ]
                        ).encode(),
                    )
                    data = os.pread(fd, size, 0).rstrip(b"\0")
            except (OSError, subprocess.TimeoutExpired, ValueError):
                # CPython rejects an extra_groups list longer than NGROUPS_MAX.
                continue
            if probe.returncode or not data.isascii() or not data.endswith(b"\n"):
                continue
            revisions = data[:-1].decode("ascii").split("\n")
            if len(revisions) != len(files) or any(
                not re.fullmatch(r"[a-f0-9]{64}|-", line) for line in revisions
            ):
                continue
            for (root, revision), observed in zip(current.items(), revisions, strict=True):
                if observed != "-" and revision in (observed, named_revision(observed)):
                    grants.setdefault(root, []).append(
                        f"usr:local-files:{self.context.source_id}:{profile.uid}:{profile.username}"
                    )
        return {root: Grant(current[root], tuple(sorted(users))) for root, users in grants.items()}
