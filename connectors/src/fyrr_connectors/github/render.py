"""Pure bounded text and source metadata; no patches or attachments."""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from dataclasses import asdict, dataclass, replace
from pathlib import PurePosixPath
from typing import Any
from urllib.parse import quote

from .. import markdown
from .._filters import attributes, numeric_account
from .._filters import name as field_name
from ..arrow import Location, Metadata, Section
from ..local_files import _FRONTMATTER_TITLE, _frontmatter, _strip_inline_comment
from ..validate import MAX_ATTRIBUTES, MAX_LABELS, MAX_METADATA_VALUE_BYTES
from .client import instant
from .feeds import ConversationRef, Repository
from .tree import SOURCE, FileRef

FORMAT = "1"
#: How a file becomes sections; a new value republishes every file once. GitLab, Gitea
#: and Forgejo share it, and their permission sync hides a file until it is read again.
FILE_FORMAT = "3"
#: The same for the source files of GitHub, which `code_sections` cuts.
SOURCE_FORMAT = "4"
#: Include the short SHA as a separate term for the default analyzer.
COMMIT_FORMAT = "2"
#: The files split at their Markdown headings; any other file is one section.
MARKDOWN = {".md", ".markdown"}
#: The bytes of one piece of a source file. A smaller piece ranks closer to the
#: place a question asks about and costs more rows and vectors.
PIECE_BYTES = 1024
#: The writer stores a longer section as several records and cuts it itself.
MAX_RECORD_BYTES = 16384
#: White space that could fill a piece of its own.
GAP = re.compile(rf"(\s{{{PIECE_BYTES},}})")


class InvalidDocument(Exception):
    def __init__(self):
        super().__init__("github_document_invalid")


def text(value: object, limit: int) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        raise InvalidDocument
    try:
        size = len(value.encode("utf-8"))
    except UnicodeError:
        raise InvalidDocument from None
    if "\0" in value or size > limit:
        raise InvalidDocument
    return value


def fit(value: str, max_bytes: int = MAX_METADATA_VALUE_BYTES) -> str | None:
    """A display value in the form the contract accepts: control characters
    become spaces, the value is cut on a character boundary and stripped."""
    spaced = "".join(" " if unicodedata.category(c) == "Cc" else c for c in value)
    return spaced.encode()[:max_bytes].decode("utf-8", "ignore").strip() or None


@dataclass(frozen=True)
class Rendered:
    metadata: Metadata
    sections: list[Section]
    revision: str
    attributes: tuple[str, ...] = ()
    author: str | None = None
    assignees: tuple[str | None, ...] = ()


def finish(
    metadata: Metadata, sections: list[Section], facts: object, limit: int, *, by_id: bool = False
) -> Rendered:
    if sum(len(section.text.encode()) for section in sections) > limit:
        raise InvalidDocument
    # The revision covers what a section was before it could carry a vector.
    parts = [{k: v for k, v in asdict(s).items() if k != "vector"} for s in sections]
    fields = asdict(metadata)
    if by_id:
        # Project and comment URLs follow a rename on the next edit. A rename
        # alone does not change the conversation in an installation sweep.
        fields.pop("project")
        uri = fields.pop("source_uri")
        for part in parts[1:]:
            location = part["location"]
            location["label"] = location["label"].removeprefix(uri)
    body = [FORMAT, fields, parts, facts]
    revision = hashlib.sha256(
        json.dumps(body, sort_keys=True, default=str, separators=(",", ":")).encode()
    ).hexdigest()
    return Rendered(metadata, sections, revision)


def opening(parent: dict[str, Any], limit: int) -> str:
    """The first section's text: the title on its own line above the body."""
    title = text(parent.get("title"), min(limit, 4096))
    body = text(parent.get("body"), limit)
    return text(f"{title}\n\n{body}" if title and body else title or body, limit)


def byline(part: dict[str, Any]) -> str:
    """`login (association):` for a comment, review or inline comment. The
    association is GitHub's statement about the account, not a permission."""
    login = text(part.get("login"), 320)
    if login in ("", "ghost"):
        return "unknown:"
    association = text(part.get("association"), 64).lower()
    return f"{login} ({association}):" if association else f"{login}:"


def conversation(
    repo: Repository,
    ref: ConversationRef,
    parent: dict[str, Any],
    parts: list[dict[str, Any]],
    limit: int,
    *,
    by_id: bool = False,
    known: str | None = None,
) -> Rendered:
    uri = f"https://github.com/{repo.name}/{'pull' if ref.kind == 'pr' else 'issues'}/{ref.number}"
    title = text(parent.get("title"), min(limit, 4096))
    sections = [
        Section(
            text=opening(parent, limit),
            location=Location(kind="heading", label=fit(title[:512]), index=0),
        )
    ]
    size = len(sections[0].text.encode())
    stamps = [instant(parent.get("updated_at"))]
    # A review has no `created_at`: it is placed when it was submitted.
    for part in sorted(
        parts,
        key=lambda item: (
            item.get("created_at") or item.get("submitted_at") or "",
            item["kind"],
            item["id"],
        ),
    ):
        body = text(part.get("body"), limit)
        body = f"{byline(part)}\n{body}" if body else byline(part)
        size += len(body.encode())
        if size > limit:
            raise InvalidDocument
        anchor = {
            "comment": "issuecomment-",
            "review": "pullrequestreview-",
            "inline": "discussion_r",
        }[part["kind"]]
        label = f"{uri}#{anchor}{part['id']}"
        if part.get("path") is not None:
            label += ": " + text(part["path"], 1024)
            line = part.get("line") or part.get("original_line")
            if isinstance(line, int) and line > 0:
                label += f":{line}"
        sections.append(
            Section(
                text=body,
                location=Location(kind="message", label=fit(label), index=len(sections)),
            )
        )
        stamps.append(instant(part.get("updated_at") or part.get("submitted_at")))
    user = parent.get("user")
    author = fit(text(user.get("login"), 320)) if isinstance(user, dict) else None
    labels = parent.get("labels", [])
    if not isinstance(labels, list) or len(labels) > 256:
        raise InvalidDocument
    # Issues also accept plain names. Preserve order when dropping duplicates
    # so unchanged conversations keep their revisions.
    names: dict[str, None] = {}
    for entry in labels:
        if isinstance(entry, dict):
            value = entry.get("name")
        elif ref.kind == "issue" and isinstance(entry, str):
            value = entry
        else:
            raise InvalidDocument
        if name := fit(text(value, 256)):
            names[name] = None
    metadata = Metadata(
        source_uri=uri,
        source_type="github-pr" if ref.kind == "pr" else "github-issue",
        title=fit(title),
        author=author,
        project=repo.name,
        status="merged" if parent.get("merged_at") else fit(text(parent.get("state"), 32)),
        labels=tuple(names)[:MAX_LABELS],
        created_at=instant(parent.get("created_at")),
        updated_at=max((stamp for stamp in stamps if stamp is not None), default=None),
        connector_map={"repository_id": repo.id, "object_id": ref.id, "number": ref.number},
    )
    rendered = finish(
        metadata,
        sections,
        [
            [part["kind"], part["id"], part.get("state")]
            for part in sorted(parts, key=lambda part: (part["kind"], part["id"]))
        ],
        limit,
        by_id=by_id,
    )
    kind = "pull request" if ref.kind == "pr" else field_name(parent.get("type"), "name") or "issue"
    assignees = parent.get("assignees")
    if not isinstance(assignees, list):
        assignees = [parent.get("assignee")]
    logins = sorted({login for user in assignees if (login := field_name(user, "login"))})
    filters = attributes(type=kind) + tuple(
        label for login in logins[: MAX_ATTRIBUTES - 1] for label in attributes(assignee=login)
    )
    # Keep a pre-attribute revision until the conversation changes. From
    # then on, assignments and type can change even at the same updated_at.
    revision = rendered.revision
    if known != revision:
        revision = hashlib.sha256(json.dumps([revision, filters]).encode()).hexdigest()
    return replace(
        rendered,
        revision=revision,
        attributes=filters,
        author=numeric_account("github.com", user),
        assignees=tuple(numeric_account("github.com", item) for item in assignees),
    )


def _literal_title(lines: list[str], title: str) -> bool:
    """Compare the raw title scalar, excluding YAML comments and other keys."""
    for line in lines:
        if match := _FRONTMATTER_TITLE.match(line):
            raw = match[1].strip()
            if raw.startswith(("'", '"')):
                raw = raw[1:].partition(raw[0])[0].strip()
            else:
                raw = _strip_inline_comment(raw)
            if raw == title:
                return True
    return False


def _path_prefix(path: PurePosixPath, title: str | None, first_line: str) -> str:
    """Keep the directory searchable when Markdown already names the file."""

    def words(value: str) -> str:
        # The tokenizer lowercases one character at a time, even for Greek final sigma.
        # Keep İ distinct from a literal i plus U+0307, which can split a token.
        lower = "".join(c if c == "İ" else c.lower() for c in value)
        return re.sub(r"[\s_-]+", " ", lower).strip()

    labels = {words(title or ""), words(first_line)} - {""}
    if words(str(path)) in labels or words(str(path).removesuffix(path.suffix)) in labels:
        return ""
    if words(path.name) in labels or words(path.stem) in labels:
        return str(path.parent)
    return str(path)


def file_sections(path: str, source: str, limit: int) -> list[Section]:
    sections: list[Section] = []
    buffer: list[str] = []
    start = 1
    heading = path
    name = PurePosixPath(path)
    split = name.suffix.lower() in MARKDOWN
    lines = source.removeprefix("\ufeff").splitlines()
    document_title, body_start = _frontmatter(lines)[:2] if split else (None, 0)
    if document_title and not _literal_title(lines[1:body_start], document_title):
        document_title = None
    first_line = ""

    def flush() -> None:
        chunk = "\n".join(buffer)
        if chunk.strip():
            sections.append(
                Section(
                    text=chunk,
                    location=Location(
                        kind="heading", label=fit(f"{heading} (line {start})"), index=start
                    ),
                )
            )

    for ordinal, (line, title, _) in enumerate(markdown.lines(lines), 1):
        if split and ordinal > body_start:
            if not first_line:
                first_line = title or line.strip()
            if not document_title and title and line.startswith(("# ", "#\t")):
                document_title = title
        if split and title is not None and buffer:
            flush()
            buffer = []
            start, heading = ordinal, line.lstrip("# ")[:512]
        buffer.append(line)
    flush()
    if not sections:
        return []
    prefix = _path_prefix(name, document_title, first_line) if split else path
    if prefix and len(prefix.encode()) + 2 + sum(len(s.text.encode()) for s in sections) <= limit:
        first = sections[0]
        sections[0] = replace(first, text=f"{prefix}\n\n{first.text}")
    return sections


def cut(source: str) -> list[str]:
    """Cut after a blank line, else after a line, a sentence or a word, in the
    second half of the piece. The pieces join to the exact source."""
    data, start = source.encode(), 0
    result: list[str] = []
    while start < len(data):
        head = data[start : start + PIECE_BYTES]
        if start + PIECE_BYTES < len(data):
            # Do not end inside a character.
            head = head.decode("utf-8", "ignore").encode()
            for marks in ((b"\n\n", b"\n\r\n"), (b"\n",), (b". ",), (b" ",)):
                end = max(at + len(mark) if (at := head.rfind(mark)) >= 0 else 0 for mark in marks)
                if end > len(head) // 2:
                    head = head[:end]
                    break
        piece = head.decode()
        if result and not (piece.strip() and result[-1].strip()):
            # An embedding service can refuse a text without a word.
            result[-1] += piece
        else:
            result.append(piece)
        start += len(head)
    return result


def pieces(header: str, source: str) -> list[str]:
    """The source in short pieces, the first below the header. An embedding service can
    refuse a record without text. So long white space goes to the text on both sides, and
    gets records of its own only if it is longer than two records."""

    def size(text: str) -> int:
        return len(text.encode())

    first, *rest = GAP.split(source)
    result = cut(first) or [""]
    result[0] = header + result[0]
    for gap, text in zip(rest[::2], rest[1::2], strict=True):
        last, after = result.pop(), cut(text) or [""]
        room = MAX_RECORD_BYTES * (bool(last.strip()) + bool(text))
        # The last character of a record may not fit.
        if size(last + gap + after[0]) > room - 4:
            # One character on each side leaves the most room for the white space.
            if last[-1:].strip() and last[:-1].strip():
                result.append(last[:-1])
                last = last[-1]
            if text[1:].strip():
                after = [text[0], *cut(text[1:])]
        if last.strip():
            fits = gap.encode()[: MAX_RECORD_BYTES - size(last)].decode("utf-8", "ignore")
            result.append(last + fits)
            gap = gap[len(fits) :]
        while size(gap + after[0]) > MAX_RECORD_BYTES:
            result.append(gap.encode()[:MAX_RECORD_BYTES].decode("utf-8", "ignore"))
            gap = gap[len(result[-1]) :]
        after[0] = gap + after[0]
        result += filter(None, after)
    return result


def is_source(path: str) -> bool:
    return PurePosixPath(path).suffix.lower() in SOURCE


def code_sections(path: str, source: str, limit: int) -> list[Section]:
    """The exact bytes of a source file, so that `fyrr context read` can check them
    against the blob ID. Only the path above the first piece is added."""
    if not source.removeprefix("\ufeff").strip():
        return []
    header = f"{path}\n\n"
    if len(header.encode()) + len(source.encode()) > limit:
        header = ""
    # The path is not part of the file, whose lines are counted here.
    sections, line = [], 1 - header.count("\n")
    for number, piece in enumerate(pieces(header, source), 1):
        # The writer stores the line with the record. Pieces of one long line share
        # it, so their number keeps the locations apart.
        location = Location(kind="line", label=f"piece {number}", index=max(line, 1))
        sections.append(Section(text=piece, location=location))
        line += piece.count("\n")
    return sections


def file(
    repo: Repository, ref: FileRef, data: bytes, commit: dict[str, Any] | None, limit: int
) -> Rendered:
    try:
        source = text(data.decode("utf-8"), limit)
    except UnicodeError:
        raise InvalidDocument from None
    cut = code_sections if is_source(ref.path) else file_sections
    sections = cut(ref.path, source, limit)
    facts = commit.get("commit") if isinstance(commit, dict) else None
    author = facts.get("author") if isinstance(facts, dict) else None
    committer = facts.get("committer") if isinstance(facts, dict) else None
    metadata = Metadata(
        source_uri=f"https://github.com/{repo.name}/blob/{ref.commit}/{quote(ref.path, safe='/')}",
        source_type="github-file",
        title=fit(ref.path),
        project=repo.name,
        author=fit(text(author.get("name"), 320)) if isinstance(author, dict) else None,
        updated_at=instant(committer.get("date")) if isinstance(committer, dict) else None,
        connector_map={
            "repository_id": repo.id,
            "branch": ref.branch,
            "path": ref.path,
            "blob_sha": ref.blob,
            "commit_sha": ref.commit,
        },
    )
    return replace(
        finish(metadata, sections, ref.blob, limit),
        author=numeric_account(
            "github.com", commit.get("author") if isinstance(commit, dict) else None
        ),
    )


def commit(
    repo: Repository,
    branch: str,
    key: str,
    message: str,
    paths: list[str],
    truncated: bool,
    limit: int,
) -> Rendered:
    body = "\n".join([key, key[:12], message, *paths])
    if truncated:
        body += "\n[Changed paths truncated]"
    metadata = Metadata(
        source_uri=f"https://github.com/{repo.name}/commit/{key}",
        source_type="github-commit",
        title=fit(message.partition("\n")[0]) or key,
        project=repo.name,
        connector_map={
            "repository_id": repo.id,
            "branch": branch,
            "commit_sha": key,
            "paths_truncated": truncated,
        },
    )
    return finish(metadata, [Section(text=text(body, limit))], key, limit)
