"""Revision-local syntax. Offsets refer to the unmodified Git blob, including CRLF."""

from __future__ import annotations

import json
import re
import time
from functools import cache
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any

from ..arrow import Location, Section
from ..validate import MAX_CONNECTOR_MAP_BYTES

if TYPE_CHECKING:
    from tree_sitter import Language, Query

# Bump for grammar pins, detection, queries or section layout changes.
EXTRACTOR_VERSION = "ts-2"
PARSE_BYTES = 256 * 1024
SECTION_BYTES = 4096
_LANGUAGES = {
    ".rs": "rust",
    ".py": "python",
    ".pyi": "python",
    ".ts": "typescript",
    ".tsx": "tsx",
    ".kt": "kotlin",
    ".kts": "kotlin",
    ".cs": "csharp",
    ".php": "php",
    ".vue": "vue",
    ".js": "javascript",
    ".jsx": "jsx",
    ".c": "c",
    ".cpp": "cpp",
    ".hpp": "cpp",
    ".go": "go",
    ".java": "java",
    ".rb": "ruby",
    ".sh": "shell",
    ".sql": "sql",
    ".css": "css",
    ".toml": "toml",
    ".yaml": "yaml",
    ".yml": "yaml",
    ".json": "json",
}
# Definition nodes from the grammars' tags queries. Capture Rust functions
# once and distinguish methods by their enclosing declaration.
_TAGS = {
    "rust": """(function_item) @function (function_signature_item) @method
        (impl_item) @impl (struct_item) @struct (trait_item) @trait (mod_item) @module
        (union_item) @union (enum_item) @enum (type_item) @type (macro_definition) @macro""",
    "python": "(class_definition) @class (function_definition) @function",
    "typescript": """(class_declaration) @class (function_declaration) @function
        (abstract_class_declaration) @class (abstract_method_signature) @method
        (module) @module (internal_module) @module
        (method_definition) @method (interface_declaration) @interface
        (method_signature) @method (function_signature) @function
        (type_alias_declaration) @type (enum_declaration) @enum""",
}


def identify(path: str, prefix: bytes) -> str:
    name = PurePosixPath(path)
    if name.name == "Dockerfile":
        return "dockerfile"
    suffix = name.suffix.lower()
    if suffix == ".h":
        return "cpp" if re.search(rb"\b(namespace|template|class)\b", prefix) else "c"
    if suffix in _LANGUAGES:
        return _LANGUAGES[suffix]
    if prefix.startswith(b"#!"):
        line = prefix.partition(b"\n")[0]
        if re.search(rb"\bpython[0-9.]*\b", line):
            return "python"
        if re.search(rb"\b(ba|z)?sh\b", line):
            return "shell"
    return "unknown"


@cache
def _grammars() -> dict[str, tuple[Language, Query]]:
    try:
        import tree_sitter_python
        import tree_sitter_rust
        import tree_sitter_typescript
        from tree_sitter import Language, Query
    except ImportError:
        return {}
    result = {}
    for key, capsule in (
        ("rust", tree_sitter_rust.language()),
        ("python", tree_sitter_python.language()),
        ("typescript", tree_sitter_typescript.language_typescript()),
        ("tsx", tree_sitter_typescript.language_tsx()),
    ):
        language = Language(capsule)
        result[key] = language, Query(language, _TAGS["typescript" if key == "tsx" else key])
    return result


def version() -> str:
    return EXTRACTOR_VERSION if _grammars() else "text-" + EXTRACTOR_VERSION


def _definitions(data: bytes, language: str) -> tuple[dict[int, dict[str, Any]], str | None]:
    grammars = _grammars()
    if language not in grammars:
        return {}, "unsupported_grammar" if grammars else "missing_extra"
    if len(data) > PARSE_BYTES:
        return {}, "parse_limit"
    from tree_sitter import Parser, QueryCursor

    grammar, query = grammars[language]
    deadline = time.monotonic() + 0.25
    try:
        root = (
            Parser(grammar)
            .parse(
                lambda offset, _: data[offset : offset + 4096],
                progress_callback=lambda *_: time.monotonic() >= deadline,
            )
            .root_node
        )
    except ValueError:
        return {}, "parse_limit"
    if root.has_error:
        return {}, "incomplete_parse"
    cursor = QueryCursor(query, match_limit=1024)
    captures = cursor.captures(root, progress_callback=lambda _: time.monotonic() >= deadline)
    if (
        cursor.did_exceed_match_limit
        or time.monotonic() >= deadline
        or sum(map(len, captures.values())) > 512
    ):
        return {}, "parse_limit"
    nodes = sorted((n.start_byte, kind, n) for kind, group in captures.items() for n in group)
    symbols: dict[int, dict[str, Any]] = {}
    parents: list[tuple[int, str, str]] = []
    for start, kind, node in nodes:
        while parents and start >= parents[-1][0]:
            parents.pop()
        name = node.child_by_field_name("type" if kind == "impl" else "name")
        if not name or name.end_byte - name.start_byte > 256 or len(parents) >= 16:
            return {}, "symbol_limit"
        local = data[name.start_byte : name.end_byte].decode()
        parent = parents[-1][1] if parents else None
        if kind == "function" and parents and parents[-1][2] in {"impl", "trait", "class"}:
            kind = "method"
        qualified = f"{parent}.{local}" if parent else local
        parents.append((node.end_byte, qualified, kind))
        body = node.child_by_field_name("body")
        stop = body.start_byte if body else node.end_byte
        if stop - start > 768:
            return {}, "symbol_limit"
        symbols[start] = dict(
            qualified_name=qualified,
            kind=kind,
            signature=data[start:stop].decode().rstrip(),
            enclosing_symbol=parent,
            source_span=dict(
                start_byte=start,
                end_byte=node.end_byte,
                start_line=node.start_point.row + 1,
                end_line=node.end_point.row + int(node.end_point.column > 0),
            ),
        )
    return symbols, None


def extract(
    path: str, data: bytes | None, override: str, metadata: dict[str, Any]
) -> list[Section]:
    language = override or identify(path, (data or b"")[:1024])
    metadata.update(language=language, extractor_version=version())
    reason = None
    if data is None:
        reason = "size_limit"
    elif b"\0" in data:
        reason = "binary"
    else:
        try:
            data.decode()
        except UnicodeDecodeError:
            reason = "invalid_utf8"
    if reason:
        metadata.update(extraction_status="text_fallback", reason=reason)
        return [Section(text=reason, location=Location(kind="code_status"))]
    assert data is not None
    symbols, reason = _definitions(data, language)
    # Leave space for status and the writer's author account. Expose a
    # contiguous prefix if the map fills up, never truncate the source.
    budget = MAX_CONNECTOR_MAP_BYTES - len(json.dumps(metadata, ensure_ascii=False).encode()) - 256
    records: list[dict[str, Any]] = []
    metadata["sections"] = records
    sections = []
    line = 1
    start = 0
    for boundary in [*symbols, len(data)]:
        while start < boundary:
            end = min(start + SECTION_BYTES, boundary)
            if end < boundary:
                while data[end] & 0xC0 == 0x80:
                    end -= 1
                end = data.rfind(b"\n", start + SECTION_BYTES // 2, end) + 1 or end
            next_line = line + data.count(b"\n", start, end)
            coords = dict(
                start_byte=start,
                end_byte=end,
                start_line=line,
                end_line=next_line - int(data[end - 1] == 10),
            )
            record: dict[str, Any] = {"source_span": coords}
            if symbol := symbols.get(start):
                record["code_symbol"] = symbol
            budget -= (
                len(json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode()) + 1
            )
            if budget >= 0:
                records.append(record)
            else:
                reason = reason or "metadata_limit"
            sections.append(
                Section(
                    text=data[start:end].decode(),
                    location=Location(kind="code", index=line, label=f"bytes {start}-{end}"),
                )
            )
            line = next_line
            start = end
    status = "parsed"
    if reason:
        status = (
            "partial"
            if reason in {"incomplete_parse", "symbol_limit", "metadata_limit"}
            else "text_fallback"
        )
        metadata["reason"] = reason
    metadata["extraction_status"] = status
    return sections
