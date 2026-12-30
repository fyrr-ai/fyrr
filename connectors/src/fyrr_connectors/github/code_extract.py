"""Revision-local syntax. Offsets refer to the unmodified Git blob, including CRLF."""

from __future__ import annotations

import json
import re
import time
from functools import cache
from importlib import import_module
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any

from ..arrow import Location, Section
from ..validate import MAX_CONNECTOR_MAP_BYTES

if TYPE_CHECKING:
    from tree_sitter import Language, Node, Query

# Bump for grammar pins, detection, queries or section layout changes.
EXTRACTOR_VERSION = "ts-3"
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
    ".mjs": "javascript",
    ".cjs": "javascript",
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
# Definition nodes from the grammars' tags queries. Capture each declaration once.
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
    "javascript": """(class_declaration) @class (method_definition) @method
        (function_declaration) @function (generator_function_declaration) @function
        (variable_declarator name: (identifier)
            value: [(arrow_function) (function_expression) (generator_function)]) @function""",
    "go": """(function_declaration) @function (method_declaration) @method
        (method_elem) @method (type_spec) @type (type_alias) @type""",
    "java": """(class_declaration) @class (interface_declaration) @interface
        (record_declaration) @record (enum_declaration) @enum
        (constructor_declaration) @constructor (method_declaration) @method""",
    "csharp": """(namespace_declaration) @module (file_scoped_namespace_declaration) @module
        (class_declaration) @class (struct_declaration) @struct (record_declaration) @record
        (interface_declaration) @interface (enum_declaration) @enum
        (constructor_declaration) @constructor (method_declaration) @method
        (local_function_statement) @function""",
    "kotlin": """(class_declaration "class") @class (class_declaration "interface") @interface
        (object_declaration) @object (function_declaration) @function (type_alias) @type""",
    "php": """(namespace_definition name: (namespace_name)) @module
        (class_declaration) @class (interface_declaration) @interface
        (trait_declaration) @trait (enum_declaration) @enum
        (function_definition) @function (method_declaration) @method""",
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
def _grammars() -> dict[str, tuple[Language, Query] | None]:
    try:
        from tree_sitter import Language, Query
    except ImportError:
        return {}
    # Cache each language independently, including missing optional packages.
    result: dict[str, tuple[Language, Query] | None] = {}
    for key, module, factory in (
        ("rust", "tree_sitter_rust", "language"),
        ("python", "tree_sitter_python", "language"),
        ("typescript", "tree_sitter_typescript", "language_typescript"),
        ("tsx", "tree_sitter_typescript", "language_tsx"),
        ("javascript", "tree_sitter_javascript", "language"),
        ("go", "tree_sitter_go", "language"),
        ("java", "tree_sitter_java", "language"),
        ("csharp", "tree_sitter_c_sharp", "language"),
        ("kotlin", "tree_sitter_kotlin", "language"),
        ("php", "tree_sitter_php", "language_php"),
    ):
        try:
            binding = import_module(module)
        except ImportError:
            result[key] = None
            continue
        language = Language(getattr(binding, factory)())
        result[key] = language, Query(language, _TAGS["typescript" if key == "tsx" else key])
    result["jsx"] = result["javascript"]
    return result


def version() -> str:
    grammars = _grammars()
    if not grammars:
        return "text-" + EXTRACTOR_VERSION
    # Invalidate fallback records when an installation gains a grammar.
    missing = sum(1 << i for i, grammar in enumerate(grammars.values()) if grammar is None)
    return f"{EXTRACTOR_VERSION}-{missing:x}" if missing else EXTRACTOR_VERSION


def _go_receiver(node: Node) -> Node | None:
    # A method is a sibling of its receiver type, even for *Cup[T].
    receiver = node.child_by_field_name("receiver")
    if not receiver:
        return None
    param = next((c for c in receiver.named_children if c.type == "parameter_declaration"), None)
    target = param.child_by_field_name("type") if param else None
    if target and target.type == "pointer_type":
        target = target.named_child(target.named_child_count - 1)
    if target and target.type == "generic_type":
        target = target.child_by_field_name("type")
    return target if target and target.type == "type_identifier" else None


def _definitions(data: bytes, language: str) -> tuple[dict[int, dict[str, Any]], str | None]:
    grammars = _grammars()
    if grammars and language not in grammars:
        return {}, "unsupported_grammar"
    parser = grammars.get(language)
    if parser is None:
        return {}, "missing_extra"
    if len(data) > PARSE_BYTES:
        return {}, "parse_limit"
    from tree_sitter import Parser, QueryCursor

    grammar, query = parser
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
    namespace = None
    for start, kind, node in nodes:
        while parents and start >= parents[-1][0]:
            parents.pop()
        type_name = kind == "impl" or (language == "kotlin" and kind == "type")
        name = node.child_by_field_name("type" if type_name else "name")
        if not name or name.end_byte - name.start_byte > 256 or len(parents) >= 16:
            return {}, "symbol_limit"
        local = data[name.start_byte : name.end_byte].decode()
        parent = parents[-1][1] if parents else namespace
        body = node.child_by_field_name("body")
        if node.type == "variable_declarator":
            value = node.child_by_field_name("value")
            if value:
                body = value.child_by_field_name("body")
        elif language == "go" and kind == "type":
            target = node.child_by_field_name("type")
            if target and target.type in {"struct_type", "interface_type"}:
                kind = target.type.removesuffix("_type")
                body = target.child(1)
            # Include 'type' on standalone declarations, but not a group of specs.
            if node.prev_sibling and node.prev_sibling.type == "type" and node.parent:
                node = node.parent
                start = node.start_byte
        elif language == "go" and node.type == "method_declaration":
            receiver = _go_receiver(node)
            if not receiver or receiver.end_byte - receiver.start_byte > 256:
                return {}, "symbol_limit"
            parent = data[receiver.start_byte : receiver.end_byte].decode()
        elif language == "kotlin":
            # Kotlin bodies are unnamed fields, including expression bodies.
            last = node.named_child(node.named_child_count - 1)
            if last.type in {"class_body", "enum_class_body", "function_body"}:
                body = last
            first = node.named_child(0)
            if first.type == "modifiers" and any(
                c.type == "class_modifier" and c.child(0).type == "enum"
                for c in first.named_children
            ):
                kind = "enum"
        elif node.type == "namespace_definition":
            # PHP's semicolon form scopes subsequent siblings until the next namespace.
            parent = None
            namespace = None if body else local
        elif node.type == "file_scoped_namespace_declaration":
            body = name.next_sibling
        if (
            kind == "function"
            and parents
            and parents[-1][2] in {"impl", "trait", "class", "interface", "object", "enum"}
        ):
            kind = "method"
        qualified = f"{parent}.{local}" if parent else local
        parents.append((node.end_byte, qualified, kind))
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
