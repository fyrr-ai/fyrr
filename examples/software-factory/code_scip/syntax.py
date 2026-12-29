"""Compare the pinned grammars' default tags with a walk of the same tree."""

from dataclasses import dataclass
from pathlib import Path

import tree_sitter_python as python
import tree_sitter_rust as rust
import tree_sitter_typescript as ts
from tree_sitter import Language, Parser, Query, QueryCursor

from .wire import Span

_RUST = Language(rust.language())
_PYTHON = Language(python.language())
_TS = Language(ts.language_typescript())
_TSX = Language(ts.language_tsx())
GRAMMARS = {".rs": _RUST, ".py": _PYTHON, ".ts": _TS, ".js": _TS, ".tsx": _TSX, ".jsx": _TSX}
_TAGS = {
    _RUST: Query(_RUST, rust.TAGS_QUERY),
    _PYTHON: Query(_PYTHON, python.TAGS_QUERY),
    _TS: Query(_TS, ts.TAGS_QUERY),
    _TSX: Query(_TSX, ts.TAGS_QUERY),
}


def parse(path, data):
    grammar = GRAMMARS.get(Path(path).suffix)
    return Parser(grammar).parse(data).root_node if grammar else None


@dataclass
class Syntax:
    definitions: dict[Span, str]
    calls: dict[Span, bool]  # callee token -> direct syntax
    tagged_definitions: set[Span]
    tagged_calls: set[Span]
    functions: set[Span]  # name tokens of top-level Python functions


def syntax(path, root):
    if root is None:
        return None
    tags = QueryCursor(_TAGS[GRAMMARS[Path(path).suffix]]).captures(root)
    tagged_definitions = {
        node.byte_range
        for kind in ("definition.function", "definition.method")
        for node in tags.get(kind, ())
    }
    # Compare whole expressions first. SCIP references cover just the callee token.
    expressions = {node.byte_range for node in tags.get("reference.call", ())}
    definitions, calls = {}, {}
    functions, tagged = set(), set()
    pending = [root]
    while pending:
        node = pending.pop()
        pending.extend(node.named_children)
        if node.type in (
            "function_item",
            "function_definition",
            "function_declaration",
            "method_definition",
            "function_signature",
            "method_signature",
        ):
            parent = node.parent
            method = node.type.startswith("method") or (
                parent.type in ("declaration_list", "block")
                and parent.parent.type in ("impl_item", "trait_item", "class_definition")
            )
            definitions[node.byte_range] = "method" if method else "function"
            name = node.child_by_field_name("name")
            if name and parent.type == "module" and not root.has_error:
                functions.add(name.byte_range)
        if node.type not in ("call", "call_expression"):
            continue
        target = node.child_by_field_name("function")
        if target and target.type == "generic_function":
            target = target.child_by_field_name("function")
        if target and target.type == "scoped_identifier":
            target = target.child_by_field_name("name")
        direct = target and target.type == "identifier" and not root.has_error
        if target and target.type in ("field_expression", "member_expression", "attribute"):
            target = (
                target.child_by_field_name("field")
                or target.child_by_field_name("property")
                or target.child_by_field_name("attribute")
            )
        if target:
            calls[target.byte_range] = direct
            if node.byte_range in expressions:
                tagged.add(target.byte_range)
    return Syntax(definitions, calls, tagged_definitions, tagged, functions)
