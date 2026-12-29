"""Compare the pinned grammars' default tags with a walk of the same tree."""

from collections import Counter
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


# These providers can report a write as a reference to the original function.
# Count bindings across the file, conservatively including nested scopes.
_PY_BINDINGS = """
(function_definition name: (identifier) @bind)
(class_definition name: (identifier) @bind)
(aliased_import alias: (identifier) @bind)
(import_statement name: (dotted_name . (identifier) @bind))
(import_from_statement name: (dotted_name . (identifier) @bind))
(import_from_statement) @from
(wildcard_import) @wildcard
(case_clause (case_pattern) @bind)
(type_alias_statement left: (type (identifier) @bind))
(assignment left: (_) @bind)
(augmented_assignment left: (_) @bind)
(named_expression name: (_) @bind)
(for_statement left: (_) @bind)
(for_in_clause left: (_) @bind)
(as_pattern alias: (_) @bind)
[(global_statement) (nonlocal_statement) (delete_statement)
 (parameters) (lambda_parameters)] @bind
"""
_JS_BINDINGS = """
(function_declaration name: (_) @bind)
(generator_function_declaration name: (_) @bind)
(function_expression name: (_) @bind)
(class_declaration name: (_) @bind)
(variable_declarator name: (_) @bind)
(import_specifier alias: (_) @bind)
(import_specifier !alias name: (_) @bind)
(import_clause (identifier) @bind)
(namespace_import (identifier) @bind)
(assignment_expression left: (_) @bind)
(augmented_assignment_expression left: (_) @bind)
(update_expression argument: (_) @bind)
(for_in_statement left: (_) @bind)
(catch_clause parameter: (_) @bind)
(required_parameter pattern: (_) @bind)
(arrow_function parameter: (_) @bind)
"""
_BINDINGS = {
    ".py": Query(_PYTHON, _PY_BINDINGS),
    ".js": Query(_TS, _JS_BINDINGS),
    ".jsx": Query(_TSX, _JS_BINDINGS),
}


def _bindings(root, path):
    suffix = path.suffix
    if suffix not in _BINDINGS:
        return set(), {}
    captures = QueryCursor(_BINDINGS[suffix]).captures(root)
    if "wildcard" in captures:
        return None, {}
    imports = {}
    for statement in captures.get("from", []):
        module = statement.child_by_field_name("module_name")
        if not module:
            continue
        origin: Span | str = module.byte_range
        if module.type == "relative_import":
            # scip-python omits the package prefix on relative module tokens.
            prefix, *tail = module.named_children
            level = sum(child.type == "." for child in prefix.children)
            parents = path.parts[:-level]
            names = [
                n.text.decode()
                for part in tail
                for n in part.named_children
                if n.type == "identifier" and n.text
            ]
            origin = "/".join((*parents, *names)) if parents else ""
        for name in statement.children_by_field_name("name"):
            local = name.child_by_field_name("alias") or name
            imports[local.text] = origin
    pending = captures.get("bind", [])
    counts: Counter[bytes] = Counter()
    while pending:
        node = pending.pop()
        if node.type in ("identifier", "type_identifier", "shorthand_property_identifier_pattern"):
            text = node.text
            if text is not None:
                counts[text] += 1
        elif node.type in ("default_parameter", "typed_default_parameter"):
            pending.extend(node.children_by_field_name("name"))
        elif node.type in ("assignment_pattern", "object_assignment_pattern"):
            pending.extend(node.children_by_field_name("left"))
        elif node.type not in (
            "type",
            "attribute",
            "member_expression",
            "subscript",
            "subscript_expression",
        ):
            pending.extend(node.named_children)
    return {name for name, count in counts.items() if count > 1}, imports


def parse(path, data):
    grammar = GRAMMARS.get(Path(path).suffix)
    return Parser(grammar).parse(data).root_node if grammar else None


@dataclass
class Syntax:
    definitions: dict[Span, str]
    calls: dict[Span, bool]  # callee token -> direct syntax
    tagged_definitions: set[Span]
    tagged_calls: set[Span] | None
    functions: set[Span]  # stable function name tokens
    # Callee token -> absolute import token or relative module path.
    imported_calls: dict[Span, Span | str]


def syntax(path, root):
    if root is None:
        return None
    path = Path(path)
    suffix = path.suffix
    tags = QueryCursor(_TAGS[GRAMMARS[suffix]]).captures(root)
    rebound, imports = _bindings(root, path)
    stable = not root.has_error and rebound is not None
    imported_calls = {}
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
            if (
                name
                and stable
                and name.text not in rebound
                and (suffix != ".py" or parent.type == "module")
            ):
                functions.add(name.byte_range)
        if node.type not in ("call", "call_expression"):
            continue
        target = node.child_by_field_name("function")
        if target and target.type == "generic_function":
            target = target.child_by_field_name("function")
        if target and target.type == "scoped_identifier":
            target = target.child_by_field_name("name")
        direct = target and target.type == "identifier" and stable and target.text not in rebound
        if target and target.type in ("field_expression", "member_expression", "attribute"):
            target = (
                target.child_by_field_name("field")
                or target.child_by_field_name("property")
                or target.child_by_field_name("attribute")
            )
        if target:
            calls[target.byte_range] = direct
            if direct and target.text in imports:
                imported_calls[target.byte_range] = imports[target.text]
            if node.byte_range in expressions:
                tagged.add(target.byte_range)
    # The locked TypeScript wheel omits the inherited JavaScript call query.
    return Syntax(
        definitions,
        calls,
        tagged_definitions,
        tagged if suffix in (".rs", ".py") else None,
        functions,
        imported_calls,
    )
