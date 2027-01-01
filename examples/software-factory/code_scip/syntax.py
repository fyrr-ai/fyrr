"""Compare the pinned grammars' default tags with a walk of the same tree."""

from bisect import bisect_left
from collections import defaultdict
from pathlib import Path

import tree_sitter_bash as bash
import tree_sitter_c as c
import tree_sitter_c_sharp as csharp
import tree_sitter_cpp as cpp
import tree_sitter_go as go
import tree_sitter_java as java
import tree_sitter_kotlin as kotlin
import tree_sitter_lua as lua
import tree_sitter_php as php
import tree_sitter_python as python
import tree_sitter_ruby as ruby
import tree_sitter_rust as rust
import tree_sitter_scala as scala
import tree_sitter_swift as swift
import tree_sitter_typescript as ts
from tree_sitter import Language, Node, Parser, Query, QueryCursor

from .graph import Syntax as Syntax
from .wire import Span

_RUST = Language(rust.language())
_PYTHON = Language(python.language())
_TS = Language(ts.language_typescript())
_TSX = Language(ts.language_tsx())
_GO = Language(go.language())
_JAVA = Language(java.language())
_CS = Language(csharp.language())
_C = Language(c.language())
_CPP = Language(cpp.language())
_PHP = Language(php.language_php())
_BASH = Language(bash.language())
_KOTLIN = Language(kotlin.language())
_LUA = Language(lua.language())
_RUBY = Language(ruby.language())
_SCALA = Language(scala.language())
_SWIFT = Language(swift.language())
GRAMMARS = {
    ".rs": _RUST,
    ".py": _PYTHON,
    ".ts": _TS,
    ".js": _TS,
    ".tsx": _TSX,
    ".jsx": _TSX,
    ".go": _GO,
    ".java": _JAVA,
    ".cs": _CS,
    ".c": _C,
    ".sh": _BASH,
    ".kt": _KOTLIN,
    ".lua": _LUA,
    ".rb": _RUBY,
    ".scala": _SCALA,
    ".swift": _SWIFT,
    ".php": _PHP,
    **dict.fromkeys((".cpp", ".cc", ".cxx", ".hpp", ".hxx", ".ipp", ".inl"), _CPP),
}
assert csharp.TAGS_QUERY is not None
_TAGS = {
    _GO: Query(_GO, go.TAGS_QUERY),
    _JAVA: Query(_JAVA, java.TAGS_QUERY),
    _CS: Query(_CS, csharp.TAGS_QUERY),
    _C: Query(_C, c.TAGS_QUERY),
    _CPP: Query(_CPP, cpp.TAGS_QUERY),
    _RUBY: Query(_RUBY, ruby.TAGS_QUERY),
    _LUA: Query(_LUA, lua.TAGS_QUERY),
    _PHP: Query(_PHP, php.TAGS_QUERY),
    _RUST: Query(_RUST, rust.TAGS_QUERY),
    _PYTHON: Query(_PYTHON, python.TAGS_QUERY),
    _TS: Query(_TS, ts.TAGS_QUERY),
    _TSX: Query(_TSX, ts.TAGS_QUERY),
}


# These providers can report a write as a reference to the original function.
# Count bindings across the file, conservatively including nested scopes.
_PY_BINDINGS = """
(function_definition name: (identifier) @bind)
(class_definition name: (identifier) @bind) @class
(aliased_import alias: (identifier) @bind)
(import_statement name: (dotted_name . (identifier) @bind))
(module (import_statement name: (dotted_name . (identifier) @plain .)))
(global_statement (identifier) @escape)
(nonlocal_statement (identifier) @escape)
(import_from_statement name: (dotted_name . (identifier) @bind))
(import_from_statement) @from
(wildcard_import) @wildcard
(case_clause (case_pattern) @bind)
(assignment type: (type (constrained_type) @pattern))
(function_definition type_parameters: (type_parameter (type) @formal))
(class_definition type_parameters: (type_parameter (type) @formal))
(type_alias_statement left: (type (generic_type (type_parameter (type) @formal))))
(type_alias_statement left: (type [(identifier) @bind (generic_type . (identifier) @bind)]))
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
_COMPREHENSIONS = {
    "list_comprehension",
    "set_comprehension",
    "dictionary_comprehension",
    "generator_expression",
}
_GENERIC_DECLARATIONS = {"function_definition", "class_definition", "type_alias_statement"}


def _body(node, root):
    # Parameter names belong to the function, but assignment expressions
    # in defaults and annotations write in the enclosing scope.
    walrus = node.parent and node.parent.type == "named_expression"
    child = None
    type_parameter = False
    while node != root:
        if node.type == "block" and node.parent.type in ("function_definition", "class_definition"):
            return node
        if node.type == "parameters" and not walrus:
            return node.parent.child_by_field_name("body")
        if node.type == "lambda_parameters" and not walrus:
            return node.parent
        if node.type in _COMPREHENSIONS and not walrus:
            return node
        if node.type == "type_parameter" and not walrus:
            type_parameter = True
        if type_parameter and node.type in _GENERIC_DECLARATIONS:
            return node
        if node.type == "lambda" and child == node.child_by_field_name("body"):
            return node
        child, node = node, node.parent
    return root


def _private_name(node):
    text = node.text
    return text and text.startswith(b"__") and not text.endswith(b"__")


def _mangled_name(node, prefixes):
    # A private binding in K also shadows an explicit _K__name. Cache the
    # innermost class prefix along shared paths through nested functions.
    scope = node.parent
    path = []
    while scope not in prefixes:
        if scope.type in ("block", "type_parameter") and scope.parent.type == "class_definition":
            name = scope.parent.child_by_field_name("name")
            prefix = name.text.lstrip(b"_") if name and name.text else b""
            prefixes[scope] = b"_" + prefix if prefix else b""
            break
        path.append(scope)
        scope = scope.parent
    prefix = prefixes[scope]
    for parent in path:
        prefixes[parent] = prefix
    if isinstance(prefix, dict):
        return prefix.get(node.text, node.text)
    return prefix + node.text


def _class_write(node, owner):
    # An annotation alone leaves any earlier value in place. Only a
    # delete directly in the class suite proves absence.
    while node.parent.type in (
        "tuple_pattern",
        "tuple",
        "list",
        "parenthesized_expression",
        "expression_list",
    ):
        node = node.parent
    statement = node.parent
    if statement.type == "assignment" and not statement.child_by_field_name("right"):
        return None
    return not (statement.type == "delete_statement" and statement.parent == owner)


def _bindings(root, path, tree, prefixes, competing):
    suffix = path.suffix
    if suffix not in _BINDINGS:
        return set(), {}, {}, {}, {}
    captures = QueryCursor(_BINDINGS[suffix]).captures(root)
    # A match can silently parse as an annotated assignment. Subsequent
    # statements can look top-level even when indented under a case.
    patterns = captures.get("pattern", [])
    reliable_end = min((n.start_byte for n in patterns), default=root.end_byte)
    if patterns:
        tree._recovered_from = reliable_end
    imports = {}
    named = {}
    escaped = {n.text for n in captures.get("escape", [])}
    # Name -> scope -> import sites. Other writes stop import lookup.
    value_imports: dict[bytes | None, dict] = {}
    wildcards = sorted(n.start_byte for n in captures.get("wildcard", []))
    for statement in sorted(captures.get("from", []), key=lambda n: n.start_byte):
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
        body = _body(statement, root)
        module_name = module.text
        stars = wildcards if body == root else ()
        pos = bisect_left(stars, statement.start_byte)
        next_star = stars[pos] if pos < len(stars) else None
        for name in statement.children_by_field_name("name"):
            # SCIP spans the whole "name as alias". A later binding of the
            # same local name must not change this clause's source module.
            tree._import_clauses[name.byte_range] = origin
            local = name.child_by_field_name("alias") or name
            named[local.byte_range] = local.text
            imports[local.text] = origin
            # A local name may come from different modules in the same scope.
            # Keep the actual clause so the compiler identities can be compared.
            bindings = value_imports.setdefault(local.text, {}).setdefault(body, {})
            imported = name.child_by_field_name("name") or name
            sites = bindings.setdefault((module_name, imported.text), [])
            # A conditional import competes with other bindings but may never
            # run, leaving a builtin or an enclosing name in place.
            if statement.parent == body and statement.start_byte < reliable_end:
                sites.append((name.byte_range, next_star))
    if suffix == ".py" and root.has_error:
        # A recovered tree can miss writes. Keep explicit import clauses,
        # but neither infer later uses nor vouch for this file's definitions.
        tree._recovered_from = 0
        return None, {}, {}, {}, {}
    pending = captures.get("bind", [])
    local_checks = set()
    # Keep the conservative spelling collisions used by imports and calls
    # separate from the exact names used to check same-file values.
    aliases = {root: b""}
    members: dict[tuple[Node, bytes], list[tuple[int, Node | bool]]] = {}
    # Type parameters bind only the name before a bound or constraint.
    for formal in captures.get("formal", []):
        params = formal.parent
        while formal.type in ("type", "constrained_type", "splat_type"):
            formal = next(child for child in formal.named_children if not child.is_extra)
        cls = params and params.parent
        if cls and cls.type == "class_definition":
            # A generic class header only mangles its own private type
            # parameters. Other names in bases and bounds keep their spelling.
            header = prefixes.setdefault(params, {})
            if _private_name(formal):
                header[formal.text] = _mangled_name(formal, aliases)
            bases = cls.child_by_field_name("superclasses")
            if bases:
                prefixes[bases] = header
                owner = _body(cls, root)
                if _class_body(owner):
                    parent = cls.parent
                    if parent and parent.type == "decorated_definition":
                        parent = parent.parent
                    if parent == owner:
                        key = header.get(formal.text, formal.text)
                        members.setdefault((owner, key), []).append((cls.start_byte, formal))
                    else:
                        # A class inside a loop can see a previous iteration's writes.
                        competing[formal] = []
        pending.append(formal)
        local_checks.add(formal.text)
    # Treat every name in the folded pattern as a possible write.
    while patterns:
        node = patterns.pop()
        if node.type == "identifier":
            pending.append(node)
        else:
            patterns.extend(node.named_children)
    bound: dict[bytes, list] = defaultdict(list)
    while pending:
        node = pending.pop()
        if node.type in ("identifier", "type_identifier", "shorthand_property_identifier_pattern"):
            text = node.text
            if text is not None:
                bound[text].append(node)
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
    if suffix == ".py":
        for text, nodes in bound.items():
            if not _private_name(nodes[0]):
                continue
            local_checks.add(text)
            for node in nodes:
                # Only record collisions with spellings already in the file.
                alias = _mangled_name(node, aliases)
                if alias != text and alias in bound:
                    bound[alias].append(node)
                    local_checks.add(alias)
                    if node.parent.type in ("global_statement", "nonlocal_statement"):
                        escaped.add(alias)
    rebound = {text for text, sites in bound.items() if len(sites) > 1}
    if suffix != ".py":
        return rebound, {}, {}, {}, {}

    # Same-file evidence uses Python's effective spelling, even across a
    # function or class boundary. Keep import and call evidence separate.
    local_values: dict[bytes | None, dict[Node, Node | None]] = {key: {} for key in local_checks}
    # All writes in a scope compete with the imported name. Global and
    # nonlocal writes can escape their scope, so withhold that name file-wide.
    for text, nodes in bound.items():
        check_local = text in local_checks
        if text in escaped:
            value_imports.pop(text, None)
            tree._unstable.update(n.byte_range for n in nodes)
            if not check_local:
                continue
        if text in rebound or wildcards or check_local:
            writes: dict[Node, list[Node]] = defaultdict(list)
            candidates: dict[Node, Node | None] = {}
            for node in nodes:
                body = _body(node, root)
                is_import = named.get(node.byte_range) == text
                # Aliases added above compete with imports, but count the
                # original binding only once under its effective name.
                if node.text == text:
                    key = _mangled_name(node, prefixes) if _private_name(node) else text
                    targets = local_values.setdefault(key, {}) if check_local else candidates
                    uncertain = is_import or body in targets or text in escaped
                    if body.type == "block":
                        target = _parenthesized_target(node)
                        if target:
                            # SCIP can report the whole target as a read, even with a value.
                            tree._local_values[target.byte_range] = None
                            # Repeated annotations alone still leave the outer name visible.
                            previous = targets.get(body)
                            if previous and _nonbinding_annotation(previous):
                                uncertain = not _nonbinding_annotation(node)
                    targets[body] = None if uncertain else node
                    if members and (body, key) in members:
                        write = _class_write(node, body)
                        if write is not None:
                            members[body, key].append((node.start_byte, write))
                if not is_import:
                    writes[body].append(node)
            if any(_class_body(body) for body in candidates):
                local_values[text] = candidates
            for body, sites in writes.items():
                scopes = value_imports.get(text)
                if (
                    len(sites) > 1
                    or (scopes and body in scopes)
                    or (body == root and wildcards and sites[0].start_byte < wildcards[-1])
                ):
                    tree._unstable.update(n.byte_range for n in sites)
                if scopes is not None:
                    scopes[body] = {}
        elif "class" in captures:
            # Even a sole class binding can leave a builtin in place.
            (node,) = nodes
            body = _body(node, root)
            if _class_body(body):
                local_values[text] = {body: None if node.byte_range in named else node}
    # Check only the names used as nested class parameters. Inspect each
    # base before the class name itself is written to the enclosing class.
    for sites in members.values():
        present = False
        for _, event in sorted(sites, key=lambda site: site[0]):
            if isinstance(event, bool):
                present = event
            elif present:
                competing[event] = []
    if wildcards:
        return None, {}, value_imports, {}, local_values
    plain = {
        n.text: n.start_byte
        for n in captures.get("plain", [])
        if n.start_byte < reliable_end and n.text not in rebound
    }
    return rebound, imports, value_imports, plain, local_values


def _value_clause(bindings, use, node, root):
    if len(bindings) != 1:
        return None
    (sites,) = bindings.values()
    pos = bisect_left(sites, use, key=lambda site: site[0])
    if not pos:
        return None
    clause, next_star = sites[pos - 1]
    # Before a wildcard, prove only immediate module assignments. Other
    # expressions can run later or more than once.
    if next_star is not None and (
        use[0] > next_star or node.type != "assignment" or node.parent.parent != root
    ):
        return None
    return clause


def _in_default(name, function):
    # A lambda inside an annotation can have defaults of its own.
    parameter = function.child_by_field_name("parameters").child_with_descendant(name)
    default = parameter and parameter.child_by_field_name("value")
    return default is not None and default.start_byte <= name.start_byte < default.end_byte


def _class_body(scope):
    return scope.type == "block" and scope.parent.type == "class_definition"


def _scopes(name, active):
    nested = False
    for scope, outer in reversed(active):
        if outer and outer.start_byte <= name.start_byte < outer.end_byte:
            continue
        # Annotation scopes can see an enclosing class. Nested functions,
        # classes and comprehensions cannot.
        if not (nested and _class_body(scope)):
            yield scope, nested
        if scope.type not in _GENERIC_DECLARATIONS and scope.type != "type":
            nested = True


def _module_target(root, binding, name, deferred=False):
    if not binding:
        return None
    statement = root.child_with_descendant(binding)
    if not deferred and statement.end_byte > name.start_byte:
        return None
    # Even a deferred read needs a module statement that binds the name.
    return _statement_target(statement, binding, statement.end_byte, None)


def _statement_target(statement, binding, position, earlier):
    if position < statement.start_byte:
        return earlier
    if statement.type == "expression_statement":
        statement = statement.named_child(0)
    if statement.type == "decorated_definition":
        statement = statement.child_by_field_name("definition")
    # Prove the write belongs to this statement. A nested assignment
    # expression can run partway through it, conditionally, or not at all.
    if binding.parent.type == "named_expression":
        return None
    if statement.type in ("assignment", "for_statement"):
        left = statement.child_by_field_name("left")
        right = statement.child_by_field_name("right")
        if not (left.start_byte <= binding.start_byte < left.end_byte):
            return None
        if not right:
            return earlier
        # The RHS runs before the targets, but a later target can already
        # see an earlier store. An annotation runs after the assignment.
        if right.start_byte <= position < right.end_byte:
            return earlier if right.type != "assignment" else None
        if statement.type == "for_statement":
            body = statement.child_by_field_name("body")
            return binding.byte_range if body.start_byte <= position < body.end_byte else None
        if position < statement.end_byte:
            return None
    elif statement.type not in _GENERIC_DECLARATIONS:
        return None
    return earlier if position < statement.end_byte else binding.byte_range


def _parenthesized_target(binding):
    target = binding
    while target.parent.type == "tuple_pattern":
        target = target.parent
    if (
        target != binding
        and target.parent.type == "assignment"
        and target.parent.child_by_field_name("type")
    ):
        return target
    return None


def _nonbinding_annotation(binding):
    # (a): int leaves an enclosing name visible. Bare a: int and (a): int = 1 bind.
    target = _parenthesized_target(binding)
    return target is not None and not target.parent.child_by_field_name("right")


def _local_target(name, scopes, active, class_scope, competing, captured, unstable, postponed):
    root = active[0][0]
    method_body = False
    capture_only = False
    lazy = False
    postponed_annotation = False
    for scope, nested in _scopes(name, active):
        if scope.type in ("type", "type_alias_statement"):
            # Python 3.14 can evaluate annotations after the class body.
            lazy = True
            if postponed and scope in (
                scope.parent.child_by_field_name("type"),
                scope.parent.child_by_field_name("return_type"),
            ):
                postponed_annotation = True
        if scope.type == "function_definition" and _in_default(name, scope):
            continue
        # Comprehensions skip the class namespace but can run immediately.
        # Allow a later write in a method body. A function enclosing the
        # class can build it before the write, and a generator can run early.
        if class_scope and scope.type == "block" and scope.start_byte > class_scope.start_byte:
            method_body = True
        if scope not in scopes:
            continue
        binding = scopes[scope]
        if binding in competing:
            # A captured type parameter can read an enclosing class member
            # in a base. A shadowing parameter declaration is not a capture.
            if nested:
                if scopes.get(_body(name, root)) != name:
                    captured.add(binding)
            elif scope.child_with_descendant(name) == scope.child_by_field_name("superclasses"):
                competing[binding].append(name.byte_range)
        if binding and scope.type == "block" and _nonbinding_annotation(binding):
            # Neither the target nor a postponed annotation reads the name.
            if _nonbinding_annotation(name):
                return None
            if _class_body(scope):
                # A single annotation leaves the usual class lookup intact.
                if binding.byte_range not in unstable:
                    continue
                if postponed_annotation:
                    return None
            # Look through repeated class targets and function annotations
            # only to detect captures, never to confirm an outer name.
            capture_only = True
            continue
        if capture_only:
            return None
        if binding and _class_body(scope):
            # A missing class local skips enclosing functions.
            earlier = None if lazy else _module_target(root, scopes.get(root), name)
            statement = scope.child_with_descendant(binding)
            return _statement_target(statement, binding, name.start_byte, earlier)
        if class_scope and scope == root:
            return _module_target(root, binding, name, deferred=method_body)
        return binding and binding.byte_range
    return None


def _value_uses(
    node, children, values, active, tree, in_class, local, prefixes, competing, captured, postponed
):
    # The walk visits siblings right to left. Keep the enclosing scopes
    # instead of climbing back to the module for every identifier.
    while node.start_byte < active[-1][0].start_byte:
        active.pop()
    kind = node.type
    if kind == "lambda":
        # Defaults are evaluated in the enclosing scope.
        active.append((node, node.child_by_field_name("parameters")))
    elif (
        (kind == "block" and node.parent.type in ("function_definition", "class_definition"))
        or kind in ("type", "type_alias_statement")
        or (kind in _GENERIC_DECLARATIONS and node.child_by_field_name("type_parameters"))
    ):
        active.append((node, None))
    elif kind in _COMPREHENSIONS:
        # Only the first iterable is evaluated in the enclosing scope.
        first = next((c for c in children if c.type == "for_in_clause"), None)
        active.append((node, first and first.child_by_field_name("right")))
    if kind in ("dotted_name", "aliased_import"):
        return
    for name in children:
        if name.type != "identifier":
            continue
        text = name.text
        if text not in values and text not in local:
            continue
        if kind == "attribute" and node.child_by_field_name("attribute") == name:
            continue
        if kind == "keyword_argument" and node.child_by_field_name("name") == name:
            continue
        if text in local:
            key = _mangled_name(name, prefixes) if _private_name(name) else text
            tree._local_values[name.byte_range] = _local_target(
                name,
                local.get(key, {}),
                active,
                in_class,
                competing,
                captured,
                tree._unstable,
                postponed,
            )
        if text not in values or (in_class and _private_name(name)):
            continue
        scopes = values[text]
        for scope, _ in _scopes(name, active):
            if scope in scopes:
                clause = _value_clause(scopes[scope], name.byte_range, node, active[0][0])
                if clause is not None:
                    tree._import_values[name.byte_range] = clause
                break


_TS_VALUES = Query(
    _TS,
    """
    (ambient_declaration) @ambient
    (variable_declarator value: (_) @value)
    (return_statement (array) @array)
    """,
)


def ts_values(path, root):
    # Match the entire expression. Descending into arbitrary children
    # would include assignment targets, updates and type annotations.
    values: dict[Span, Span | None] = {}
    if root.has_error or ".d." in Path(path).name:
        return values
    captures = QueryCursor(_TS_VALUES).captures(root)
    if "ambient" in captures:
        return values
    expressions = captures.get("value", [])
    for array in captures.get("array", ()):
        # A newline even inside a comment ends the return before the
        # opening bracket. The elements themselves may span lines.
        statement = array.parent
        if statement and statement.start_point.row == array.start_point.row:
            expressions.extend(array.named_children)
    for node in expressions:
        if node.type == "identifier":
            values[node.byte_range] = None
        elif node.type == "member_expression" and not node.child_by_field_name("optional_chain"):
            obj = node.child_by_field_name("object")
            prop = node.child_by_field_name("property")
            if obj and obj.type == "identifier" and prop and prop.type == "property_identifier":
                values[obj.byte_range] = None
                values[prop.byte_range] = obj.byte_range
    return values


def parse(path, data):
    grammar = GRAMMARS.get(Path(path).suffix)
    return Parser(grammar).parse(data).root_node if grammar else None


def _callee(node, grammar):
    if grammar == _JAVA and node.type == "method_invocation":
        return node.child_by_field_name("name"), not node.child_by_field_name("object")
    if grammar == _BASH and node.type == "command":
        return node.child_by_field_name("name"), False
    if grammar == _RUBY and node.type == "call":
        return node.child_by_field_name("method"), False
    if grammar == _LUA and node.type == "function_call":
        name = node.child_by_field_name("name")
        if name and name.type in ("method_index_expression", "dot_index_expression"):
            return name.child_by_field_name("method") or name.child_by_field_name("field"), False
        return name, bool(name and name.type == "identifier")
    if grammar in (_KOTLIN, _SWIFT) and node.type == "call_expression":
        name = node.named_child(0)
        if name and name.type == "navigation_expression":
            name = name.named_child(name.named_child_count - 1) if name.named_child_count else None
            if name and name.type == "navigation_suffix":
                name = name.child_by_field_name("suffix")
            return name, False
        return name, bool(name and name.type in ("identifier", "simple_identifier"))
    if node.type in (
        "scoped_call_expression",
        "member_call_expression",
        "nullsafe_member_call_expression",
    ):
        return node.child_by_field_name("name"), False
    if node.type == "type_conversion_expression" and grammar == _GO:
        # Go parses f[T](x) like a type conversion. It may also index a function table.
        generic = node.child_by_field_name("type")
        if not generic or generic.type != "generic_type":
            return None, False
        target = generic.child_by_field_name("type")
        if target and target.type == "qualified_type":
            target = target.child_by_field_name("name")
        return target, False
    if node.type not in (
        "call",
        "call_expression",
        "invocation_expression",
        "function_call_expression",
    ):
        return None, False
    target = node.child_by_field_name("function")
    if target and target.type == "generic_function":
        target = target.child_by_field_name("function")
    if target and target.type == "scoped_identifier":
        target = target.child_by_field_name("name")
    indexed = grammar == _GO and target and target.type == "index_expression"
    if indexed:
        target = target.child_by_field_name("operand")
    while target and target.type in ("qualified_identifier", "template_function"):
        target = target.child_by_field_name("name")
    # The C++ grammar parses named casts as template calls.
    if (
        grammar == _CPP
        and target
        and target.type == "identifier"
        and target.text in (b"static_cast", b"dynamic_cast", b"reinterpret_cast", b"const_cast")
    ):
        return None, False
    direct = bool(target and target.type == "identifier" and not indexed)
    if target and target.type in (
        "field_expression",
        "member_expression",
        "attribute",
        "selector_expression",
    ):
        target = (
            target.child_by_field_name("field")
            or target.child_by_field_name("property")
            or target.child_by_field_name("attribute")
        )
    if target and target.type in (
        "member_access_expression",
        "member_binding_expression",
        "template_method",
    ):
        target = target.child_by_field_name("name")
    if target and target.type == "generic_name":
        target = target.named_child(0)
    if grammar == _PHP and target and target.type == "name":
        return target, True
    if grammar == _PHP and target and target.type == "qualified_name":
        target = next((child for child in target.named_children if child.type == "name"), None)
    return target, direct


def syntax(path, root):
    if root is None:
        return None
    path = Path(path)
    suffix = path.suffix
    grammar = GRAMMARS[suffix]
    tags = QueryCursor(_TAGS[grammar]).captures(root) if grammar in _TAGS else {}
    result = Syntax({}, {})
    prefixes = {root: b""}
    competing: dict[Node, list[Span]] = {}
    rebound, imports, value_imports, plain, local = _bindings(
        root, path, result, prefixes, competing
    )
    stable = not root.has_error and rebound is not None
    imported_calls = {}
    postponed = bool(competing) and any(
        (feature.child_by_field_name("name") or feature).text == b"annotations"
        for stmt in root.named_children
        if stmt.type == "future_import_statement"
        for feature in stmt.children_by_field_name("name")
    )
    active = [(root, None)]
    captured: set[Node] = set()
    tagged_definitions = {
        # C and C++ tag the declarator inside a function definition.
        (
            node.parent
            if node.type == "function_declarator"
            and node.parent
            and node.parent.type == "function_definition"
            else node
        ).byte_range
        for kind in ("definition.function", "definition.method")
        for node in tags.get(kind, ())
    }
    # Compare whole expressions first. SCIP references cover just the callee token.
    # Java tags the arguments. C# calls a member invocation a send.
    expressions = {
        (node.parent if grammar == _JAVA and node.parent else node).byte_range
        for node in tags.get("reference.send" if grammar == _CS else "reference.call", ())
    }
    definitions, calls = result.definitions, result.calls
    functions, tagged = set(), set()
    pending = [(root, None)]
    while pending:
        node, in_class = pending.pop()
        # Python mangles private names even inside nested method bodies.
        if grammar == _PYTHON and node.type == "block" and node.parent.type == "class_definition":
            name = node.parent.child_by_field_name("name")
            in_class = node if name and name.text else None
        children = node.named_children
        for child in children:
            pending.append((child, in_class))
        if value_imports or local:
            _value_uses(
                node,
                children,
                value_imports,
                active,
                result,
                in_class,
                local,
                prefixes,
                competing,
                captured,
                postponed,
            )
        if plain and node.type == "attribute":
            obj = node.child_by_field_name("object")
            attr = node.child_by_field_name("attribute")
            if (
                obj
                and attr
                and obj.type == "identifier"
                and obj.text in plain
                and plain[obj.text] < obj.start_byte
                and not (in_class and (_private_name(obj) or _private_name(attr)))
            ):
                # The receiver's SCIP symbol must own the attribute.
                result._import_clauses[attr.byte_range] = obj.byte_range
        if node.type in (
            "function_item",
            "function_definition",
            "function_declaration",
            "method",
            "method_definition",
            "method_declaration",
            "function_signature",
            "method_signature",
        ):
            parent = node.parent
            method = (
                node.type.startswith("method")
                or parent.type == "field_declaration_list"
                or (
                    parent.type in ("declaration_list", "block")
                    and parent.parent.type in ("impl_item", "trait_item", "class_definition")
                )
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
        target, direct = _callee(node, grammar)
        if target:
            direct = direct and stable and target.text not in rebound
            if direct and in_class and _private_name(target):
                direct = False
            calls[target.byte_range] = direct
            if direct and target.text in imports:
                imported_calls[target.byte_range] = imports[target.text]
            if node.byte_range in expressions:
                tagged.add(target.byte_range)
    # Captures can occur on either side of a base in the tree walk.
    for formal in captured:
        for span in competing[formal]:
            result._local_values[span] = None

    # C, C++ and the pinned TypeScript wheels have no call query.
    result.tagged_definitions = tagged_definitions
    if grammar in _TAGS and grammar not in (_TS, _TSX, _C, _CPP):
        result.tagged_calls = tagged
    result.functions = functions
    result.imported_calls = imported_calls
    return result
