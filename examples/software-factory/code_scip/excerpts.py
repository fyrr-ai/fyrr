"""Read pinned offline compiler excerpts for the example graph."""

import json
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

from .graph import Index, TypeScriptOverride, load
from .syntax import parse, syntax
from .wire import LIMIT, Occurrence, Span, require

MATRIX = Path(__file__).parent / "fixtures/matrix"
CLANG = ("clang", "21.1.8")
# The build manifest selects every path. No path from an excerpt is opened.
EXCERPTS = {
    "Orders.java": (("javac", "17.0.21.1"), "java.ops", ()),
    "Orders.kt": (("kotlinc", "1.3.31+ds1-1"), "kotlin.ops", ()),
    "Orders.scala": (("scalac", "2.11.12"), "scala.ops", ()),
    "Orders.cs": (("mcs", "6.8.0.105"), "csharp.ops", ()),
    "orders.swift": (("swiftc", "6.1.2"), "swift.ops", ()),
    "orders.php": (("php", "8.2.37"), "php.ops", ()),
    "orders.rb": (("ruby", "3.1.2p20"), "ruby.ops", ()),
    "orders.lua": (("luac", "5.4.4"), "lua.ops", ()),
    "meter.c": (CLANG, "meter.clang", ("meter.h",)),
    "orders.cpp": (CLANG, "orders.clang", ()),
    "client.go": (("go/types", "1.27.3"), "client.types", ("go.mod",)),
}


def companion(path, stamp, hashes, read):
    require(path in EXCERPTS)
    _, artifact, dependencies = EXCERPTS[path]
    require(artifact in hashes)

    def bounded(name):
        with (MATRIX / name).open("rb") as file:
            data = file.read(LIMIT + 1)
        require(0 < len(data) <= LIMIT)
        return data

    sources = {p: bounded(p) for p in (path, *dependencies)}
    build = stamp, hashes, hashes[artifact], bounded(artifact)
    return load_excerpt(path, stamp, read(sources), build)


def _ts_alias(caller, base):
    # This project has a single named import and a local export list.
    (statement,) = [n for n in caller.named_children if n.type == "import_statement"]
    clause, module = statement.named_children
    require(clause.type == "import_clause" and module.text in (b'"./base"', b"'./base'"))
    (names,) = clause.named_children
    require(names.type == "named_imports")
    (binding,) = [n for n in names.named_children if n.child_by_field_name("alias")]
    (exports,) = [
        n
        for n in base.named_children
        if n.type == "export_statement" and not n.child_by_field_name("declaration")
    ]
    (clause,) = exports.named_children
    require(clause.type == "export_clause")
    (export,) = clause.named_children
    for node in (statement, binding, exports, export):
        require(all(c.type != "type" for c in node.children))
    original, public = export.named_children
    imported, local = binding.named_children
    require(all(n.type == "identifier" for n in (original, public, imported, local)))
    require(public.text == imported.text)
    return original, public, local


def _ts_method(index, roots, path, owner=None):
    # One concrete member. A static method can also have isImplementation.
    candidates = []
    for export in roots[path].named_children:
        cls = export.child_by_field_name("declaration")
        if export.type != "export_statement" or not cls or cls.type != "class_declaration":
            continue
        label = cls.child_by_field_name("name")
        if not label or (owner and label.text != owner.text):
            continue
        body = cls.child_by_field_name("body")
        members = [n for n in body.named_children if n.type != "comment"]
        if len(members) != 1 or members[0].type != "method_definition":
            continue
        node = members[0]
        token = node.child_by_field_name("name")
        if not token or token.type != "property_identifier" or not node.child_by_field_name("body"):
            continue
        prefix = [c.type for c in node.children if c.end_byte <= token.start_byte]
        if prefix == ([] if owner else ["override_modifier"]):
            candidates.append((export, cls, label, node, token))
    ((export, cls, label, node, token),) = candidates
    symbol = f"scip-typescript npm override-proof 1.0.0 `{path}`/{label.text.decode()}#"
    definitions = [o for o in index.documents[path][1] if o.definition]
    (decl,) = [o for o in definitions if o.symbol == symbol]
    (member,) = [o for o in definitions if o.symbol == symbol + token.text.decode() + "()."]
    require(decl.span == label.byte_range and decl.enclosing == export.byte_range)
    require(member.span == token.byte_range and member.enclosing == node.byte_range)
    return cls, decl, member


def load_ts_override(stamp, sources, build, check):
    """Join the two-file TypeScript checker excerpt to its own SCIP build."""
    _, hashes, digest, _ = build
    require(set(sources) == {"base.ts", "caller.ts"})
    require(stamp.config == hashes.get("tsconfig.json"))
    require(stamp.dependencies == hashes.get("package.json"))
    require(digest == hashes.get("override.scip"))
    require(0 < len(check) <= LIMIT and sha256(check).hexdigest() == hashes.get("override.check"))
    roots: dict = {}

    def checked(path, data):
        root = parse(path, data)
        require(root and not root.has_error)
        roots[path] = root
        return root

    index = load(stamp, sources, checked, artifact=build)
    require(index.producer == ("scip-typescript", "0.6.2") and set(index.documents) == set(sources))
    original, public, local = _ts_alias(roots["caller.ts"], roots["base.ts"])
    cls, derived, source = _ts_method(index, roots, "caller.ts")
    _, base, target = _ts_method(index, roots, "base.ts", original)
    caller = sources["caller.ts"]
    require(caller[slice(*source.span)] == sources["base.ts"][slice(*target.span)])
    (heritage,) = [n for n in cls.named_children if n.type == "class_heritage"]
    (clause,) = heritage.named_children
    (parent,) = clause.named_children
    require(
        clause.type == "extends_clause"
        and parent.type == "identifier"
        and parent.text == local.text
    )
    mention, binding = parent.byte_range, local.byte_range
    exported = original.byte_range, public.byte_range
    for path, spans in (("caller.ts", (mention, binding)), ("base.ts", exported)):
        for span in spans:
            (use,) = [o for o in index.documents[path][1] if o.span == span]
            require(
                not use.definition and use.reference_roles in (0, 8) and use.symbol == base.symbol
            )

    # Canonical rows include complete declaration lists. Extra signatures,
    # duplicate keys, diagnostics or another build fail closed.
    labels = {"label": caller[slice(*derived.span)].decode(), "target": original.text.decode()}
    destination = [["base.ts", *target.span]]
    rows = [
        {"rev": stamp.revision, "compiler": "6.0.3", "diagnostics": 0},
        {
            **labels,
            "site": ["caller.ts", *mention],
            "from": ["caller.ts", *derived.span],
            "to": [["base.ts", *base.span]],
            "method": destination,
        },
        {**labels, "from": [["caller.ts", *source.span]], "to": destination},
    ]
    require(check == b"".join(json.dumps(r, separators=(",", ":")).encode() + b"\n" for r in rows))
    index.syntax["caller.ts"]._ts_override = TypeScriptOverride(
        source, ("base.ts", target), derived, base, mention, binding, exported
    )
    return index


@dataclass(frozen=True)
class CppOverride(Occurrence):
    # A same-file declaration, never the target of an invocation.
    base: Span


@dataclass(frozen=True)
class CppInheritance(Occurrence):
    base: Span
    mention: Span


def _clang_position(node):
    line, column = node.start_point
    return f"{line + 1}:{column + 1}"


def _cpp_declaration(node, usr, container, declarations, occurrences):
    require(node.byte_range in occurrences and usr in declarations)
    occurrence = occurrences[node.byte_range]
    require(occurrence.definition and occurrence.symbol == usr)
    lang, cursor, location, rest = declarations.pop(usr)
    require(location == "loc: " + _clang_position(node))
    require(
        rest
        == [
            "semantic-container: " + container,
            "lexical-container: " + container,
            "isRedecl: 0",
            "isDef: 1",
            "isContainer: 1",
            "isImplicit: 0",
        ]
    )
    return occurrence, lang, cursor


def _cpp_inheritance(service, child, bases, occurrences):
    # The two compiler records must describe the same base token and its owner.
    base, _ = service.named_children
    derived, clause, _ = child.named_children
    require(clause.type == "base_class_clause" and clause.text == b": Service")
    (mention,) = clause.named_children
    require(mention.type == "type_identifier" and mention.text == base.text)
    target = occurrences[base.byte_range]
    source = occurrences[derived.byte_range]
    decl = f"Service:{_clang_position(base)}"
    loc = _clang_position(mention)
    entity = f"kind: struct | name: Service | USR: {target.symbol} | lang: C++"
    specifier, reference = bases
    require(
        specifier == f"     <base>: {entity} | cursor: C++ base class specifier={decl} "
        f"[access=public isVirtual=false] | loc: {loc}"
    )
    require(
        reference
        == f"[indexEntityReference]: {entity} | cursor: TypeRef=struct {decl} | loc: {loc} "
        f"| <parent>:: kind: struct | name: Child | USR: {source.symbol} | lang: C++ "
        f"| container: [Child:{_clang_position(derived)}] | refkind: direct | role: ref"
    )
    occurrences[source.span] = CppInheritance(
        source.span, source.symbol, True, source.enclosing, False, target.span, mention.byte_range
    )


_CPP_RUN = "c:@F@run#&$@S@Service#"


def _cpp_run(run, declarations, occurrences):
    result, decl, body = run.named_children
    require(result.text == b"void" and decl.text == b"run(Service &svc)")
    token = decl.child_by_field_name("declarator")
    require(token and body.type == "compound_statement")
    _, lang, cursor = _cpp_declaration(token, _CPP_RUN, "[TU]", declarations, occurrences)
    require(
        lang == "lang: C"
        and cursor == f"cursor: FunctionDecl=run:{_clang_position(token)} (Definition)"
    )

    # Check only the straight-line calls, address and indirect call in orders.cpp.
    *calls, address, indirect = [n for n in body.named_children if n.type != "comment"]
    require(address.text == b"auto saved = static_cast<void (*)(double)>(&Alias::retry);")
    require(indirect.text == b"saved(1);")
    uses = [o for o in occurrences.values() if not o.definition]
    *invocations, value = sorted(uses, key=lambda o: o.span)
    require(address.start_byte <= value.span[0] < address.end_byte)
    require(value.symbol == "c:@S@Client@F@retry#d#S")
    literals = {b"1": "I", b"1.0": "d", b"2": "I", b"2.0": "d"}
    names = (b"Alias::retry", b"Client::retry", b"svc.retry", b"svc.retry")
    for statement, use, name in zip(calls, invocations, names, strict=True):
        (call,) = statement.named_children
        require(statement.type == "expression_statement" and call.type == "call_expression")
        callee, args = call.named_children
        (argument,) = args.named_children
        require(callee.text == name and argument.text in literals)
        require(callee.start_byte <= use.span[0] < callee.end_byte)
        code = literals[argument.text]
        expected = (
            f"c:@S@Service@F@retry#{code}#"
            if name == b"svc.retry"
            else f"c:@S@Client@F@retry#{code}#S"
        )
        require(use.symbol == expected)


def _cpp_checks(root, declarations, bases, occurrences):
    # Only the three structs and inline overloads in orders.cpp are supported.
    service, child, client, alias, run = root.named_children
    require(alias.text == b"using Alias = Client;" and run.type == "function_definition")
    overloads = (("int", "I"), ("double", "d"))
    locations: dict[str, Occurrence] = {}
    for owner, name, signatures, declaration in (
        (service, "Service", overloads, "virtual void retry({}) {{}}"),
        (child, "Child", overloads[:1], "void retry({}) override {{}}"),
        (client, "Client", overloads, "static void retry({}) {{}}"),
    ):
        require(owner.type == "struct_specifier")
        ident = owner.child_by_field_name("name")
        body = owner.child_by_field_name("body")
        require(ident and ident.text == name.encode() and body)
        # No additional specifiers such as final on the base class.
        require(owner.named_child_count == (3 if owner == child else 2))
        position = _clang_position(ident)
        if owner != client:
            _, lang, cursor = _cpp_declaration(
                ident, "c:@S@" + name, "[TU]", declarations, occurrences
            )
            require(
                lang == "lang: C++"
                and cursor == f"cursor: StructDecl={name}:{position} (Definition)"
            )
        container = f"[{name}:{position}]"
        for method, (param, code) in zip(body.named_children, signatures, strict=True):
            require(method.text == declaration.format(param).encode())
            decl = method.child_by_field_name("declarator")
            require(decl and decl.type == "function_declarator")
            token = decl.child_by_field_name("declarator")
            require(token)
            static = owner == client
            usr = f"c:@S@{name}@F@retry#{code}#" + ("S" if static else "")
            occurrence, lang, cursor = _cpp_declaration(
                token, usr, container, declarations, occurrences
            )
            require(occurrence.function == static)
            loc = _clang_position(token)
            modifier = "static" if static else "virtual"
            signature, marker, base = cursor.partition(" [Overrides @")
            require(signature == f"cursor: CXXMethod=retry:{loc} (Definition) ({modifier})")
            if owner != child:
                require(lang == "lang: C++" and not marker)
                locations[loc] = occurrence
                continue
            require(lang == "lang: C++     <attribute>: attribute(override)=")
            require(marker and base.endswith("]") and base[:-1] in locations)
            target = locations[base[:-1]]
            require(target.symbol == f"c:@S@Service@F@retry#{code}#")
            occurrences[token.byte_range] = CppOverride(
                token.byte_range, usr, True, method.byte_range, False, target.span
            )
    _cpp_run(run, declarations, occurrences)
    require(not declarations)
    _cpp_inheritance(service, child, bases, occurrences)


def _check_meter_tokens(root, source, expected):
    # Clang treats a lone CR as a line break even inside a // comment.
    require(root and not root.has_error and b"\r" not in source.replace(b"\r\n", b""))
    pending = [root]
    tokens = iter(expected.split())
    directive = None
    names = []
    end = 0
    while pending:
        node = pending.pop()
        if node.type == "preproc_include":
            require(directive is None)
            directive = node
            # Only a newline outside a comment ends the directive. Tree-sitter
            # also accepts one between #include and the header name.
            previous = node.start_byte
            for part in node.children:
                require(b"\n" not in source[previous : part.start_byte])
                previous = part.end_byte
            require(b"\n" in source[previous : node.end_byte])
        if node.child_count and node.type != "string_literal":
            pending.extend(reversed(node.children))
            continue
        require(not source[end : node.start_byte].strip())
        end = node.end_byte
        if node.type != "comment":
            require(node.text == next(tokens, None))
            if node.text in (b"retry", b"run"):
                require(node.type == "identifier")
                names.append(_clang_position(node))
    require(not source[end:].strip() and next(tokens, None) is None)
    return directive, names


def _meter_include(root, source, header, contents, rows):
    # This one include event is not a general preprocessor trace.
    directive, (retry, run, address, call) = _check_meter_tokens(
        root,
        source,
        b'#include "meter.h" int retry ( int x ) { return x + 1 ; } '
        b"int run ( int x ) { int ( * fn_ptr ) ( int ) = & retry ; "
        b"return retry ( x ) + fn_ptr ( x ) ; }",
    )
    _, (decl,) = _check_meter_tokens(parse("meter.c", contents), contents, b"int retry ( int x ) ;")
    require(directive and decl == "1:5")
    literal = directive.child_by_field_name("path")
    require(literal and literal.type == "string_literal" and literal.text == f'"{header}"'.encode())

    # Match the entire excerpt, including the header declaration and the
    # redeclaration in the translation unit. Clang columns count bytes.
    def declaration(name, pos, *, definition, redeclared):
        cursor = f"{name}:{pos}" + (" (Definition)" if definition else "")
        loc = pos if definition else f"./{header}:{pos}"
        return (
            f"[indexDeclaration]: kind: function | name: {name} | USR: c:@F@{name} | lang: C "
            f"| cursor: FunctionDecl={cursor} | loc: {loc} | semantic-container: [TU] "
            f"| lexical-container: [TU] | isRedecl: {redeclared} | isDef: {definition} "
            f"| isContainer: {definition} | isImplicit: 0"
        )

    def reference(pos, role):
        return (
            "[indexEntityReference]: kind: function | name: retry | USR: c:@F@retry | lang: C "
            f"| cursor: DeclRefExpr=retry:{retry} | loc: {pos} | <parent>:: kind: function "
            f"| name: run | USR: c:@F@run | lang: C | container: [run:{run}] "
            f"| refkind: direct | role: ref {role}"
        )

    require(
        rows
        == [
            f"[ppIncludedFile]: ./{header} | name: {literal.text.decode()} "
            f"| hash loc: {_clang_position(directive)} | isImport: 0 | isAngled: 0 | isModule: 0",
            declaration("retry", decl, definition=0, redeclared=0),
            declaration("retry", retry, definition=1, redeclared=1),
            declaration("run", run, definition=1, redeclared=0),
            reference(address, "addr"),
            reference(call, "call"),
        ]
    )
    return literal.start_byte + 1, literal.end_byte - 1


def _clang(rows, sources, path, declarations, bases):
    # C17 translates the ??/ trigraph to a backslash before joining lines.
    continuations = (b"\\", b"??/") if path == "meter.c" else (b"\\",)
    for source in sources.values():
        require(all(not line.rstrip().endswith(continuations) for line in source.splitlines()))
    lines = sources[path].splitlines(keepends=True)
    offsets = [0]
    for line in lines:
        offsets.append(offsets[-1] + len(line))
    for row in rows:
        kind, name, usr, lang, cursor, loc, *rest = row.split(" | ")
        event, category = kind.split(": kind: ")
        if path == "orders.cpp" and category == "struct" and event != "[indexDeclaration]":
            bases.append(row)
            continue
        require(
            category == "function"
            or (
                path == "orders.cpp"
                and category in {"struct", "c++-static-method", "c++-instance-method"}
            )
        )
        require(
            usr.startswith("USR: c:@") and name.startswith("name: ") and loc.startswith("loc: ")
        )
        token = name[6:].encode()
        symbol = usr[5:]
        if event == "[indexDeclaration]" and path == "orders.cpp":
            require((category == "function") == (symbol == _CPP_RUN))
            declarations[symbol] = lang, cursor, loc, rest
        else:
            expected = "lang: C" if category == "function" else "lang: C++"
            require(lang == expected and "Overrides" not in row)
        line, column = map(int, loc[5:].split(":"))
        require(1 <= line <= len(lines) and 1 <= column <= len(lines[line - 1]))
        start = offsets[line - 1] + column - 1
        if event == "[indexDeclaration]":
            require("isDef: 1" in rest)
            role = "type" if category == "struct" else "def"
        else:
            require(event == "[indexEntityReference]" and rest)
            role = {
                "role: ref call": "call",
                "role: ref call dyn": "call",
                "role: ref addr": "value",
            }.get(rest[-1], "")
            require(role and rest[-1].endswith(" dyn") == (category == "c++-instance-method"))
            if path == "orders.cpp":
                require(
                    category != "function" and symbol in declarations and _CPP_RUN in declarations
                )
                target = declarations[symbol][2].removeprefix("loc: ")
                owner = declarations[_CPP_RUN][2].removeprefix("loc: ")
                expr = "MemberRefExpr" if category == "c++-instance-method" else "DeclRefExpr"
                require(cursor.startswith(f"cursor: {expr}=retry:{target} "))
                require(
                    rest[:-1]
                    == [
                        "<parent>:: kind: function",
                        "name: run",
                        "USR: " + _CPP_RUN,
                        "lang: C",
                        f"container: [run:{owner}]",
                        "refkind: direct",
                    ]
                )
        yield role, start, token, symbol, category in {"function", "c++-static-method"}


def _go(rows):
    for row in rows:
        offset, name, symbol, role = row.split()
        require(role in {"def", "call", "value", "type", "ref", "promoted"})
        if role in {"type", "ref"}:
            require(symbol == "example.org/client." + name)
        else:
            require(symbol.endswith("." + name))
        direct = role not in {"type", "ref"} and not symbol.startswith("(")
        yield role, int(offset), name.encode(), symbol, direct


def _go_type(owner, types, occurrences):
    name = owner.child_by_field_name("type")
    require(name and name.byte_range in occurrences)
    use = occurrences[name.byte_range]
    require(not use.definition and use.symbol in types)
    return use.symbol


def _embedded(owner, types, occurrences):
    # This excerpt has one level of embedding through a local type alias.
    struct = types[owner].child_by_field_name("type")
    require(struct and struct.type == "struct_type")
    fields = struct.named_child(0)
    require(fields and fields.named_child_count == 1)
    field = fields.named_child(0)
    require(field.type == "field_declaration" and field.named_child_count == 1)
    alias = types[_go_type(field, types, occurrences)]
    require(alias.type == "type_alias")
    return _go_type(alias, types, occurrences)


@dataclass(frozen=True)
class GoCheck(Occurrence):
    # Same-file evidence travels with the visible, current type definition.
    interface: Span
    method: Span
    implements: bool


def _go_checks(rows, sources, root, types, occurrences, methods):
    source, *checks = rows
    require(source == "source " + sha256(sources["client.go"]).hexdigest())
    require(sources["go.mod"].split() == [b"module", b"example.org/client", b"go", b"1.27.3"])
    runner = "example.org/client.Runner"
    require(runner in types and types[runner].type == "type_spec")
    interface = types[runner].child_by_field_name("type")
    require(interface and interface.type == "interface_type" and interface.named_child_count == 1)
    required = interface.named_child(0)
    require(required.text == b"Retry(int) int")
    require(methods.get(f"({runner}).Retry") == required)
    # An omitted declaration could hide a method that shadows the promoted one.
    declared = {n for n in root.named_children if n.type == "method_declaration"}
    require(set(methods.values()) == declared | {required})
    target = types[runner].child_by_field_name("name").byte_range
    for row, name in zip(checks, ("Client", "Decoy"), strict=True):
        role, start, symbol, at, iface, offset, selected, result = row.split()
        require(role == "implements" and symbol == f"example.org/client.{name}" and symbol in types)
        require(types[symbol].type == "type_spec")
        span = types[symbol].child_by_field_name("name").byte_range
        require((start, at, iface) == (str(span[0]), str(target[0]), runner))
        # A declared Retry shadows the promoted method even if its signature differs.
        embedded = _embedded(symbol, types, occurrences)
        direct = f"({symbol}).Retry"
        require(selected == (direct if direct in methods else f"({embedded}).Retry"))
        require(selected in methods)
        method = methods[selected]
        token = method.child_by_field_name("name").byte_range
        require(
            offset == str(token[0]) and method.child_by_field_name("parameters").text == b"(x int)"
        )
        returns = method.child_by_field_name("result")
        require(returns and returns.text in {b"int", b"bool"})
        require(result == ("true" if returns.text == b"int" else "false"))
        occurrences[span] = GoCheck(
            span, symbol, True, types[symbol].byte_range, False, target, token, result == "true"
        )


# The pinned run bodies are straight-line, with one instruction per call in
# source order. Descriptors select the overload. Never resolve a member send.
_JVM = {"retry:(I)V": b"int", "retry:(D)V": b"double"}
_DISPATCH = {
    "Orders.java": ("invokestatic", _JVM, "invokeinterface Service.retry:(I)V"),
    "Orders.kt": ("invokestatic", _JVM, "invokeinterface Service.retry:(I)V"),
    "Orders.scala": ("invokespecial", _JVM, "invokeinterface Service.retry:(I)V"),
    "Orders.cs": (
        "call",
        {"Orders::retry(int32)": b"int", "Orders::retry(float64)": b"double"},
        "callvirt Service::retry(int32)",
    ),
    "orders.swift": (
        "function_ref",
        {"@$s6orders5retryyySiF": b"int", "@$s6orders5retryyySdF": b"double"},
        "witness_method #Service.retry",
    ),
    "orders.php": ("INIT_FCALL", {'string("retry")': b"int"}, 'INIT_METHOD_CALL string("retry")'),
}


def _instructions(path, rows):
    if path == "orders.rb":
        # FCALL means implicit self, which can still dispatch to an override.
        for row, flags in zip(rows, ("FCALL|ARGS_SIMPLE", "ARGS_SIMPLE"), strict=True):
            require(row == f"opt_send_without_block <calldata!mid:send_order, {flags}>")
            yield None
    elif path == "orders.lua":
        # GETUPVAL reads a captured slot. SELF looks up a method at runtime.
        load, call, method, send = rows
        require(load == "[4] GETUPVAL 1 0 retry" and call == "[4] CALL 1 2 1")
        require(method == '[5] SELF 1 0 "retry"' and send == "[5] CALL 1 3 1")
        yield b"local"
        yield None
    else:
        opcode, signatures, dynamic = _DISPATCH[path]
        for row in rows:
            if row == dynamic:
                yield None
                continue
            op, operand = row.split()
            require(op == opcode and operand in signatures)
            yield signatures[operand]


def _lua_capture(root, caller, target, token):
    # The excerpt omits writes to the upvalue. Accept only the two local
    # functions in declaration order, with no other code that can change it.
    retry, run = (n for n in root.named_children if not n.is_extra)
    require(root.children_by_field_name("local_declaration") == [retry, run])
    require(retry.byte_range == target.enclosing and run.byte_range == caller.enclosing)
    require(not retry.child_by_field_name("body"))
    (receiver,) = run.child_by_field_name("parameters").named_children
    require(receiver.type == "identifier" and receiver.text != token.text)
    body = run.child_by_field_name("body")
    call, send = (n for n in body.named_children if not n.is_extra)
    require(call == token.parent and send.type == "function_call")
    method = send.child_by_field_name("name")
    require(method.type == "method_index_expression")
    require(method.child_by_field_name("table").text == receiver.text)
    (argument,) = send.child_by_field_name("arguments").named_children
    require(argument.type == "number")


def _bytecode(path, rows, root, tree):
    caller = None
    functions = {}
    for span in tree.functions:
        name = root.descendant_for_byte_range(*span)
        declaration = name.parent
        if name.text == b"run":
            require(caller is None)
            caller = Occurrence(span, path + ".run", True, declaration.byte_range, True)
        elif name.text == b"retry" and declaration.text.endswith((b"{}", b"= ()", b" end")):
            words = declaration.text.lower().replace(b"(", b" ").replace(b")", b" ").split()
            (kind,) = [word for word in words if word in (b"int", b"double", b"local")]
            require(kind not in functions)
            symbol = f"{path}.retry({kind.decode()})"
            functions[kind] = Occurrence(span, symbol, True, declaration.byte_range, True)
    if caller is None or caller.enclosing is None:
        raise ValueError("missing caller")
    uses = []
    for span, kind in zip(sorted(tree.calls), _instructions(path, rows), strict=True):
        token = root.descendant_for_byte_range(*span)
        require(caller.enclosing[0] <= span[0] < span[1] <= caller.enclosing[1])
        require(token.text == (b"send_order" if path == "orders.rb" else b"retry"))
        require(tree.calls[span] == bool(kind))
        if kind:
            require(kind in functions)
            target = functions.pop(kind)
            if kind == b"local":
                _lua_capture(root, caller, target, token)
            argument = b"(2.5)" if kind == b"double" else b"(1)"
            require(root.text.startswith(argument, span[1]))
            uses.append(target)
            symbol = target.symbol
        else:
            symbol = "local dispatch"
        uses.append(Occurrence(span, symbol, False, None, bool(kind)))
    require(uses and not functions and any(not o.function for o in uses))
    return [caller, *uses]


def load_excerpt(path, stamp, sources, build):
    built, hashes, digest, data = build
    require(path in EXCERPTS and built == stamp)
    require(stamp.revision and stamp.config and stamp.dependencies)
    producer, artifact, dependencies = EXCERPTS[path]
    require(0 < len(data) <= LIMIT and sha256(data).hexdigest() == digest)
    require(digest == hashes.get(artifact))
    require(set(sources) == {path, *dependencies} and sum(map(len, sources.values())) <= LIMIT)
    for name, source in sources.items():
        require(source and sha256(source).hexdigest() == hashes.get(name))
    root = parse(path, sources[path])
    require(root and not root.has_error)
    rows = data.decode().splitlines()
    includes = {}
    if path == "meter.c":
        (dependency,) = dependencies
        span = _meter_include(root, sources[path], dependency, sources[dependency], rows)
        includes[path, span] = dependency, (0, len(sources[dependency]))
        rows = rows[2:]
    tree = syntax(path, root)
    if artifact.endswith(".ops"):
        language = Path(artifact).stem
        uses = _bytecode(path, rows, root, tree)
        return Index(stamp, {}, {path: tree}, producer, {path: (language, uses)})
    # The Go footer contains the checked source digest and two method set checks.
    methods: dict = {}
    bases: list[str] = []
    records = _clang(rows, sources, path, methods, bases) if producer == CLANG else _go(rows[:-3])
    occurrences: dict[Span, Occurrence] = {}
    definitions = {}
    types = {}
    for role, start, token, symbol, direct in records:
        span = start, start + len(token)
        require(0 <= start < span[1] <= root.end_byte and span not in occurrences)
        node = root.descendant_for_byte_range(*span)
        require(node and node.byte_range == span and node.text == token)
        parent = node.parent
        enclosing = None
        if role in {"type", "ref"}:
            require(node.type == "type_identifier" and not symbol.startswith("("))
            if role == "type":
                require(parent.type in {"type_spec", "type_alias", "struct_specifier"})
                require(parent.child_by_field_name("name") == node)
                types[symbol] = parent
                role = "def"
            else:
                require(parent.child_by_field_name("type") == node)
        else:
            require(node.type in ("identifier", "field_identifier"))
        if role == "def":
            if parent.type == "function_declarator":
                parent = parent.parent
            require(
                parent.byte_range in tree.definitions
                or types.get(symbol) == parent
                or (parent.type == "method_elem" and not direct)
            )
            if path == "client.go" and parent.type == "method_declaration":
                receiver = parent.child_by_field_name("receiver")
                require(receiver and receiver.named_child_count == 1)
                owner = _go_type(receiver.named_child(0), types, occurrences)
                require(symbol == f"({owner}).{token.decode()}")
                direct = True
            if parent.type in {"method_declaration", "method_elem"}:
                require(parent.child_by_field_name("name") == node)
                methods[symbol] = parent
            require(symbol not in definitions)
            definitions[symbol] = token, direct
            enclosing = parent.byte_range
        elif role == "promoted":
            require(span in tree.calls and not tree.calls[span])
            operand = node.parent.child_by_field_name("operand")
            require(operand and operand.type == "composite_literal")
            receiver = _embedded(_go_type(operand, types, occurrences), types, occurrences)
            require(symbol == f"({receiver}).{token.decode()}")
            tree.calls[span] = direct = True
        elif role == "call":
            require(span in tree.calls and tree.calls[span] == direct)
        elif role == "value":
            if parent.type == "qualified_identifier":
                parent = parent.parent
            value = "expression_list" if path == "client.go" else "pointer_expression"
            require(parent.type == value and span not in tree.calls)
            if value == "expression_list":
                require(parent.parent.type == "short_var_declaration")
        occurrences[span] = Occurrence(span, symbol, role == "def", enclosing, direct)
    require(occurrences)
    if path == "client.go":
        _go_checks(rows[-3:], sources, root, types, occurrences, methods)
    if path == "orders.cpp":
        _cpp_checks(root, methods, bases, occurrences)
    for o in occurrences.values():
        require(definitions.get(o.symbol) == (sources[path][slice(*o.span)], o.function))
    language = Path(path).suffix[1:]
    return Index(
        stamp, {}, {path: tree}, producer, {path: (language, list(occurrences.values()))}, includes
    )
