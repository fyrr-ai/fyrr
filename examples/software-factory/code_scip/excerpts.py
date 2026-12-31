"""Read only the pinned, single-file compiler excerpts in the matrix."""

from hashlib import sha256
from pathlib import Path

from .graph import Index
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

    def bounded(name):
        with (MATRIX / name).open("rb") as file:
            data = file.read(LIMIT + 1)
        require(0 < len(data) <= LIMIT)
        return data

    sources = {p: bounded(p) for p in (path, *dependencies)}
    build = stamp, hashes, hashes[artifact], bounded(artifact)
    return load_excerpt(path, stamp, read(sources), build)


def _clang(rows, sources, path):
    lines = sources[path].splitlines(keepends=True)
    offsets = [0]
    for line in lines:
        offsets.append(offsets[-1] + len(line))
    for row in rows:
        kind, name, usr, lang, _, loc, *rest = row.split(" | ")
        event, category = kind.split(": kind: ")
        require(
            category == "function"
            or (path == "orders.cpp" and category in {"c++-static-method", "c++-instance-method"})
        )
        expected = "lang: C" if category == "function" else "lang: C++"
        require(lang.partition("<attribute>")[0].rstrip() == expected)
        require(
            usr.startswith("USR: c:@") and name.startswith("name: ") and loc.startswith("loc: ")
        )
        token = name[6:].encode()
        symbol = usr[5:]
        if loc.startswith("loc: ./meter.h:"):
            require(path == "meter.c" and event == "[indexDeclaration]" and "isDef: 0" in rest)
            require(loc == "loc: ./meter.h:1:5" and sources["meter.h"][4:9] == token)
            yield "header", 4, token, symbol, False
            continue
        line, column = map(int, loc[5:].split(":"))
        require(1 <= line <= len(lines) and 1 <= column <= len(lines[line - 1]))
        start = offsets[line - 1] + column - 1
        if event == "[indexDeclaration]":
            require("isDef: 1" in rest)
            role = "def"
        else:
            require(event == "[indexEntityReference]" and rest)
            role = {
                "role: ref call": "call",
                "role: ref call dyn": "call",
                "role: ref addr": "value",
            }.get(rest[-1], "")
            require(role and rest[-1].endswith(" dyn") == (category == "c++-instance-method"))
        yield role, start, token, symbol, category != "c++-instance-method"


def _go(rows):
    for row in rows:
        offset, name, symbol, role = row.split()
        require(role in {"def", "call", "value", "type", "ref", "promoted"})
        require(symbol.endswith("." + name))
        direct = role not in {"type", "ref"} and not symbol.startswith("(")
        yield role, int(offset), name.encode(), symbol, direct


def _go_type(owner, types, occurrences):
    name = owner.child_by_field_name("type")
    require(name and name.byte_range in occurrences)
    use = occurrences[name.byte_range]
    require(not use.definition and use.symbol in types)
    return use.symbol


def _promoted(node, types, occurrences):
    # This excerpt has one level of embedding through a local type alias.
    # Require compiler references at each step, including the receiver literal.
    operand = node.parent.child_by_field_name("operand")
    require(operand and operand.type == "composite_literal")
    struct = types[_go_type(operand, types, occurrences)].child_by_field_name("type")
    require(struct and struct.type == "struct_type")
    fields = struct.named_child(0)
    require(fields and fields.named_child_count == 1)
    field = fields.named_child(0)
    require(field.type == "field_declaration" and field.named_child_count == 1)
    alias = types[_go_type(field, types, occurrences)]
    require(alias.type == "type_alias")
    return _go_type(alias, types, occurrences)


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
        # The local closure is captured once. SELF looks up a method at runtime.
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
    require(set(sources) == {path, *dependencies} and sum(map(len, sources.values())) <= LIMIT)
    for name, source in sources.items():
        require(source and sha256(source).hexdigest() == hashes.get(name))
    root = parse(path, sources[path])
    require(root and not root.has_error)
    tree = syntax(path, root)
    rows = data.decode().splitlines()
    if artifact.endswith(".ops"):
        language = Path(artifact).stem
        uses = _bytecode(path, rows, root, tree)
        return Index(stamp, {}, {path: tree}, producer, {path: (language, uses)})
    records = _clang(rows, sources, path) if producer == CLANG else _go(rows)
    occurrences: dict[Span, Occurrence] = {}
    definitions = {}
    types = {}
    header = None
    for role, start, token, symbol, direct in records:
        if role == "header":
            require(header is None)
            header = symbol, token
            continue
        span = start, start + len(token)
        require(0 <= start < span[1] <= root.end_byte and span not in occurrences)
        node = root.descendant_for_byte_range(*span)
        require(node and node.byte_range == span and node.text == token)
        parent = node.parent
        enclosing = None
        if role in {"type", "ref"}:
            require(node.type == "type_identifier" and not symbol.startswith("("))
            if role == "type":
                require(parent.type in {"type_spec", "type_alias"})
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
            require(symbol not in definitions)
            definitions[symbol] = token, direct
            enclosing = parent.byte_range
        elif role == "promoted":
            require(span in tree.calls and not tree.calls[span])
            receiver = _promoted(node, types, occurrences)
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
    if "meter.h" in sources:
        require(header and definitions.get(header[0]) == (header[1], True))
    for o in occurrences.values():
        require(definitions.get(o.symbol) == (sources[path][slice(*o.span)], o.function))
    language = Path(path).suffix[1:]
    return Index(stamp, {}, {path: tree}, producer, {path: (language, list(occurrences.values()))})
