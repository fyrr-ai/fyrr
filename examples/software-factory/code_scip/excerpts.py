"""Read only the three pinned, single-file compiler excerpts in the matrix."""

from hashlib import sha256
from pathlib import Path

from .graph import Index
from .syntax import parse, syntax
from .wire import LIMIT, Occurrence, require

MATRIX = Path(__file__).parent / "fixtures/matrix"
CLANG = ("clang", "21.1.8")
# The build manifest selects every path. No path from an excerpt is opened.
EXCERPTS = {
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
        require(role in {"def", "call", "value"} and symbol.endswith("." + name))
        yield role, int(offset), name.encode(), symbol, not symbol.startswith("(")


def load_excerpt(path, stamp, sources, build):
    built, hashes, digest, data = build
    require(path in EXCERPTS and built == stamp)
    require(stamp.revision and stamp.config and stamp.dependencies)
    producer, _, dependencies = EXCERPTS[path]
    require(0 < len(data) <= LIMIT and sha256(data).hexdigest() == digest)
    require(set(sources) == {path, *dependencies} and sum(map(len, sources.values())) <= LIMIT)
    for name, source in sources.items():
        require(source and sha256(source).hexdigest() == hashes.get(name))
    root = parse(path, sources[path])
    require(root and not root.has_error)
    tree = syntax(path, root)
    rows = data.decode().splitlines()
    records = _clang(rows, sources, path) if producer == CLANG else _go(rows)
    occurrences = {}
    definitions = {}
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
        require(node.type in ("identifier", "field_identifier"))
        parent = node.parent
        enclosing = None
        if role == "def":
            if parent.type == "function_declarator":
                parent = parent.parent
            require(
                parent.byte_range in tree.definitions
                or (parent.type == "method_elem" and not direct)
            )
            require(symbol not in definitions)
            definitions[symbol] = token, direct
            enclosing = parent.byte_range
        elif role == "call":
            require(span in tree.calls and tree.calls[span] == direct)
        else:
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
