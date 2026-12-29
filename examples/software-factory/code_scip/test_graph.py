from dataclasses import replace
from hashlib import sha256
from pathlib import Path

import pytest
import tree_sitter_rust as rust
import tree_sitter_typescript as ts
from tree_sitter import Language, Parser, Query, QueryCursor

from .graph import Stamp, View, load, syntax
from .wire import LIMIT, _positions, decode

FIX = Path(__file__).parent / "fixtures"
RUST = Language(rust.language())
TS = Language(ts.language_typescript())
APP, BRIDGE, SERVICE = ("app", "main"), ("bridge", "release"), ("service", "main")
A = Stamp("a", "debug", "lock")
LIB = "src/lib.rs"
SRC = {f"src/{p.name}": p.read_bytes() for p in (FIX / "src").glob("*.rs")}


def parse(path, data):
    return Parser(TS if path.endswith(".ts") else RUST).parse(data).root_node


def digest(data):
    return sha256(data).hexdigest()


def manifest(name, sources, stamp=A):
    data = (FIX / f"{name}.scip").read_bytes()
    return stamp, {p: digest(s) for p, s in sources.items()}, digest(data), data


def view(index, head=A):
    return View({APP: index}, {APP: head}, lambda p, path: True)


def site(graph, suffix):
    (match,) = [s for s, o in graph.definitions.items() if o.symbol.endswith(suffix)]
    return match


def test_alias_and_value():
    for module in ("a", "b"):
        sources = {**SRC, LIB: SRC[LIB].replace(b"use a", f"use {module}".encode())}
        stamp = replace(A, revision=module)
        index = load(stamp, sources, parse, artifact=manifest(module, sources, stamp))
        graph = view(index, stamp)
        sample = site(graph, " sample().")
        edges = graph.walk(sample, references=True)
        calls = graph.walk(sample)
        assert [graph.definitions[e.target].symbol.split()[-1] for e in calls] == [
            f"{module}/retry().",
            "b/retry().",
            "a/run().",
        ]
        assert sources[LIB][slice(*calls[0].use[2])] == b"rerun"
        retry = site(graph, " a/retry().")
        assert any(e.kind == "reference" and e.target == retry for e in edges)
        assert graph.walk(site(graph, " a/run()."))[0].target == retry
        assert [
            sources[LIB][slice(*e.use[2])] for e in graph.edges if e.kind == "possible_invocation"
        ] == [b"f"]
        stale = view(index, replace(stamp, revision="new"))
        assert not stale.edges and stale.coverage[APP, LIB].compiler == "stale"

    # Two files emit the same SCIP identity. Hiding one cannot resolve the alias.
    stamp, hashes, _, raw = manifest("a", SRC)
    duplicate = raw.replace(b"b/retry().", b"a/retry().")
    index = load(stamp, SRC, parse, artifact=(stamp, hashes, digest(duplicate), duplicate))
    graph = View({APP: index}, {APP: stamp}, lambda p, path: path != "src/a.rs")
    assert not graph.walk(site(graph, " sample()."))
    assert not graph.walk(site(graph, " a/retry()."), incoming=True, references=True)
    assert graph.coverage[APP, LIB].confirmed_calls == 0
    assert sum(e.kind == "possible_invocation" for e in graph.edges) == 4
    assert "src/a.rs" not in repr(vars(graph))


def test_typescript():
    path = "src/client.ts"
    data = (FIX.parents[3] / "clients/typescript" / path).read_bytes()
    sources = {path: data}
    stamp, hashes, expected, raw = manifest("client", sources)
    hashes[path] = "8956f464a328b783b91e87fd42a232971c361a6eaf1c726c101815b071d5b154"
    graph = view(load(stamp, sources, parse, artifact=(stamp, hashes, expected, raw)))
    target = site(graph, "/checkedNodeTimeout().")
    uses = graph.walk(target, incoming=True)
    sites = [target, *(e.use for e in uses)]
    assert [data.count(b"\n", 0, s[2][0]) + 1 for s in sites] == [492, 190, 596, 647]
    assert all(data[slice(*s[2])] == b"checkedNodeTimeout" for s in sites)
    assert all(e.caller for e in uses)
    coverage = graph.coverage[APP, path]
    assert coverage.confirmed_calls == 3 < coverage.syntax_calls
    assert coverage.producer == ("scip-typescript", "0.6.2")
    # Put two distinct SCIP identities on the call token at line 190.
    ambiguous = raw.replace(bytes([189, 1, 26, 39]), bytes([189, 1, 42, 60]))
    graph = view(
        load(stamp, sources, parse, artifact=(stamp, hashes, digest(ambiguous), ambiguous))
    )
    assert graph.walk(target, incoming=True) == uses[1:]


def test_chain():
    indexes = {}
    for project, pins in [(APP, {BRIDGE: A}), (BRIDGE, {SERVICE: A}), (SERVICE, {})]:
        path = project[0] + ".rs"
        sources = {path: (FIX / "chain" / path).read_bytes()}
        indexes[project] = load(
            A, sources, parse, pins=pins, artifact=manifest("chain/" + path, sources)
        )
    heads = dict.fromkeys(indexes, A)
    grants = {"owner": set(indexes), "reader": {APP, SERVICE}}

    def query(user):
        return View(indexes, heads, lambda p, path: p in grants[user])

    graph = query("owner")
    start, bridge, end = [site(graph, f" {fn}().") for fn in ("start", "forward", "retry")]
    calls = graph.walk(start, depth=2)
    assert [e.target for e in calls] == [bridge, end]
    assert graph.walk(end, depth=2, incoming=True) == calls[::-1]
    assert graph.walk(start) == graph.walk(start, depth=2, limit=1) == calls[:1]
    with pytest.raises(ValueError):
        graph.walk(start, depth=9)
    hidden = query("reader")
    assert not hidden.walk(start, depth=2, references=True)
    assert not hidden.walk(end, depth=2, incoming=True, references=True)
    assert "bridge" not in repr(vars(hidden))
    grants["owner"].remove(BRIDGE)
    assert vars(query("owner")) == vars(hidden)
    grants["owner"].add(BRIDGE)
    for change in ({"config": "release"}, {"dependencies": "other"}, {"revision": "next"}):
        heads[BRIDGE] = replace(A, **change)
        assert not query("owner").walk(start, depth=2)
        assert vars(query("reader")) == vars(hidden)
    heads[BRIDGE] = A
    del indexes[BRIDGE]
    del heads[BRIDGE]
    assert vars(query("owner")) == vars(hidden)


def test_syntax():
    code = b"impl Foo { fn run(&self) { b::retry(); retry::<T>(); self.retry(); f(); } }"
    root = parse(LIB, code)
    tags = QueryCursor(Query(RUST, rust.TAGS_QUERY)).captures(root)
    assert tags["definition.function"] == tags["definition.method"]
    tree = syntax(root)
    assert list(tree.definitions.values()) == ["method"]
    assert len(tags["reference.call"]) == 2
    assert [code[slice(*s)] for s in sorted(tree.calls)] == [b"retry", b"retry", b"retry", b"f"]
    graph = view(load(A, {LIB: code}, parse))
    assert graph.coverage[APP, LIB].compiler == "missing"
    assert len(graph.edges) == 4
    assert all(e.kind == "possible_invocation" and e.target is None for e in graph.edges)


def test_untrusted_input():
    stamp, hashes, expected, raw = manifest("a", SRC)
    with pytest.raises(ValueError):
        load(replace(A, revision="b"), SRC, parse, artifact=(stamp, hashes, expected, raw))
    with pytest.raises(ValueError):
        decode(raw, {**SRC, LIB: SRC[LIB] + b" "}, hashes, expected)
    with pytest.raises(ValueError):
        decode(raw, SRC, hashes, "wrong")
    for bad in (b"", raw[:-1], b"\x80" * 6, raw + b"\x1a\x00" * LIMIT):
        with pytest.raises(ValueError):
            decode(bad, SRC, hashes, digest(bad))
    for path in ("../lib.rs!", "/rc/lib.rs", "src\\lib.rs"):
        bad = raw.replace(LIB.encode(), path.encode())
        with pytest.raises(ValueError):
            decode(bad, {**SRC, path: SRC[LIB]}, {**hashes, path: hashes[LIB]}, digest(bad))


def test_offsets():
    text = "Příliš 🧪"
    source = f"//\r\n{text}rerun()".encode()
    for encoding, codec, width in [(1, "utf8", 1), (2, "utf-16-le", 2), (3, "utf-32-le", 4)]:
        column = len(text.encode(codec)) // width
        span = _positions(source, encoding)
        assert source[slice(*span(bytes([1, column, column + 5])))] == b"rerun"
        with pytest.raises(ValueError):
            span(bytes([0, 0, 4]))
        if encoding != 3:
            with pytest.raises(ValueError):
                span(bytes([1, column - 1, column + 5]))
