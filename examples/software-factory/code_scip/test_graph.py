import json
from dataclasses import replace
from hashlib import sha256
from pathlib import Path

import pytest

from .graph import Stamp, View, load
from .syntax import GRAMMARS, parse
from .wire import LIMIT, Occurrence, _positions, decode

FIX = Path(__file__).parent / "fixtures"
APP, BRIDGE, SERVICE = ("app", "main"), ("bridge", "release"), ("service", "main")
A = Stamp("a", "debug", "lock")
LIB = "src/lib.rs"
SRC = {f"src/{p.name}": p.read_bytes() for p in (FIX / "src").glob("*.rs")}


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


def chain():
    indexes = {}
    for project, pins in [(APP, {BRIDGE: A}), (BRIDGE, {SERVICE: A}), (SERVICE, {})]:
        path = project[0] + ".rs"
        sources = {path: (FIX / "chain" / path).read_bytes()}
        indexes[project] = load(
            A, sources, parse, pins=pins, artifact=manifest("chain/" + path, sources)
        )
    return indexes


def test_chain():
    indexes = chain()
    heads = dict.fromkeys(indexes, A)
    grants = {"owner": set(indexes), "reader": {APP, SERVICE}}

    def query(user):
        return View(indexes, heads, lambda p, path: p in grants[user])

    graph = query("owner")
    start, bridge, end = [site(graph, f" {fn}().") for fn in ("start", "forward", "retry")]
    assert graph.coverage[BRIDGE, "bridge.rs"].syntax_coverage == (0, 1)
    assert graph.coverage[BRIDGE, "bridge.rs"].semantic_coverage == (1, 1)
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


MATRIX = FIX / "matrix"
WEB, API = ("client", "main"), ("api", "release")
SCHEMA = (MATRIX / "openapi.json").read_bytes()
SHA = "21144481a361ce9f4ad649fa9262dabac12ae8c771ae44acba4c19a6a2be970e"
CONTRACT = ((WEB, A), (API, A), "openapi.json", "/orders/retry", "post", SHA, SCHEMA)
CPP = ("orders", "main")
SYNTAX = ("syntax", "main")
# Source fragments with hand-labelled callee tokens. Preserve original byte offsets.
PROBES = {
    "retry.go": (
        2,
        'package demo\nimport rpc "orders"\nfunc (s Service) run() {\n'
        "rpc.«Retry»[int](1); «retry»[int](); s.«retry»(); f := retry; «f»(); }",
    ),
    "Retry.java": (
        3,
        "interface Service { void retry(int x); }\n"
        "class Retry extends Base { void run(Service svc) {\n"
        "svc.«retry»(1); super.«retry»(2); Client.<String>«retry»(null); } }",
    ),
    "Retry.cs": (
        2,
        "class Retry : Base { void Run(Service svc) {\n"
        "svc?.«retry»(1); base.«retry»(2); Client.«retry»<int>(3); «retry»<int>(4); } }",
    ),
    "retry.c": (
        None,
        "void run(struct service *svc, void (*f)(void)) {\n«retry»(); svc->«retry»(); «f»(); }",
    ),
    "retry.cpp": (
        None,
        "void run(Service &svc) {\n"
        "api::v1::«retry»<int>(1); svc.«retry»<int>(2); «retry»(«next»()); }",
    ),
    "retry.php": (
        4,
        "<?php\nfunction run($svc, $f) {\n"
        "api\\«retry»(); Client::«retry»(); $svc->«retry»(); $svc?->«retry»(); «$f»(); }",
    ),
}


def probes():
    for path, (tagged, text) in PROBES.items():
        prefix, calls = text.rsplit("\n", 1)
        data = (prefix + "\n/* Příliš 🧪 retry() */ ").replace("\n", "\r\n").encode()
        spans = []
        first, *parts = calls.split("«")
        data += first.encode()
        for part in parts:
            name, rest = part.split("»")
            spans.append((len(data), len(data) + len(name.encode())))
            data += (name + rest).encode()
        yield path, data, tagged, spans


def clang_index(hashes):
    # Only the pinned c-index-test excerpt for this translation unit.
    path = "orders.cpp"
    source = (MATRIX / path).read_bytes()
    raw = (MATRIX / "orders.clang").read_bytes()
    assert digest(source) == hashes[path] and digest(raw) == hashes["orders.clang"]
    index = load(A, {path: source}, parse)
    lines = source.splitlines(keepends=True)
    occurrences = []
    for row in raw.decode().splitlines():
        kind, name, usr, _, _, loc, *_ = row.split(" | ")
        line, column = map(int, loc.removeprefix("loc: ").split(":"))
        start = sum(map(len, lines[: line - 1])) + column - 1
        token = name.removeprefix("name: ").encode()
        span = start, start + len(token)
        assert source[slice(*span)] == token
        definition = kind.startswith("[indexDeclaration]")
        enclosing = None
        if definition:
            (enclosing,) = [s for s in index.syntax[path].definitions if s[0] <= start < s[1]]
        direct = kind.endswith(("function", "c++-static-method"))
        occurrences.append(
            Occurrence(span, usr.removeprefix("USR: "), definition, enclosing, direct)
        )
    return replace(index, producer=("clang", "21.1.8"), documents={path: ("cpp", occurrences)})


def matrix():
    indexes = {}
    hashes = json.loads((MATRIX / "sha256.json").read_bytes())
    for project, artifact, suffixes in [
        (WEB, "ts.scip", (".ts", ".js", ".tsx", ".jsx")),
        (API, "py.scip", (".py",)),
    ]:
        sources = {p: (MATRIX / p).read_bytes() for p in hashes if p.endswith(suffixes)}
        build = A, hashes, hashes[artifact], (MATRIX / artifact).read_bytes()
        indexes[project] = load(A, sources, parse, artifact=build)
    indexes[CPP] = clang_index(hashes)
    sources = {path: data for path, data, _, _ in probes()}
    sources["calls.rs"] = (MATRIX / "calls.rs").read_bytes()
    indexes[SYNTAX] = load(A, sources, parse, pins=dict.fromkeys(indexes, A))
    return indexes


def test_syntax():
    from code_symbols.labelled_sources import matrix as symbols

    sources = {p.name: p.read_bytes() for p in MATRIX.iterdir() if p.suffix in GRAMMARS}
    sources.update({f.path: f.data for f in symbols()})
    sources["alias.py"] = b"def retry(): pass\ntype retry = int\nretry()\n"
    sources["generic.py"] = b"def retry(): pass\ntype retry[T] = list[T]\nretry()\n"
    sources.update({path: data for path, data, _, _ in probes()})
    index = load(A, sources, parse)
    graph = view(index)
    tagged_languages = {"rust", "python", "go", "java", "csharp", "c", "cpp", "php"}
    supported = tagged_languages | {"typescript", "javascript", "jsx", "tsx"}
    for path, data, tagged, spans in probes():
        assert not parse(path, data).has_error
        assert sorted(index.syntax[path].calls) == spans
        assert graph.coverage[APP, path].syntax_coverage == (tagged, len(spans))
    for file in symbols():
        coverage = graph.coverage[APP, file.path]
        fact = file.facts[-1]
        assert (coverage.syntax_coverage is not None) == (fact["language"] in supported)
        assert coverage.semantic_coverage is None
        if fact["language"] in supported:
            tree = index.syntax[file.path]
            assert tree.definitions == {fact["ranges"][0]: fact["kind"]}
            if fact["language"] in tagged_languages:
                assert tree.tagged_definitions == set(tree.definitions)
    for path, tagged, names in [
        ("calls.rs", 2, ["retry", "retry", "retry", "f"]),
        ("service.py", 3, ["retry", "run", "f"]),
        ("app.ts", None, ["rerun", "rerun", "retry", "retry", "f"]),
    ]:
        tree = index.syntax[path]
        assert [sources[path][slice(*s)].decode() for s in sorted(tree.calls)] == names
        coverage = graph.coverage[APP, path]
        assert coverage.syntax_coverage == (tagged, len(names))
        assert coverage.semantic_coverage is None
    for path in ("alias.py", "generic.py"):
        assert list(index.syntax[path].calls.values()) == [False]
    tree = index.syntax["calls.rs"]
    assert sorted(tree.definitions.values()) == ["function", "function", "method", "method"]
    assert tree.tagged_definitions == set(tree.definitions)
    assert all(e.kind == "possible_invocation" and e.target is None for e in graph.edges)


def test_matrix():
    indexes = matrix()
    indexes[SERVICE] = load(A, SRC, parse, artifact=manifest("a", SRC), pins={WEB: A, API: A})
    heads = dict.fromkeys(indexes, A)

    def query(contract=None, hidden=None):
        return View(indexes, heads, lambda p, path: (p, path) != hidden, contract=contract)

    graph = query()
    assert all(e.target is None or e.use[0] == e.target[0] for e in graph.edges)
    run = site(graph, "c:@F@run#&$@S@Service#")
    integer = site(graph, "c:@S@Client@F@retry#I#S")
    double = site(graph, "c:@S@Client@F@retry#d#S")
    assert [e.target for e in graph.walk(run)] == [integer, double]
    assert [e.kind for e in graph.walk(double, incoming=True, references=True)] == [
        "confirmed_call",
        "reference",
    ]
    assert graph.coverage[CPP, "orders.cpp"].semantic_coverage == (2, 5)
    assert not graph.walk(site(graph, "c:@S@Child@F@retry#I#"), incoming=True, references=True)
    binding = site(graph, "`generated.ts`/retry().")
    handler = site(graph, "service/retry().")
    (alias,) = graph.walk(site(graph, "`app.ts`/start()."))
    assert alias.target == binding
    assert (MATRIX / "app.ts").read_bytes()[slice(*alias.use[2])] == b"rerun"
    assert graph.walk(site(graph, "service/Service#run()."))[0].target == handler
    assert graph.coverage[WEB, "app.ts"].semantic_coverage == (2, 5)
    assert graph.coverage[API, "service.py"].semantic_coverage == (1, 3)
    assert [e.target for e in graph.walk(site(graph, "`api.m`/go()."))] == [
        site(graph, "`api.x`/direct()."),
        site(graph, " api/local()."),
    ]
    public = (MATRIX / "public.ts").read_bytes()
    assert [
        public[slice(*e.use[2])]
        for e in graph.edges
        if e.use[1] == "public.ts" and e.target == binding and e.kind == "reference"
    ] == [b"retry", b"send"]
    for path in ("worker.js", "form.tsx", "panel.jsx"):
        assert graph.coverage[WEB, path].syntax_coverage == (None, 2)
        assert graph.coverage[WEB, path].semantic_coverage == (1, 2)
        assert any(
            e.use[1] == path and e.target == binding and e.kind == "confirmed_call"
            for e in graph.edges
        )
    assert graph.walk(site(graph, "`app.ts`/Base#"), references=True)[0].target == site(
        graph, "`app.ts`/Service#"
    )
    assert graph.walk(site(graph, "`app.ts`/Child#"), references=True)[0].target == site(
        graph, "`app.ts`/Base#"
    )
    for project, path, names in [
        (CPP, "orders.cpp", [b"retry", b"retry", b"saved"]),
        (WEB, "app.ts", [b"retry", b"retry", b"f"]),
        (API, "service.py", [b"run", b"f"]),
        (WEB, "rebound.js", [b"retry"]),
        (WEB, "caller.ts", [b"again"]),
        (API, "wildcard.py", [b"retry"]),
        (API, "api/m.py", [b"retry"]),
        (
            API,
            "rebound.py",
            b"over decorated twice wrapped retry indirect send captured".split(),
        ),
    ]:
        data = (MATRIX / path).read_bytes()
        assert [
            data[slice(*e.use[2])]
            for e in graph.edges
            if e.use[:2] == (project, path) and e.target is None
        ] == names
    assert graph.coverage[API, "rebound.py"].semantic_coverage == (2, 10)
    _, _, _, route, method, _, _ = CONTRACT
    assert f'fetch("{route}", {{ method: "{method.upper()}"' in (MATRIX / binding[1]).read_text()
    linked = query(CONTRACT)
    assert not linked.walk(binding)
    (edge,) = [e for e in linked.walk(binding, references=True) if e.kind == "service_contract"]
    assert edge.target == handler
    assert linked.edges == [*graph.edges, edge]
    assert vars(query(CONTRACT, (WEB, "openapi.json"))) == vars(graph)
    schema = json.loads(SCHEMA)
    schema["paths"][route][method]["x-scip-handler"] = None
    bad = json.dumps(schema).encode()
    with pytest.raises(ValueError):
        query((*CONTRACT[:-2], digest(bad), bad), (WEB, "generated.ts"))
    assert edge in linked.walk(handler, references=True, incoming=True)
    with pytest.raises(ValueError):
        query((*CONTRACT[:-1], SCHEMA + b" "))
    assert query(CONTRACT, (API, "service.py")).walk(binding, references=True) == graph.walk(
        binding, references=True
    )
    # Without a position encoding, a non-ASCII source cannot be mapped safely.
    changed = {"service.py": (MATRIX / "service.py").read_bytes() + "# π".encode()}
    with pytest.raises(ValueError):
        load(A, changed, parse, artifact=manifest("matrix/py", changed))
    heads[WEB] = replace(A, config="changed")
    assert not query(CONTRACT).walk(binding, references=True)

    # The same relative paths in a pinned project cannot satisfy local imports.
    path = "api/m.py"
    api = indexes[API]
    caller = replace(
        api, pins={API: A}, syntax={path: api.syntax[path]}, documents={path: api.documents[path]}
    )
    split = View({APP: caller, API: api}, {APP: A, API: A}, lambda p, path: True)
    assert split.coverage[APP, path].semantic_coverage == (0, 3)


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
    for source in (b'HELP = """one\rtwo"""', b"end\r"):
        with pytest.raises(ValueError):
            _positions(source, 1)
    path = "src/client.ts"
    data = (FIX.parents[3] / "clients/typescript" / path).read_bytes()
    for separator in ("\u2028", "\u2029"):
        sources = {path: data + separator.encode()}
        with pytest.raises(ValueError):
            load(A, sources, parse, artifact=manifest("client", sources))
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
