import json
from dataclasses import replace
from hashlib import sha256
from pathlib import Path

import pytest

from . import excerpts
from .excerpts import EXCERPTS, MATRIX, companion, load_excerpt
from .graph import Edge, Stamp, View, load
from .syntax import GRAMMARS, parse, ts_values
from .wire import LIMIT, _positions, decode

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


def test_rust_dispatch():
    folder = FIX / "dispatch"
    hashes = json.loads((folder / "sha256.json").read_bytes())
    sources = {p: (folder / p).read_bytes() for p in ("lib.rs", "worker.rs")}
    stamp = replace(A, config=digest((folder / "rust-project.json").read_bytes()))
    assert stamp.config == hashes["rust-project.json"]
    build = stamp, hashes, hashes["dispatch.scip"], (folder / "dispatch.scip").read_bytes()
    index = load(stamp, sources, parse, artifact=build)
    graph = view(index, stamp)
    run = site(graph, " run().")
    retry = site(graph, " worker/retry().")
    method = site(graph, " worker/impl#[Worker][Retry]retry().")
    trait = site(graph, " worker/Retry#retry().")
    backup = site(graph, " worker/impl#[Backup][Retry]retry().")

    def token(fragment, name=b"retry"):
        start = sources["lib.rs"].index(fragment) + fragment.index(name)
        return APP, "lib.rs", (start, start + len(name))

    call = Edge(run, token(b"rerun()", b"rerun"), retry, "confirmed_call")
    assert graph.walk(run) == graph.walk(retry, incoming=True) == [call]
    assert [e.use for e in graph.walk(retry, incoming=True, references=True)] == [
        token(b"pub use worker::{retry as"),
        token(b"as rerun", b"rerun"),
        call.use,
    ]
    assert graph.walk(method, incoming=True, references=True) == [
        Edge(run, token(b"Worker::retry"), method, "reference")
    ]
    # SCIP identifies the trait declaration, but either implementation could run.
    dynamic = token(b"service.retry")
    occurrences = index.documents["lib.rs"][1]
    assert [o.symbol for o in occurrences if o.span == dynamic[2]] == [
        graph.definitions[trait].symbol
    ]
    assert [e for e in graph.edges if e.use == dynamic] == [
        Edge(run, dynamic, None, "possible_invocation")
    ]
    assert not graph.walk(backup, incoming=True, references=True)
    coverage = graph.coverage[APP, "lib.rs"]
    assert coverage.syntax_coverage == (2, 2)
    assert coverage.semantic_coverage == (1, 2)

    hidden = View({APP: index}, {APP: stamp}, lambda p, path: path != "worker.rs")
    assert "worker.rs" not in repr(vars(hidden))
    assert hidden.coverage[APP, "lib.rs"].semantic_coverage == (0, 2)
    stale = view(index, replace(stamp, dependencies="changed"))
    assert not stale.definitions
    assert stale.coverage[APP, "lib.rs"].compiler == "stale"
    assert stale.coverage[APP, "lib.rs"].semantic_coverage is None
    for limited in (hidden, stale):
        assert [e.use for e in limited.edges] == [call.use, dynamic]
        assert all(e.kind == "possible_invocation" and e.target is None for e in limited.edges)


def test_typescript():
    path = "src/client.ts"
    data = (FIX.parents[3] / "clients/typescript" / path).read_bytes()
    sources = {path: data}
    stamp, hashes, expected, raw = manifest("client", sources)
    hashes[path] = "9d877079e82199c6e81c28c423c5ec49ae6d000f5e10ffcb8b47348000066df0"
    graph = view(load(stamp, sources, parse, artifact=(stamp, hashes, expected, raw)))
    target = site(graph, "/checkedNodeTimeout().")
    uses = graph.walk(target, incoming=True)
    sites = [target, *(e.use for e in uses)]
    assert [data.count(b"\n", 0, s[2][0]) + 1 for s in sites] == [502, 190, 606, 657]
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


def test_typescript_reads():
    # Only the file name can mark this initializer as a declaration.
    root = parse("paint.ts", b"export enum Ink { Blue }\nexport const tone = Ink.Blue;")
    assert ts_values("art.d.css/paint.ts", root)
    assert not ts_values("paint.d.css.ts", root)
    assert not ts_values("paint.d.a.b.ts", root)

    folder = FIX / "ts_values"
    pins = json.loads((folder / "sha256.json").read_bytes())
    sources = {p: (folder / p).read_bytes() for p in ("paint.ts", "colors.ts")}
    stamp = Stamp("palette", pins["tsconfig.json"], pins["package.json"])
    for path in ("tsconfig.json", "package.json"):
        assert digest((folder / path).read_bytes()) == pins[path]
    build = stamp, pins, pins["values.scip"], (folder / "values.scip").read_bytes()
    index = load(stamp, sources, parse, artifact=build)
    graph = view(index, stamp)
    sample = site(graph, "/sample().")
    dusk = site(graph, "/dusk.")
    ink = site(graph, "/ink.")
    hue = site(graph, "/hue0:")
    # Byte offsets after the emoji. SCIP also binds the imports, typeof,
    # writes and the shadowed parameter's property to the same definitions.
    expected = [
        Edge(sample, (APP, "paint.ts", span), target, "reference")
        for span, target in [
            ((202, 207), dusk),
            ((312, 317), dusk),
            ((327, 331), dusk),
            ((333, 336), ink),
            ((337, 340), hue),
        ]
    ]
    # The newline in the comment ends the return. The separate array
    # still has a compiler reference to dusk.
    detached = Edge(site(graph, "/detached()."), (APP, "paint.ts", (509, 514)), dusk, "reference")
    assert set(expected) | {detached} <= set(graph.edges)
    assert graph.typescript_reads == expected
    for hidden in sources:
        limited = View({APP: index}, {APP: stamp}, lambda _, path, deny=hidden: path != deny)
        assert not limited.typescript_reads
    for field in ("revision", "config", "dependencies"):
        assert not view(index, replace(stamp, **{field: "changed"})).typescript_reads
    assert not view(load(stamp, sources, parse), stamp).typescript_reads

    # Drop the namespace occurrence and mark the object as WriteAccess.
    # Neither member can stand on its property binding alone.
    _, occurrences = index.documents["paint.ts"]
    occurrences[:] = [
        replace(o, reference_roles=4) if o.span == (333, 336) else o
        for o in occurrences
        if o.span != (319, 326)
    ]
    assert view(index, stamp).typescript_reads == expected[:2]


def test_typescript_override():
    folder = FIX / "ts_override"
    pins = json.loads((folder / "sha256.json").read_bytes())
    for path in ("tsconfig.json", "package.json"):
        assert digest((folder / path).read_bytes()) == pins[path]
    caller = (folder / "caller.ts").read_bytes()
    base = (folder / "base.ts").read_bytes()
    for revision, name, span in (("a", b"Alpha", (94, 97)), ("b", b"Bravo", (169, 172))):
        sources = {
            "caller.ts": caller,
            "base.ts": base.replace(b"Alpha as Selected", name + b" as Selected"),
        }
        stamp = Stamp(revision, pins["tsconfig.json"], pins["package.json"])
        hashes = {**pins, **pins[revision]}
        build = stamp, hashes, hashes["override.scip"], (folder / f"{revision}.scip").read_bytes()
        check = (folder / f"{revision}.check").read_bytes()
        index = excerpts.load_ts_override(stamp, sources, build, check)
        current = view(index, stamp)
        # Excludes StaticOnly.run despite its SCIP implementation bit, the
        # transitive interface, the inherited member and the overloaded group.
        assert current.typescript_overrides == {
            (APP, "caller.ts", (122, 125)): (APP, "base.ts", span)
        }
        assert [(e.use[2], e.target) for e in current.edges if e.kind == "possible_invocation"] == [
            ((start, start + 3), None) for start in (612, 623, 634, 645, 658)
        ]
        assert not any(e.kind == "confirmed_call" for e in current.edges)
        assert not view(load(stamp, sources, parse, artifact=build), stamp).typescript_overrides
        for hidden in sources:
            limited = View({APP: index}, {APP: stamp}, lambda _, p, deny=hidden: p != deny)
            assert not limited.typescript_overrides
        for field in ("revision", "config", "dependencies"):
            assert not view(index, replace(stamp, **{field: "changed"})).typescript_overrides

        stale = {**sources, "caller.ts": caller.replace(b"x + 4", b"x + 5")}
        with pytest.raises(ValueError):
            excerpts.load_ts_override(stamp, stale, build, check)
        # Even with renewed digests the syntax and the checker must agree.
        wrong = {**sources, "caller.ts": caller.replace(b"Selected as", b"Contract as")}
        changed = {**hashes, "caller.ts": digest(wrong["caller.ts"])}
        with pytest.raises(ValueError):
            excerpts.load_ts_override(stamp, wrong, (stamp, changed, *build[2:]), check)
        for location in (b"247,250", b"326,329"):  # Static method and overload signature.
            invalid = check.replace(b"122,125", location)
            changed = {**hashes, "override.check": digest(invalid)}
            with pytest.raises(ValueError):
                excerpts.load_ts_override(stamp, sources, (stamp, changed, *build[2:]), invalid)
        for path, token in (
            ("caller.ts", (31, 37)),
            ("caller.ts", (89, 95)),
            ("base.ts", (267, 272)),
            ("base.ts", (276, 284)),
        ):
            language, occurrences = index.documents[path]
            changed = dict(index.documents)
            changed[path] = language, [o for o in occurrences if o.span != token]
            assert not view(replace(index, documents=changed), stamp).typescript_overrides
        _, occurrences = index.documents["base.ts"]
        member = next(o for o in occurrences if o.span == span)
        occurrences.append(replace(member, span=(224, 227)))
        assert not view(index, stamp).typescript_overrides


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


WEB, API = ("client", "main"), ("api", "release")
SCHEMA = (MATRIX / "openapi.json").read_bytes()
SHA = "21144481a361ce9f4ad649fa9262dabac12ae8c771ae44acba4c19a6a2be970e"
CONTRACT = ((WEB, A), (API, A), "openapi.json", "/orders/retry", "post", SHA, SCHEMA)
C, CPP, GO = ("meter", "main"), ("orders", "main"), ("client-go", "main")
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
    for project, path in [(C, "meter.c"), (CPP, "orders.cpp"), (GO, "client.go")]:
        index = companion(path, A, hashes, lambda source: source)
        # The mixed HTTP fixture publishes only files with a supported grammar.
        indexes[project] = replace(
            index,
            includes={k: v for k, v in index.includes.items() if Path(v[0]).suffix in GRAMMARS},
        )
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
    tagged_languages = {"rust", "python", "go", "java", "csharp", "c", "cpp", "php", "ruby", "lua"}
    supported = tagged_languages | {
        "typescript",
        "javascript",
        "jsx",
        "tsx",
        "scala",
        "kotlin",
        "swift",
        "shell",
    }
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


def test_python_import_values():
    folder = FIX / "values"
    hashes = json.loads((folder / "sha256.json").read_bytes())
    sources = {p: (folder / p).read_bytes() for p in hashes if p.endswith(".py")}
    build = A, hashes, hashes["values.scip"], (folder / "values.scip").read_bytes()
    graph = view(load(A, sources, parse, artifact=build))
    # Both aliased imports of work resolve, but neither proves the later value.
    # The unaliased fallback, conditional re-export and wildcard also stay unknown.
    service = site(graph, "service/retry().")
    alternate = site(graph, "alternate/retry().")
    assert {(e.use[1:], e.target) for e in graph.edges if e.kind == "reference"} == {
        # Lambda defaults see the class, bodies see the module. The fallback
        # default and both occurrences of the captured retry stay uncertain.
        (("bindings.py", (20, 25)), service),
        (("bindings.py", (46, 59)), service),
        (("bindings.py", (102, 115)), alternate),
        (("bindings.py", (141, 145)), alternate),  # Direct.pick default
        (("bindings.py", (155, 159)), service),
        (("bindings.py", (264, 277)), service),
        (("bindings.py", (332, 345)), alternate),
        (("bindings.py", (385, 389)), service),
        (("bindings.py", (479, 483)), service),  # unrelated work in the case
        (("client.py", (74, 89)), service),
        (("client.py", (120, 133)), service),
        (("client.py", (180, 193)), alternate),
        (("client.py", (229, 235)), service),  # direct
        (("client.py", (254, 259)), alternate),  # alternate.retry
        (("client.py", (289, 293)), site(graph, "client/pick().(work)")),
        (("client.py", (295, 301)), service),
        # The parser loses the case indentation. The clause still resolves,
        # but neither anext nor service.retry has an unconditional import.
        (("client.py", (470, 484)), service),
        (("client.py", (500, 506)), service),  # earlier direct
        (("compat.py", (29, 34)), service),
        # A generator and a repeated loop body can see the wildcard's binding.
        (("deferred.py", (22, 27)), alternate),
        # Only the named imports survive the competing definitions, module
        # aliases, conditional re-export and quoted annotation.
        (("proofs.py", (87, 101)), service),
        (("proofs.py", (126, 141)), service),
        (("proofs.py", (166, 179)), service),
        (("proofs.py", (552, 556)), site(graph, "client/pick().")),  # client.hidden stays uncertain
        # The import clause survives a parse error. Neither the loop's
        # bindings nor references to recovered.retry can be confirmed.
        (("recovered.py", (20, 37)), service),
        # A skipped import can leave the builtin anext or the outer retry.
        (("scopes.py", (22, 35)), alternate),
        (("scopes.py", (56, 61)), service),
        (("scopes.py", (82, 95)), service),
        (("scopes.py", (172, 186)), service),
        (("scopes.py", (211, 216)), service),  # default
        (("scopes.py", (294, 299)), alternate),
        (("scopes.py", (347, 360)), alternate),
        # Only the first iterable shares the class body's binding.
        (("scopes.py", (375, 379)), alternate),  # direct
        (("scopes.py", (405, 409)), alternate),  # first
        (("scopes.py", (574, 590)), service),  # retry as restart
        (("scopes.py", (609, 614)), site(graph, "scopes/advance().(items)")),
        (("stars.py", (22, 27)), alternate),
        (("stars.py", (38, 43)), alternate),  # before the wildcard
        # Neither retry nor direct has a proven source until the named imports.
        (("stars.py", (201, 206)), alternate),
        (("stars.py", (241, 256)), service),
        (("stars.py", (280, 285)), alternate),  # after the re-import
        (("stars.py", (295, 301)), service),
        (("stars.py", (339, 344)), site(graph, "stars/local().")),
        (("writes.py", (39, 53)), alternate),
        (("writes.py", (102, 114)), service),
        (("writes.py", (135, 151)), service),
        (("writes.py", (172, 187)), service),
        # __w and _K__w collide in K, but stay distinct at module scope.
        (("writes.py", (239, 251)), service),
        (("writes.py", (386, 389)), service),
        (("writes.py", (391, 396)), alternate),
        # The default writes changed at module scope, the lambda writes a local.
        (("writes.py", (407, 413)), service),
        # The first iterable sees the imports. The element reads the loop target.
        (("writes.py", (481, 487)), service),
        (("writes.py", (489, 494)), alternate),
    }
    advance = site(graph, "scopes/advance().")
    calls = [e for e in graph.edges if e.kind != "reference"]
    assert sorted(calls, key=lambda e: e.use) == [
        Edge(None, (APP, "client.py", (355, 360)), None, "possible_invocation"),  # print
        Edge(advance, (APP, "scopes.py", (603, 608)), None, "possible_invocation"),
        Edge(advance, (APP, "scopes.py", (617, 624)), service, "confirmed_call"),
    ]

    # Keep Python 3.12 syntax out of the Python 3.11 fixture sources.
    generic = b"""from service import retry as _K__w
class K:
    type Alias[__w] = _K__w
    def pick[__w](self): return _K__w
    def keep[__z](self): return _K__w
"""
    tree = load(A, {"generic.py": generic}, parse).syntax["generic.py"]
    start = generic.rindex(b"_K__w")
    assert tree and set(tree._import_values) == {(start, start + 5)}

    # SCIP points through private bindings to the outer function and
    # mistakes T for pick. The default still sees the module's T.
    local = {
        "local.py": b"""def _K__w(): pass

class K:
    initial = _K__w
    def __w(): pass
    selected = _K__w
    def inner(__w): return _K__w
    def outer(self): return _K__w
    def capture[_K__w](x=_K__w): pass

def T(): pass
def pick[T](x: T = T) -> T: return T
def keep[U](x): return x, T

def __w(): pass
class _K:
    other = __w
    def capture[_K__w](x=_K__w): pass

def enclosing[T]():
    def nested[T](x=T): pass

def closure():
    def T(): pass
    def nested[T](x=T): pass

def annotation[U](x: (lambda v=U: v)): pass

def inside():
    def __w(): pass
    class K:
        value = __w

def parameter(__w):
    class K:
        def method(): return __w

class J:
    def make(self, __w):
        def same(): return __w
        def inner():
            def _J__w(): pass
            return __w
        class _:
            other = __w
        class K:
            nested = __w

def before():
    def _K__w(): pass
    class K:
        first = _K__w
        def __w(): pass

def order():
    class K:
        for __w in (_K__w,):
            body = _K__w
        else:
            after = _K__w

def delayed():
    class K:
        type Alias = _K__w
        def bound[U: _K__w](): pass
        def __w(): pass

def later(): pass
class Ordered:
    type Alias = later
    def later(): pass
    for T in (): pass
    else: absent = T

class Single:
    len: object
    missing = len
    abs = 1
    plain = abs
    for sum in (1,): current = sum

def unpack():
    class K:
        d = {}
        __w, d[_K__w] = 1, 2

def annotated():
    class K:
        x: (__w := 1)
        value = _K__w

def default():
    class K:
        def g(x=(__w := 1), y=_K__w): pass

class Outer:
    def __w(): pass
    class Plain(tuple[__w]): pass
    class Generic[T](tuple[__w]): pass
    def m(self, __w):
        class Nested[U](tuple[__w]): pass

DEBUG = False
class Status: pass
def chosen(): pass
class Record:
    Status: (int if DEBUG else Status) = int
    picked = DEBUG and (chosen := 1)
    used = chosen

class Container:
    class Inner[T](tuple[__w]): pass

max: object
class Reader:
    fallback = max
    def max(): pass
    if DEBUG: filter = 1
    selected = filter
    def get(x: Status = Status) -> Status: pass
    other: Status
    class Status: pass

def build():
    class Reader:
        default = open
        def start(opener=open): pass
        def open(): pass
    return Reader

before_open = build()
def open(): pass
after_open = build()

def chain():
    class K:
        d = {}
        __w = d[_K__w] = 1

def a(): pass
def enclosing_class():
    def a(): pass
    class Wrapped:
        before = a
        ((a)): int
        after = a
    class Assigned:
        before = a
        (a): int = 1
        after = a

class Codec:
    formats = {name: compile for name in ("re", "glob")}
    saved = (compile for _ in (1, 2))
    def compile(): pass
    first = [x for x in (compile,)]
    def later(): return [compile for _ in (1,)]
    def missing(): return max
def compile(): pass

class Shelf:
    Edge = int
    Edge: object
    class Edge[Edge](tuple[Edge]): saved = Edge
    Item: object
    class Item[Item](tuple[Item]): saved = Item
    Tag = int
    del Tag
    class Tag[Tag](tuple[Tag]): saved = Tag
    Key = int
    class Key[Key](tuple[Key]): pass

def collect():
    class Batch:
        def sorted(): pass
        values = [sorted for _ in (1,)]
collect()
def sorted(): pass

class Annotations:
    Ref = int
    class Ref[Ref](tuple[Ref]):
        def read(self):
            (Ref): int
            ((Ref)): str
            return Ref
    Value = int
    class Value[Value](tuple[Value]):
        def read(self):
            (Value): int = 1
            return Value
    Idle = int
    class Idle[Idle](tuple[Idle]):
        def read(self):
            (Idle): int
    Bare = int
    class Bare[Bare](tuple[Bare]):
        def read(self):
            Bare: int
            (Bare): str
            return Bare
    Shadow = int
    class Shadow[Shadow](tuple[Shadow]):
        def read(self):
            (Shadow): int
            return lambda Shadow: Shadow

class Nested:
    Twice = int
    class Twice[Twice](tuple[Twice]):
        def read(self):
            class C:
                (Twice): int
                ((Twice)): str
                x = Twice
    Stored = int
    class Stored[Stored](tuple[Stored]):
        def read(self):
            class C:
                (Stored): int = bool
                x = Stored
    Once = int
    class Once[Once](tuple[Once]):
        def read(self):
            class C:
                (Once): int
                x = Once
    Quiet = int
    class Quiet[Quiet](tuple[Quiet]):
        def read(self):
            class C:
                (Quiet): int
                (Quiet): str
"""
    }
    index = load(A, local, parse, artifact=manifest("local", local))
    graph = view(index)
    outer = site(graph, "local/_K__w().")
    module_t = site(graph, "local/T().")
    assert {(e.use[2], e.target) for e in graph.edges} == {
        ((42, 47), outer),  # before the class binding
        ((150, 155), outer),  # method body
        ((228, 229), module_t),  # default
        ((269, 270), site(graph, "local/keep().(x)")),
        ((272, 273), module_t),
        # K.capture sees the private method. Only _K.capture sees the module.
        ((342, 347), outer),
        # enclosing has a type parameter. closure has a real local function.
        ((459, 460), site(graph, "local/closure().T().")),
        # Only same() sees the parameter. The loop iterable precedes the write.
        ((710, 713), site(graph, "local/J#make().(__w)")),
        ((1014, 1019), outer),
        ((1399, 1402), site(graph, "local/Single#abs.")),
        ((1434, 1437), site(graph, "local/Single#sum.")),
        ((1494, 1495), site(graph, "local/unpack().K#d.")),
        # Only the non-generic base sees the private method of Outer.
        ((1713, 1716), site(graph, "local/Outer#__w().")),
        ((1915, 1920), site(graph, "local/DEBUG.")),
        ((1953, 1958), site(graph, "local/DEBUG.")),
        ((2038, 2041), site(graph, "local/__w().")),
        ((2123, 2128), site(graph, "local/DEBUG.")),
        # The default is eager. The annotations depend on the Python version.
        ((2187, 2193), site(graph, "local/Status#")),
        ((2380, 2386), site(graph, "local/build().Reader#")),
        # The two builds see different open bindings at the same read sites.
        ((2402, 2407), site(graph, "local/build().")),
        ((2440, 2445), site(graph, "local/build().")),
        ((2504, 2505), site(graph, "local/chain().K#d.")),
        # Only Assigned binds a class local and skips the enclosing function.
        ((2685, 2686), site(graph, "local/a().")),
        # The first iterable sees the class. The method reads the module.
        ((2884, 2891), site(graph, "local/Codec#compile().")),
        ((2920, 2927), site(graph, "local/compile().")),
        # Edge still has a value in Shelf. Item and Tag do not.
        ((3082, 3086), site(graph, "local/Shelf#Edge#")),
        ((3131, 3135), site(graph, "local/Shelf#Item#")),
        ((3147, 3151), site(graph, "local/Shelf#Item#")),
        ((3203, 3206), site(graph, "local/Shelf#Tag#")),
        ((3218, 3221), site(graph, "local/Shelf#Tag#")),
        # No capture, so the base reads the parameter directly.
        ((3261, 3264), site(graph, "local/Shelf#Key#")),
        # The comprehension runs inside collect before the module defines sorted.
        ((3373, 3380), site(graph, "local/collect().")),
        # Only Ref captures the parameter. No annotated target is a read.
        ((3608, 3613), site(graph, "local/Annotations#Value#")),
        ((3737, 3741), site(graph, "local/Annotations#Idle#")),
        ((3835, 3839), site(graph, "local/Annotations#Bare#")),
        ((3985, 3991), site(graph, "local/Annotations#Shadow#")),
        # Twice and Once capture their parameters. Only Once keeps its read
        # in C. Stored writes a class member. Quiet has no read in C.
        ((4334, 4340), site(graph, "local/Nested#Stored#")),
        ((4596, 4600), site(graph, "local/Nested#Once#")),
        ((4646, 4651), site(graph, "local/Nested#Quiet#")),
    }
    # SCIP omits the bound. Like Alias, it can read the later class binding.
    assert index.syntax["local.py"]._local_values[1165, 1170] is None

    # Postponing annotations prevents a capture in a field annotation but
    # leaves a type alias free to capture the parameter.
    nested = local["local.py"][local["local.py"].index(b"class Nested:") :]
    future = b"from __future__ import annotations\n"
    for prefix, use, captures in (
        (b"", b"x: Twice", True),
        (future, b"x: Twice", False),
        (future, b"type X = Twice", True),
    ):
        source = prefix + nested.replace(b"x = Twice", use)
        param = source.index(b"[Twice]") + 1
        base = source.index(b"tuple[Twice]") + 6
        tree = load(A, {"nested.py": source}, parse).syntax["nested.py"]
        expected = None if captures else (param, param + 5)
        assert tree and tree._local_values[base, base + 5] == expected


def test_matrix():
    indexes = matrix()
    indexes[SERVICE] = load(
        A, SRC, parse, artifact=manifest("a", SRC), pins=dict.fromkeys(indexes, A)
    )
    heads = dict.fromkeys(indexes, A)

    def query(contract=None, hidden=None):
        return View(indexes, heads, lambda p, path: (p, path) != hidden, contract=contract)

    graph = query()
    assert all(e.target is None or e.use[0] == e.target[0] for e in graph.edges)
    for caller, callee in (
        ("c:@F@run", "c:@F@retry"),
        ("example.org/client.Promoted", "(example.org/client.Worker).Retry"),
        ("example.org/client.Run", "example.org/client.helper"),
        ("example.org/client.helper", "example.org/client.retry"),
    ):
        (call,) = graph.walk(site(graph, caller))
        assert call.target == site(graph, callee)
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
    base = site(graph, "service/Service#")
    run = site(graph, "service/Service#run().")
    assert graph.walk(run)[0].target == handler
    methods = site(graph, "service/methods().")
    override = site(graph, "service/Override#run().")
    inherited = site(graph, "service/Inherited#")
    child = site(graph, "service/Override#")
    for subclass in (inherited, child):
        (parent,) = graph.walk(subclass, references=True)
        assert parent.target == base
    assert [e.target for e in graph.walk(methods, references=True)] == [
        inherited,
        run,
        child,
        override,
    ]
    assert not graph.walk(methods)
    # SCIP names the statically declared method even when the receiver can override it.
    start = site(graph, "service/start().")
    (dispatch,) = [e for e in graph.edges if e.caller == start and e.use[2] == (148, 151)]
    _, occurrences = indexes[API].documents["service.py"]
    assert [o.symbol for o in occurrences if o.span == dispatch.use[2]] == [
        graph.definitions[run].symbol
    ]
    assert dispatch.kind == "possible_invocation" and dispatch.target is None
    assert graph.coverage[WEB, "app.ts"].semantic_coverage == (2, 5)
    assert graph.coverage[API, "service.py"].semantic_coverage == (1, 3)
    assert [e.target for e in graph.walk(site(graph, "`api.m`/go()."))] == [
        site(graph, "`api.x`/direct()."),
        site(graph, " api/local()."),
    ]
    # scip-python reuses service/retry even in the alternate import clauses.
    # Neither these nor the two conditional re-exports prove an exact target.
    uncertain = {
        ("api/service.py", (183, 188)),
        ("compat.py", (115, 120)),
        ("rebound.py", (320, 325)),
        ("rebound.py", (19, 36)),  # from compat import retry as indirect
        ("api/m.py", (41, 46)),  # from .service import retry
    }
    assert not [e for e in graph.edges if e.use[0] == API and e.use[1:] in uncertain]
    for path, span, target in [
        ("api/service.py", (97, 102), handler),
        ("compat.py", (29, 34), handler),
        ("rebound.py", (268, 273), handler),
        ("rebound.py", (91, 106), handler),  # retry as direct
        ("rebound.py", (161, 177), handler),  # retry as wrapped, later rebound
        ("wildcard.py", (22, 27), site(graph, "alternate/retry().")),
        ("api/m.py", (14, 19), site(graph, " api/local().")),
        ("api/m.py", (62, 68), site(graph, "`api.x`/direct().")),
    ]:
        assert Edge(None, (API, path, span), target, "reference") in graph.edges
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
        (C, "meter.c", [b"fn_ptr"]),
        (GO, "client.go", [b"Retry"]),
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
    ambiguous = SCHEMA.replace(
        b'"x-scip-handler":', b'"x-scip-handler": "other", "x-scip-handler":'
    )
    with pytest.raises(ValueError):
        query((*CONTRACT[:-2], digest(ambiguous), ambiguous))
    schema = json.loads(SCHEMA)
    schema["paths"][route][method]["x-scip-handler"] = None
    bad = json.dumps(schema).encode()
    with pytest.raises(ValueError):
        query((*CONTRACT[:-2], digest(bad), bad), (WEB, "generated.ts"))
    assert edge in linked.walk(handler, references=True, incoming=True)
    with pytest.raises(ValueError):
        query((*CONTRACT[:-1], SCHEMA + b" "))
    hidden = query(CONTRACT, (API, "service.py"))
    assert hidden.walk(binding, references=True) == graph.walk(binding, references=True)
    assert "service/Override#" not in repr(vars(hidden))
    assert not hidden.walk(methods, references=True)
    # Without a position encoding, a non-ASCII source cannot be mapped safely.
    changed = {"service.py": (MATRIX / "service.py").read_bytes() + "# π".encode()}
    with pytest.raises(ValueError):
        load(A, changed, parse, artifact=manifest("matrix/py", changed))
    for project in (WEB, API):
        for head in (
            replace(A, config="changed"),
            replace(A, dependencies="new"),
            replace(A, revision="new"),
        ):
            heads[project] = head
            stale = query(CONTRACT)
            assert vars(stale) == vars(query())
            if project == API:
                assert not stale.walk(methods, references=True)
        heads[project] = A

    # The same relative paths in a pinned project cannot satisfy local imports.
    path = "api/m.py"
    api = indexes[API]
    caller = replace(
        api, pins={API: A}, syntax={path: api.syntax[path]}, documents={path: api.documents[path]}
    )
    split = View({APP: caller, API: api}, {APP: A, API: A}, lambda p, path: True)
    assert split.coverage[APP, path].semantic_coverage == (0, 3)

    # A pinned foreign project is the only definition of this exact symbol.
    # Check both different producers and the two languages sharing Clang.
    for project in (GO, CPP):
        index = indexes[project]
        path, (language, occurrences) = next(iter(index.documents.items()))
        use = next(o for o in occurrences if not o.definition and o.function)
        foreign = replace(use, symbol="c:@F@retry")
        caller = replace(index, pins={C: A}, documents={path: (language, [foreign])})
        mixed = View({project: caller, C: indexes[C]}, heads, lambda *_: True)
        assert not any(e.use[0] == project and e.target for e in mixed.edges)


@pytest.mark.parametrize(
    ("path", "coverage"),
    [
        ("meter.c", (1, 2)),
        ("orders.cpp", (2, 5)),
        ("client.go", (3, 4)),
        ("Orders.java", (2, 3)),
        ("Orders.cs", (2, 3)),
        ("Orders.kt", (2, 3)),
        ("Orders.scala", (2, 3)),
        ("orders.swift", (2, 3)),
        ("orders.php", (1, 2)),
        ("orders.rb", (0, 2)),
        ("orders.lua", (1, 2)),
    ],
)
def test_excerpt_visibility(path, coverage):
    hashes = json.loads((MATRIX / "sha256.json").read_bytes())
    index = companion(path, A, hashes, lambda source: source)
    # Keep another file readable so project-level filtering cannot hide a missed file check.
    index = replace(index, syntax={**index.syntax, "README.md": None})
    current = view(index)
    assert current.coverage[APP, path].semantic_coverage == coverage
    if path in ("meter.c", "orders.cpp", "client.go"):
        assert any(e.kind == "reference" for e in current.edges)
    else:
        assert all(
            e.caller and current.definitions[e.caller].symbol.endswith(".run")
            for e in current.edges
        )
        assert len({e.target for e in current.edges if e.target}) == coverage[0]

    if path == "meter.c":
        use = APP, path, (10, 17)
        target = APP, "meter.h", (0, 18)
        assert current.includes == {use: target}
        assert target not in current.definitions and not current.walk(target, incoming=True)
        assert [e.kind for e in current.edges] == [
            "reference",
            "confirmed_call",
            "possible_invocation",
        ]
        for blocked in ({"meter.h"}, {path}, {path, "meter.h"}):
            filtered = View(
                {APP: index}, {APP: A}, lambda _, name, blocked=blocked: name not in blocked
            )
            assert not filtered.includes and "meter.h" not in repr(vars(filtered))
            if path not in blocked:
                assert filtered.edges == current.edges
        assert view(index).includes == current.includes
        missing = view(load(A, {path: (MATRIX / path).read_bytes()}, parse))
        assert not missing.includes

    if path == "orders.cpp":
        derived = site(current, "c:@S@Child")
        service = site(current, "c:@S@Service")
        inheritance = current.definitions[derived]
        assert isinstance(inheritance, excerpts.CppInheritance)
        assert derived[2] == (88, 93) and inheritance.mention == (96, 103)
        assert inheritance.base == service[2] == (7, 14)
        assert not current.walk(derived, references=True)
        assert not current.walk(service, incoming=True, references=True)

        child = site(current, "c:@S@Child@F@retry#I#")
        base = site(current, "c:@S@Service@F@retry#I#")
        (override,) = (
            o for o in current.definitions.values() if isinstance(o, excerpts.CppOverride)
        )
        assert override == current.definitions[child] and child[2] == (113, 118)
        assert override.base == base[2] == (32, 37)
        assert not current.walk(child, references=True)
        assert not current.walk(base, incoming=True, references=True)
        assert [e.use[2] for e in current.edges if e.target is None] == [
            (311, 316),
            (327, 332),
            (402, 407),
        ]
        missing = view(load(A, {path: (MATRIX / path).read_bytes()}, parse))
        assert not missing.definitions and missing.coverage[APP, path].compiler == "missing"

    if path == "client.go":
        # A second definition remains ambiguous even if the other file is hidden.
        method = site(current, "(example.org/client.Worker).Retry")
        duplicate = {"other.go": ("go", [current.definitions[method]])}
        ambiguous = replace(
            index,
            syntax=index.syntax | {"other.go": index.syntax[path]},
            documents=index.documents | duplicate,
        )
        denied = View({APP: ambiguous}, {APP: A}, lambda _, name: name != "other.go")
        assert "other.go" not in repr(vars(denied))
        assert not view(ambiguous).walk(method, incoming=True)
        assert denied.coverage[APP, path].semantic_coverage == (2, 4)
        assert not denied.walk(method, incoming=True)
        uncertain = [e for e in denied.edges if e.kind == "possible_invocation"]
        assert [(e.use[2], e.target) for e in uncertain] == [((258, 263), None), ((438, 443), None)]

    hidden = View({APP: index}, {APP: A}, lambda _, name: name != path)
    assert not hidden.edges and not hidden.definitions
    assert hidden.coverage == {(APP, "README.md"): current.coverage[APP, "README.md"]}

    # A changed build keeps syntax for unchanged bytes, but no exact targets.
    for head in (replace(A, config="release"), replace(A, dependencies="new")):
        stale = view(index, head)
        coverage = stale.coverage[APP, path]
        assert coverage.compiler == "stale" and coverage.semantic_coverage is None
        assert not stale.definitions and not stale.includes
        assert len(stale.edges) == current.coverage[APP, path].syntax_calls
        assert all(
            e.kind == "possible_invocation" and not e.target and not e.caller for e in stale.edges
        )
    changed = view(index, replace(A, revision="new"))
    assert changed.coverage[APP, path].compiler == "stale"
    assert not changed.edges and not changed.definitions and not changed.includes


def test_excerpt_size(tmp_path, monkeypatch):
    monkeypatch.setattr(excerpts, "MATRIX", tmp_path)
    sources = {p: (MATRIX / p).read_bytes() for p in ("client.go", "go.mod")}
    for path, source in sources.items():
        (tmp_path / path).write_bytes(source)
    # Pad the final row so it remains valid at either side of the byte limit.
    data = (MATRIX / "client.types").read_bytes().rstrip().ljust(LIMIT + 1)
    hashes = {p: digest(source) for p, source in sources.items()}
    hashes["client.types"] = digest(data[:-1])
    load_excerpt("client.go", A, sources, (A, hashes, digest(data[:-1]), data[:-1]))
    hashes["client.types"] = digest(data)
    with pytest.raises(ValueError):
        load_excerpt("client.go", A, sources, (A, hashes, digest(data[:-1]), data[:-1]))
    with pytest.raises(ValueError):
        load_excerpt("client.go", A, sources, (A, hashes, digest(data), data))
    # Reject the file on disk before asking the reader for any source bytes.
    (tmp_path / "client.types").write_bytes(data)
    with pytest.raises(ValueError):
        companion("client.go", A, hashes, lambda _: pytest.fail("unexpected read"))


def test_untrusted_excerpts():
    hashes = json.loads((MATRIX / "sha256.json").read_bytes())
    for name, (_, artifact, deps) in EXCERPTS.items():
        data = (MATRIX / artifact).read_bytes()
        sources = {p: (MATRIX / p).read_bytes() for p in (name, *deps)}
        build = A, hashes, hashes[artifact], data
        for path in sources:
            with pytest.raises(ValueError):
                load_excerpt(name, A, sources | {path: sources[path] + b" "}, build)
        for invalid_path in ("../" + name, "unknown.xyz"):
            with pytest.raises(ValueError):
                load_excerpt(invalid_path, A, sources, build)
            with pytest.raises(ValueError):
                companion(invalid_path, A, hashes, lambda source: source)
        for field in ("revision", "config", "dependencies"):
            empty = replace(A, **{field: ""})
            with pytest.raises(ValueError):
                load_excerpt(name, empty, sources, (empty, *build[1:]))
        with pytest.raises(ValueError):
            load_excerpt(name, replace(A, config="changed"), sources, build)
        with pytest.raises(ValueError):
            load_excerpt(name, A, sources, (A, hashes, "wrong", data))
        with pytest.raises(ValueError):
            load_excerpt(name, A, sources, (A, hashes | {artifact: "wrong"}, *build[2:]))
        missing = hashes.copy()
        del missing[artifact]
        with pytest.raises(ValueError):
            companion(name, A, missing, lambda _: pytest.fail("unexpected read"))
        shifted = (
            data.replace(b"152 retry", b"151 retry")
            .replace(b"loc: 7:19", b"loc: 7:18")
            .replace(b"loc: 14:10", b"loc: 14:9")
        )
        wrong_role = data.replace(b"ref addr", b"ref call").replace(b"retry value", b"retry call")
        invalid = [b"", shifted, wrong_role, data + data]
        if artifact.endswith(".ops"):
            ops = data.splitlines(keepends=True)
            invalid = [
                b"",
                data + data,
                b"".join(ops[:-1]),
                b"".join(reversed(ops)),
                b"unknown " + data,
            ]
            if name == "Orders.java":
                integer, double, interface = ops
                invalid.append(double + integer + interface)
                invalid.append(data.replace(b"invokestatic", b"invokevirtual", 1))
            source = sources[name]
            changes = [source.replace(b"run(", b"bad(")]
            if name == "orders.lua":
                # The excerpt keeps GETUPVAL and CALL but omits writes to the captured slot.
                changes += [
                    source.replace(b"retry(1)", b"retry = svc; retry(1)"),
                    source.replace(b"local function run", b"local retry = f; local function run"),
                    source.replace(b"svc", b"retry"),
                    source.replace(b"(2)", b"(function() retry = svc end)"),
                ]
            for changed in changes:
                with pytest.raises(ValueError):
                    load_excerpt(
                        name,
                        A,
                        {name: changed},
                        (A, hashes | {name: digest(changed)}, digest(data), data),
                    )
        elif name == "meter.c":
            source = sources[name]
            body = source.split(b"\n", 2)[2]
            commented = '#include /* měř meter.h\n */ "meter.h" // π\n'.encode() + body
            commented = commented.replace(b"\n", b"\r\n")
            for prefix, column in [(b"", 1), ("/* ž 🧪 */ ".encode(), 15)]:
                edited = prefix + commented
                excerpt = data.replace(b"hash loc: 1:1", f"hash loc: 1:{column}".encode())
                pins = hashes | {name: digest(edited), artifact: digest(excerpt)}
                index = load_excerpt(
                    name, A, sources | {name: edited}, (A, pins, digest(excerpt), excerpt)
                )
                start = edited.index(b'"meter.h"') + 1
                assert view(index).includes == {
                    (APP, name, (start, start + 7)): (APP, "meter.h", (0, 18))
                }
            with pytest.raises(ValueError):
                load_excerpt(name, A, {name: source}, build)
            # A new source pin can leave a stale call at exactly the same byte column.
            quoted = b'char *s="??/";    retry(x) + fn_ptr(x);//";'
            changes = [
                (name, source.replace(b'"meter.h"', b'"other.h"')),
                (name, source.replace(b"#include", b" #include")),
                (name, b'#include\n"meter.h"\n' + body),
                (name, b'#include // comment\n"meter.h"\n' + body),
                (name, b'#include\n/*x*/"meter.h"\n' + body),
                (name, source.replace(b"}\n\n", b"}\n#define retry(x) 0\n")),
                (name, source.replace(source.splitlines()[6], quoted)),
                ("meter.h", sources["meter.h"] + b"#define retry(x) other(x)\n"),
                ("meter.h", b"/*  retry */ " + sources["meter.h"]),
                ("meter.h", b"int retry(// ??/\nint x\n);\n"),
                ("meter.h", b"int retry(int x); // c\r#define retry(x) 0\n"),
            ]
            for tail in (b"\\ ", b"??/", b"??/\t"):
                changes.append((name, source.replace(b"&retry;", b"&retry; // " + tail)))
            for path, changed in changes:
                pins = hashes | {path: digest(changed)}
                with pytest.raises(ValueError):
                    load_excerpt(name, A, sources | {path: changed}, (A, pins, *build[2:]))
            include, header, *rows = data.splitlines(keepends=True)
            invalid.extend(
                [
                    data.removeprefix(include),
                    include + data,
                    data.replace(b"./meter.h", b"./other.h", 1),
                    data.replace(b'"meter.h"', b'"other.h"'),
                    data.replace(b"hash loc: 1:1", b"hash loc: 1:2"),
                    data.replace(b"isImport: 0", b"isImport: 1"),
                    data.replace(b"isAngled: 0", b"isAngled: 1"),
                    data.replace(b"isModule: 0", b"isModule: 1"),
                    data.replace(b"./meter.h", b"../meter.h"),
                    data.replace(b"lang: C", b"lang: unknown"),
                    data.replace(b"USR: c:@", b"USR: x:@"),
                    # Same absolute offset, but beyond the end of line 6.
                    data.replace(b"loc: 7:19", b"loc: 6:50"),
                    data.replace(b"role: ref call", b"role: ref addr"),
                    data.replace(b"indexEntityReference", b"unknown"),
                    data.replace(b"isDef: 1", b"isDef: 0"),
                    data.replace(b"isDef: 0", b"isDef: 1"),
                    data.replace(b"./meter.h:1:5", b"./meter.h:1:6"),
                    data.replace(b"retry:1:5", b"retry:1:6"),
                    data.replace(b"isRedecl: 1", b"isRedecl: 0"),
                    data.replace(b"DeclRefExpr=retry:3:17", b"DeclRefExpr=retry:1:5"),
                    data.replace(b"c:@F@retry", b"c:@F@other"),
                    data.removesuffix(rows[-1]),
                    data.replace(b"c:@F@retry", b"c:@F@missing", 1),
                    include + header + header + b"".join(rows),
                    include + header,
                    include + b"".join(rows),
                    # The token is the right length and the symbol still resolves.
                    data.replace(rows[-1], rows[-1].replace(b"name: retry", b"name: other")),
                ]
            )
        elif name == "orders.cpp":
            for changed in (
                sources[name].replace(b"retry(1);", b"retry(1); // \\ \t"),
                sources[name].replace(b"Client::retry(1.0)", b"Client::retry(1  )"),
                sources[name].replace(b"Service &svc", b"Ser&svc"),
                sources[name].replace(b"svc.retry(2.0)", b"svc.retry(2  )"),
                sources[name].replace(b"(*)(double)", b"(*)(int   )"),
                sources[name].replace(b"struct Service {", b"struct Service final {"),
                sources[name].replace(b": Service", b": Client "),
                sources[name].replace(b"int) override", b"int) final   "),
                sources[name].replace(b"retry(int) override", b"retry(double) override"),
            ):
                pins = hashes | {name: digest(changed)}
                with pytest.raises(ValueError):
                    load_excerpt(name, A, {name: changed}, (A, pins, *build[2:]))
            rows = data.splitlines(keepends=True)
            override = next(row for row in rows if b"[Overrides @" in row)
            classes = [row for row in rows if b": kind: struct |" in row]
            service, child, specifier, reference = classes
            invalid.extend(data.replace(row, b"") for row in (*classes, override))
            for row in rows:
                if row.startswith(b"[indexEntityReference]") and b"@retry#" in row:
                    old, new = (b"#I#", b"#d#") if b"#I#" in row else (b"#d#", b"#I#")
                    invalid.append(data.replace(row, row.replace(old, new)))
            invalid.extend(
                [
                    data + reference,
                    data.replace(b"c:@F@run#&$@S@Service#", b"c:@F@run#&$@S@Child#"),
                    data.replace(b"DeclRefExpr=retry:10:15", b"DeclRefExpr=retry:9:15"),
                    data.replace(b"container: [run:13:6]", b"container: [run:13:7]"),
                    data.replace(
                        service, service.replace(b"(Definition)", b"(Definition) [Overrides @2:16]")
                    ),
                    data.replace(b"StructDecl=Service:1:8", b"StructDecl=Service:5:16"),
                    data.replace(child, child.replace(b"c:@S@Child", b"c:@S@Service")),
                    data.replace(specifier, specifier.replace(b"c:@S@Service", b"c:@S@Client")),
                    data.replace(b"isVirtual=false", b"isVirtual=true"),
                    data.replace(b"loc: 5:16", b"loc: 5:15", 1),
                    data.replace(reference, reference.replace(b"5:16", b"13:10")),
                    data.replace(reference, reference.replace(b"c:@S@Child", b"c:@S@Client")),
                    data.replace(b"TypeRef=struct Service:1:8", b"TypeRef=struct Service:5:8"),
                    data.replace(
                        b"retry:2:16 (Definition) (virtual)",
                        b"retry:2:16 (Definition) (virtual) [Overrides @3:16]",
                    ),
                    data.replace(b" [Overrides @2:16]", b""),
                    data.replace(b"attribute(override)", b"attribute(final)"),
                    data.replace(b"Overrides @2:16", b"Overrides @2:16] [Overrides @3:16"),
                    data.replace(b"Overrides @2:16", b"Overrides @3:16"),
                    data.replace(b"Overrides @2:16", b"Overrides @9:15"),
                    data.replace(b"Overrides @2:16", b"Overrides @1:33"),
                    data.replace(b"retry:6:8", b"retry:6:9"),
                    data.replace(b"Child:5:8", b"Client:8:8"),
                    data.replace(b"Child@F@retry#I#", b"Child@F@retry#d#"),
                    data.replace(b"c++-static-method", b"c++-unknown"),
                    data.replace(b"ref call dyn", b"ref call"),
                    # Distinct definition spans with the same name and USR.
                    data.replace(b"Client@F@retry#d#", b"Client@F@retry#I#"),
                ]
            )
        else:
            positive, negative = data.splitlines(keepends=True)[-2:]
            invalid.extend(
                [
                    data + data.splitlines(keepends=True)[-1],
                    data.removesuffix(negative),
                    data.replace(positive, negative),
                    data.replace(b"implements 362", b"implements 363"),
                    data.replace(b"21 example.org/client.Runner", b"275 example.org/client.Worker"),
                    data.replace(
                        b"306 (example.org/client.Worker)", b"491 (example.org/client.Decoy)"
                    ),
                    data.replace(b"Retry true", b"Retry false"),
                    data.replace(b"Retry false", b"Retry true"),
                    data.replace(b"469 Alias example.org/client.Alias ref\n", b""),
                    data.replace(b"retry value", b"retry unknown"),
                    data.replace(b"client.retry", b"client.other"),
                    data.replace(b"client.retry value", b"missing.retry value"),
                    data.replace(b"Runner).Retry call", b"Worker).Retry promoted"),
                    data.replace(b"Worker).Retry promoted", b"Runner).Retry promoted"),
                    data.replace(b"Worker).Retry", b"Client).Retry"),
                    data.replace(b"377 Alias example.org/client.Alias ref\n", b""),
                    data.replace(b"client.Alias ref", b"client.Alias type"),
                    b"71 func example.org/client.func def",
                    b"152 retry example.org/client.retry def",
                    b"-1 retry example.org/client.retry def",
                    b"malformed",
                ]
            )
            # Recompute digests for altered inputs so the parser and value checks see them.
            source = sources[name]
            shadow = source + b"\nfunc (Client) Retry(x int) int { return 7 }\n"
            definitions = b"".join(row for row in data.splitlines(True) if row.endswith(b" def\n"))
            for changed, excerpt in (
                (source + b"\nfunc broken(", definitions),
                (source.replace(b"fn := retry", b"fn =  retry"), data),
                (source.replace(b"Retry(int) int", b"Retry(int) any"), data),
                (shadow, data.replace(hashes[name].encode(), digest(shadow).encode())),
                (source.ljust(LIMIT), data),
            ):
                pins = hashes | {name: digest(changed), artifact: digest(excerpt)}
                with pytest.raises(ValueError):
                    load_excerpt(
                        name,
                        A,
                        sources | {name: changed},
                        (A, pins, digest(excerpt), excerpt),
                    )
            with pytest.raises(ValueError):
                load_excerpt(name, A, {name: source}, build)
        for bad in invalid:
            assert bad != data
            with pytest.raises(ValueError):
                load_excerpt(
                    name, A, sources, (A, hashes | {artifact: digest(bad)}, digest(bad), bad)
                )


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
