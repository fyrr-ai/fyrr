"""Use the pinned Rust build and the complete change-impact projection."""

import json
import subprocess
from dataclasses import replace
from hashlib import sha256
from pathlib import Path

from code_scip.graph import Index, Site, Syntax
from code_scip.wire import Occurrence, decode

from . import Record
from .rename import Plan, plan
from .replay import fixture
from .test_impact import BRIDGE, CHAIN, HELPER, STAMP, fields

SAMPLE = ("sample", "main")
LIB = "src/lib.rs"
B: Site = SAMPLE, "src/b.rs", (7, 12)
CALL: Site = SAMPLE, LIB, (61, 66)
NEW = "retry_payment"
PREFIX = "rust-analyzer cargo sample . "
A_RETRY = PREFIX + "a/retry()."
B_RETRY = PREFIX + "b/retry()."


def test_rename(tmp_path: Path) -> None:
    hashes = {
        "src/a.rs": "0ca6999c87c2a6cc24a60aac212e711649f20b7094f5eba59b2a3f3d13becd50",
        "src/b.rs": "6346c5c87b875188ff4cbacf7208136404e21f449da4b69fd4a675b2708dc11e",
        LIB: "a985e7ea10134639a8edf81a9b8fe189ed40c0c1fb64bd5eae273fd48a6bd8aa",
    }
    sources = {path: (CHAIN.parent / path).read_bytes() for path in hashes}
    producer, docs = decode(  # type: ignore[no-untyped-call]
        (CHAIN.parent / "a.scip").read_bytes(),
        sources,
        hashes,
        "345ff40ef9c02aa047f1902a54f8052e9d4dca1e93b925d8a1f77b635939c32e",
    )
    # As in the impact replay, pin the syntax spans for these exact bytes.
    syntax = {
        "src/a.rs": Syntax(
            {(0, 17): "function", (18, 43): "function"},
            {(33, 38): True},
            functions={(7, 12), (25, 28)},
        ),
        "src/b.rs": Syntax({(0, 17): "function"}, {}, functions={B[2]}),
        LIB: Syntax(
            {(37, 156): "function"},
            dict.fromkeys([(85, 90), (101, 106), (136, 137), (148, 151)], True),
            functions={(40, 46)},
        ),
    }
    index = Index(STAMP, {}, dict(syntax), producer, docs)
    records = {(SAMPLE, p): Record("code", "_api", p, p, "r", data) for p, data in sources.items()}
    approved = {f: (STAMP, r) for f, r in records.items()}
    indexes = {SAMPLE: index}
    heads = {SAMPLE: STAMP}
    denied: set[str] = set()

    def run(target: Site | str = B, name: str = NEW) -> Plan | None:
        return plan(
            indexes,
            heads,
            lambda p, path: path not in denied,
            records,
            target,
            name,
            approved=approved,
        )

    # The original root imports a::retry under an alias and takes its value.
    assert run((SAMPLE, "src/a.rs", (7, 12))) is None
    assert run() is None

    # rust-analyzer 1.100.1 excerpts for alternate roots in the same project.
    # Retain the relevant SCIP rows, including namesakes, and syntax spans.
    # The decoded a.rs and b.rs documents are identical across these builds.
    def root(data: bytes, tree: Syntax, rows: list[Occurrence], path: str = LIB) -> None:
        sources[path] = b"mod a;\nmod b;\n" + data
        index.syntax[path] = tree
        docs[path] = "rust", rows
        records[SAMPLE, path] = Record("code", "_api", path, path, "r", sources[path])
        approved[SAMPLE, path] = STAMP, records[SAMPLE, path]

    root(
        "// Příliš 🧪\nfn sample() { a::retry(); b::retry(); }\n".encode(),
        Syntax({(32, 71): "function"}, {(49, 54): True, CALL[2]: True}, functions={(35, 41)}),
        [
            Occurrence((35, 41), PREFIX + "sample().", True, (32, 71), True),
            Occurrence((49, 54), A_RETRY, False, None, False),
            Occurrence(CALL[2], B_RETRY, False, None, False),
        ],
    )
    result = run()
    assert result and run() == result
    assert result.evidence.keys() == {B, CALL}
    assert fields(result.evidence[CALL]) == ["code", "_api", LIB, LIB, "r", 55]
    (patch,) = result.patches.values()
    for path, data in sources.items():
        (tmp_path / path).parent.mkdir(exist_ok=True)
        (tmp_path / path).write_bytes(data)
    for flags in (["--check"], []):
        subprocess.run(
            ["git", "apply", *flags],
            cwd=tmp_path,
            input=patch,
            check=True,
            env={"GIT_CEILING_DIRECTORIES": str(tmp_path.parent)},
        )
    expected = {
        **sources,
        "src/b.rs": b"pub fn retry_payment() {}\n",
        LIB: sources[LIB].replace(b"b::retry()", b"b::retry_payment()"),
    }
    assert {p: (tmp_path / p).read_bytes() for p in sources} == expected

    empty = ("empty", "main")
    heads[empty] = STAMP
    assert run() is None
    indexes[empty] = Index(STAMP, {}, {}, producer, {})
    assert run() is None
    del heads[empty], indexes[empty]
    pin = approved.pop(CALL[:2])
    assert run() is None
    approved[CALL[:2]] = pin
    assert run() == result
    assert run("retry") is None
    assert run(CALL) is None
    for name in ("", "retry", "sample", "fn", "gen", "self", "bad-name", "x\ny"):
        assert run(name=name) is None
    denied.add(LIB)
    assert run() is None
    denied.clear()
    heads[SAMPLE] = replace(STAMP, dependencies="changed")
    assert run() is None
    heads[SAMPLE] = STAMP
    record = records.pop(CALL[:2])
    assert run() is None
    for changed in (record._replace(revision="next"), record._replace(data=record.data + b"\n")):
        records[CALL[:2]] = changed
        assert run() is None
    records[CALL[:2]] = record
    a = docs["src/a.rs"][1]
    pos = next(i for i, o in enumerate(a) if o.span == B[2])
    other = a[pos]
    symbol = next(o.symbol for o in docs["src/b.rs"][1] if o.span == B[2])
    a[pos] = replace(other, symbol=symbol)
    assert run() is None
    a[pos] = other
    index.producer = None
    assert run() is None
    index.producer = producer
    tree = index.syntax[LIB]
    assert tree is not None
    tree.calls[CALL[2]] = False
    assert run() is None
    tree.calls[CALL[2]] = True
    occurrences = docs[LIB][1]
    occurrences.remove(next(o for o in occurrences if o.span == CALL[2]))
    del tree.calls[CALL[2]]
    assert run() is None

    # A single import can bind both a module and a function. SCIP gives
    # only the module identity at the import, even for the re-export.
    module = PREFIX + "inner/retry/"
    function = PREFIX + "inner/retry()."
    for use, imported, call in (
        (b"use inner::retry;\npub fn go() { retry(); }\n", (78, 83), (99, 104)),
        (b"pub use inner::retry;\npub fn go() { crate::retry(); }\n", (82, 87), (110, 115)),
    ):
        root(
            b"pub mod inner { pub mod retry {} pub fn retry() {} }\n" + use,
            Syntax({(47, 64): "function"}, {call: True}, functions={(54, 59)}),
            [
                Occurrence((38, 43), module, True, (30, 46), False),
                Occurrence((54, 59), function, True, (47, 64), True),
                Occurrence(imported, module, False, (30, 46), False),
                Occurrence(call, function, False, (47, 64), True),
            ],
        )
        assert run((SAMPLE, LIB, (54, 59))) is None

    # Neither a reference nor a generated definition proves that the
    # macro argument has just one meaning.
    root(
        b"macro_rules! each { ($n:ident) => { a::$n(); b::$n(); } }\n"
        b"pub fn go() { each!(retry); b::retry(); }\n",
        Syntax({}, {(103, 108): True}),
        [
            Occurrence((92, 97), A_RETRY, False, None, False),
            Occurrence((103, 108), B_RETRY, False, None, False),
        ],
    )
    assert run() is None
    root(
        b"macro_rules! both { ($n:ident) => { fn $n() { b::$n(); } } }\nboth!(retry);\n",
        Syntax({}, {}),
        [Occurrence((81, 86), PREFIX + "retry().", True, (75, 88), True)],
    )
    assert run() is None
    root(
        b"use b::*; use std::mem::*;\npub fn go() { retry(); }\n",
        Syntax({}, {(55, 60): True}),
        [Occurrence((55, 60), B_RETRY, False, None, False)],
    )
    assert run(name="swap") is None
    del records[SAMPLE, LIB], approved[SAMPLE, LIB], index.syntax[LIB], docs[LIB]
    root(
        b"fn main() {}\n",
        Syntax({(14, 26): "function"}, {}, functions={(17, 21)}),
        [Occurrence((17, 21), PREFIX + "main().", True, (14, 26), True)],
        "src/main.rs",
    )
    assert run((SAMPLE, "src/main.rs", (17, 21)), "start") is None


def test_projection() -> None:
    build, _ = fixture()
    files = {path: r.data.decode() for (_, path), r in build.records.items()}
    raw = json.dumps(files, ensure_ascii=False, sort_keys=True).encode()
    assert (
        sha256(raw).hexdigest()
        == "23b2bf5082466769ca6f1609f3e686a8958c7fa4f5a0d98ff0fac8ef7725345b"
    )
    approved = {f: (build.stamp, r) for f, r in build.records.items()}
    heads = dict.fromkeys(build.indexes, build.stamp)
    for denied in (set(), {BRIDGE}):
        build.denied = denied
        visible = {f: r for f, r in build.records.items() if f[0] not in build.denied}
        for target in (HELPER, "retry"):
            result = plan(
                build.indexes,
                heads,
                lambda p, path: p not in build.denied,
                visible,
                target,
                NEW,
                approved=approved,
            )
            assert result is None
