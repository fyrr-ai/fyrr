"""Replay compiler output for the chain and small, explicit extra packages."""

import json
from base64 import urlsafe_b64decode
from hashlib import sha256
from pathlib import Path
from typing import Any

from code_scip.graph import Index, Project, Site, Stamp, Syntax
from code_scip.wire import Occurrence, decode

from . import File, Link, Record, Report, RevisionRange, Symbol, impact
from .diagram import diagram

CHAIN = Path(__file__).parents[1] / "code_scip/fixtures/chain"
STAMP = Stamp("rev", "debug", "lock")
SERVICE, BRIDGE, APP = ("service", "main"), ("bridge", "main"), ("app", "main")
HELPER: Site = SERVICE, "service.rs", (7, 12)
TEST: Site = APP, "app.rs", (37, 42)
IMPORT: Site = APP, "app.rs", (12, 19)
SYMBOL = "rust-analyzer cargo service . retry()."


def fields(token: str) -> list[Any]:
    assert token.startswith("v1.") and "=" not in token
    return list(json.loads(urlsafe_b64decode(token[3:] + "===")))


class Build:
    def __init__(self, stamp: Stamp = STAMP) -> None:
        self.stamp = stamp
        self.indexes: dict[Project, Index] = {}
        self.records: dict[File, Record] = {}
        self.imports = {IMPORT}
        self.links: list[Link] = []
        self.denied: set[Project] = set()
        for project, pins, calls in [
            (SERVICE, [], {}),
            (BRIDGE, [SERVICE], {(28, 33): True}),
            (APP, [BRIDGE], {(47, 52): True}),
        ]:
            path = project[0] + ".rs"
            data, raw = (CHAIN / path).read_bytes(), (CHAIN / (path + ".scip")).read_bytes()
            producer, docs = decode(  # type: ignore[no-untyped-call]
                raw, {path: data}, {path: sha256(data).hexdigest()}, sha256(raw).hexdigest()
            )
            self.records[project, path] = Record("code", "_api", path, path, "r", data)
            self.indexes[project] = Index(
                stamp, dict.fromkeys(pins, stamp), {path: Syntax({}, calls)}, producer, docs
            )
        self.add("shop", "service", SYMBOL)
        self.unrelated = self.add(
            "unrelated", "local", "rust-analyzer cargo unrelated . local/retry()."
        )

    def add(self, name: str, dependency: str, symbol: str, *, is_import: bool = False) -> Site:
        project, path = (name, "main"), name + ".rs"
        use = f"use {dependency}::{symbol};" if is_import else f"{dependency}::retry();"
        data = f"// čaj 🧪\nfn {name}() {{ {use} }}".encode()
        start = data.index(b"::") + 2
        span = start, start + (len(symbol) if is_import else 5)
        pos = data.index(b"fn ") + 3
        node = pos, pos + len(name.encode())
        self.records[project, path] = Record("code", "_api", path, path, "r", data)
        occurrences = [
            Occurrence(node, name, True, (pos - 3, len(data)), True),
            Occurrence(span, symbol, False, None, False),
        ]
        if dependency == "local":
            pos = len(data) + len(b"\nmod local { fn ")
            data += b"\nmod local { fn retry() {} }"
            self.records[project, path] = self.records[project, path]._replace(data=data)
            occurrences.append(Occurrence((pos, pos + 5), symbol, True, None, True))
        if is_import:
            self.imports.add((project, path, span))
        self.indexes[project] = Index(
            self.stamp,
            {(dependency, "main"): self.stamp} if dependency != "local" else {},
            {path: Syntax({}, {} if is_import else {span: True})},
            None,
            {path: ("rust", occurrences)},
        )
        return project, path, node

    def run(
        self, change: Site | Symbol | set[File] | RevisionRange = HELPER, **options: Any
    ) -> Report:
        return impact(
            self.indexes,
            dict.fromkeys(self.indexes, self.stamp),
            lambda p, path: p not in self.denied,
            self.records,
            change,
            build_id="job",
            tests={TEST: "app::start"},
            links={HELPER: self.links},
            imports=self.imports,
            **options,
        )


def paths(report: Report) -> list[list[str]]:
    return [
        [fields(h["evidence_ref"])[2] for h in row["path"]]
        for rows in report["post_edit"].values()
        for row in rows
    ]


def test_change() -> None:
    import pytest

    build = Build()
    result = build.run(Symbol(SERVICE, SYMBOL))
    assert result == build.run()
    assert paths(result) == [
        ["service.rs", "bridge.rs"],
        ["service.rs", "shop.rs"],
        ["service.rs", "bridge.rs", "app.rs"],
        ["service.rs", "bridge.rs", "app.rs"],
    ]
    downstream = result["post_edit"]["affected"][-1]["path"]
    assert [h["kind"] for h in downstream[1:]] == ["confirmed_call", "import"]
    assert downstream[1]["caller"].endswith(" forward().")
    assert "unknown_coverage" in result["gaps"]
    revision = RevisionRange(SERVICE, "old", "rev")
    by_path = build.run({HELPER[:2]})
    assert by_path == build.run(revision, diff={revision: {"service.rs"}}.__getitem__)
    assert ["service.rs", "shop.rs"] in paths(by_path)
    assert build.run(set())["post_edit"] == {"affected": [], "tests": []}
    for change in (TEST, {TEST[:2]}):
        edited = build.run(change)
        (test,) = edited["post_edit"]["tests"]
        assert test["target"] == "app::start" and len(test["path"]) == 1
        assert test["path"][0]["evidence_ref"] in {d["evidence_ref"] for d in edited["pre_edit"]}
    with pytest.raises(ValueError):
        build.run(revision._replace(head="old"), diff=lambda r: set())
    build.denied.add(BRIDGE)
    hidden = build.run()
    assert paths(hidden) == [["service.rs", "shop.rs"]]
    assert "access_limited" in hidden["gaps"]
    assert "bridge" not in json.dumps(hidden) and "forward" not in json.dumps(hidden)
    assert build.run(TEST)["pre_edit"] == []
    assert build.run(Symbol(BRIDGE, "rust-analyzer cargo bridge . forward()."))["pre_edit"] == []
    assert not hidden["post_edit"]["tests"]

    # The only visible caller imports or takes the function value before calling it.
    shop = ("shop", "main")
    for body in ("use service::retry; retry();", "let f = service::retry; service::retry();"):
        build = Build()
        build.denied.add(BRIDGE)
        data = f"fn shop() {{ {body} }}".encode()
        build.records[shop, "shop.rs"] = build.records[shop, "shop.rs"]._replace(data=data)
        first, call = data.index(b"retry"), data.rindex(b"retry")
        use, invoked = (first, first + 5), (call, call + 5)
        build.indexes[shop].syntax["shop.rs"] = Syntax({}, {invoked: True})
        build.indexes[shop].documents["shop.rs"] = (
            "rust",
            [
                Occurrence((3, 7), "shop", True, (0, len(data)), True),
                Occurrence(use, SYMBOL, False, None, False),
                Occurrence(invoked, SYMBOL, False, None, False),
            ],
        )
        if body.startswith("use"):
            build.imports.add((shop, "shop.rs", use))
        for direct in (True, False):
            request = Symbol(SERVICE, SYMBOL) if direct else {HELPER[:2]}
            for limit in (10, 1):
                result = build.run(request, fanout=limit)
                tree = diagram(result, direct=direct)
                assert tree.text.count("confirmed_call") == 1
                assert fields(tree.evidence[1])[-1] == call
                assert ("fanout_limit" in result["gaps"]) == (limit == 1)


def test_reports() -> None:
    build = Build()
    note = BRIDGE, "bridge.rs", (7, 14)
    build.links = [
        Link("constraint", note),
        Link("prior_decision", note),
        Link("name_match", TEST),
        Link("historical_cochange", TEST),
    ]
    for revision, job in [("old", "job"), ("rev", "other"), ("rev", "job")]:
        build.links.append(Link("coverage", TEST, revision, job))
        result = build.run()
        assert [x["kind"] for x in result["pre_edit"]] == [
            "definition",
            "constraint",
            "prior_decision",
        ]
        (test,) = result["post_edit"]["tests"]
        assert test["target"] == "app::start" and "rerun();" in str(test["excerpt"])
        current = revision == "rev" and job == "job"
        assert test["coverage"] == ("measured_coverage" if current else "unknown_coverage")
        assert test["reasons"] == [
            "name_match",
            "historical_cochange",
            *(["measured_coverage"] if current else []),
            "static_association",
        ]
        assert result["gaps"] == ([] if current else ["stale_coverage", "unknown_coverage"])
        build.links.pop()
    build.links.append(Link("coverage", TEST, "rev", "job"))
    bridge = build.indexes[BRIDGE].syntax["bridge.rs"]
    assert bridge is not None
    bridge.calls[28, 33] = False
    unresolved = build.run()
    assert unresolved["gaps"] == ["unresolved_calls"]
    assert ["service.rs", "bridge.rs"] not in paths(unresolved)
    build.denied.add(BRIDGE)
    assert len(build.run()["pre_edit"]) == 1

    # This caller retains records even for projects outside the reader's grants.
    build = Build()
    shop = ("shop", "main")
    build.indexes[shop].syntax.clear()
    assert "incomplete_index" in build.run()["gaps"]
    build.denied.add(shop)
    assert "incomplete_index" not in build.run()["gaps"]


def test_limits() -> None:
    build = Build()
    root = build.add("first", "second", "second", is_import=True)
    build.add("second", "first", "first", is_import=True)
    cycle = build.run(root)
    assert paths(cycle) == [["first.rs", "second.rs"]] and "cycle" in cycle["gaps"]
    for i in range(24):
        build.add(f"pkg{i}", "service", SYMBOL)
    limited = build.run(fanout=3, depth=1)
    assert len(paths(limited)) == 3 and {"fanout_limit", "truncated"} <= set(limited["gaps"])

    # A called function follows more than a page of locals and fields.
    build = Build()
    record = build.records[HELPER[:2]]
    prefix = b"x y " * 120
    build.records[HELPER[:2]] = record._replace(data=prefix + record.data)
    definitions = [
        Occurrence((i, i + 1), f"local {i}" if i % 4 == 0 else f"field{i}", True, None, False)
        for i in range(0, len(prefix), 2)
    ]
    start = len(prefix) + HELPER[2][0]
    definitions.append(Occurrence((start, start + 5), SYMBOL, True, None, True))
    build.indexes[SERVICE].documents["service.rs"] = "rust", definitions
    result = build.run({HELPER[:2]})
    assert ["service.rs", "shop.rs"] in paths(result)
    assert "truncated" in result["gaps"]
    assert {d["excerpt"] for d in result["pre_edit"]} == {"retry", "y"}
