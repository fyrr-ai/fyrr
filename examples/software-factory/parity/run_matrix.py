"""Replay the frozen local context checks. Emit JSON even when release is blocked."""

import argparse
import ast
import asyncio
import csv
import hashlib
import json
import os
import re
import signal
import site
import subprocess
import sys
import sysconfig
import tempfile
import time
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from copy import deepcopy
from dataclasses import replace
from importlib import import_module
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
FACTORY = HERE.parent
# The two locked projects use the same Python but install different extras.
sys.path[:0] = [str(FACTORY), str(FACTORY / "load")]
for project in ("connectors", "clients/python"):
    venv = HERE.parents[2] / project / ".venv"
    site.addsitedir(sysconfig.get_path("purelib", vars={"base": str(venv)}))

code_extract = import_module("fyrr_connectors.github.code_extract")
tree = import_module("fyrr_connectors.github.tree")

protocol = import_module("eval.replay")
load = import_module("load.replay")
RETRIEVAL = protocol.fixture
publication = import_module("code_publication")
lookup = import_module("code_symbols.lookup")
labels = import_module("code_symbols.labelled_sources")
history = import_module("code_history.history")
graph = import_module("code_scip.graph")
excerpts = import_module("code_scip.excerpts")
refs = import_module("refs.factory_refs")
impact = import_module("code_impact.replay")
code_memory = import_module("code_memory")
context = import_module("task_context")
memory = import_module("memory_admin")
recovery = import_module("cross_client_recovery")
review = import_module("memory_review")
lessons = import_module("learning.lessons")
auto = import_module("auto_learning")
handoff = import_module("handoff")
brief = import_module("working_brief")
quality = import_module("recall_quality")
startup = import_module("startup.startup")
recall = import_module("error_recall")
events = import_module("recovery.check_event")
httpx = import_module("httpx")
Client = import_module("fyrr_client").Client
CLIENTS = ("Claude Code", "Codex", "Gemini CLI")
NOTEBOOK = "a.ipynb"


def table(name):
    with (HERE / f"{name}.tsv").open(encoding="utf-8") as file:
        yield from csv.DictReader(file, delimiter="\t", quoting=csv.QUOTE_NONE)


def fixtures(download):
    for row in table("languages"):
        for path in row["paths"].split():
            text = row["source"]
            if path != NOTEBOOK:
                text = text.replace("\\n", "\n")
            yield path, row, text, "Needle"
    for item in table("held_out"):
        path = item["path"]
        row = next(r for r in table("languages") if "a" + Path(path).suffix in r["paths"].split())
        text = None
        if download:
            url = f"https://raw.githubusercontent.com/{item['repository']}/{item['commit']}/{path}"
            with urllib.request.urlopen(url, timeout=30) as response:
                data = response.read()
            if hashlib.sha256(data).hexdigest() != item["sha256"]:
                raise ValueError(f"{path}: source digest mismatch")
            start = int(item["line"]) - 1
            text = b"".join(data.splitlines(True)[start : start + 6]).decode()
        yield path, row, text, item["query"]


def check(owner, example, expected=None, observed=None, *, available=True):
    """Compare complete sets of labelled facts. Never accept duplicate or missing evidence."""
    result = dict(owner=owner, example=example, status="untested", metrics=None)
    if not available:
        result.update(status="unavailable")
    elif expected is not None:
        actual = observed or []
        correct = len(set(expected) & set(actual))
        passed = correct == len(expected) == len(actual) and correct > 0
        result.update(
            status="passed" if passed else "failed",
            metrics=dict(
                precision=[correct, len(actual)],
                recall=[correct, len(expected)],
                unknown=len(expected) - correct,
            ),
        )
    return result


def notebook_control(source, parse=ast.parse):
    """Native syntax only. Positions refer to UTF-8 bytes in the original JSON."""
    definitions: list[tuple[int, int]] = []
    references: list[tuple[int, int]] = []
    if parse:
        lines = json.loads(source)["cells"][0]["source"]
        for node in ast.walk(parse("".join(lines))):
            if isinstance(node, ast.FunctionDef):
                facts = definitions
            elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
                facts = references
            else:
                continue
            offset = source.encode().index(lines[node.lineno - 1].strip().encode())
            facts.append((offset + node.col_offset, offset + node.end_col_offset))
    return definitions, references


def controls(definitions, references):
    rows = {}
    for kind, gold, found in (
        ("syntax", (91, 114), definitions),
        ("reference-site", (129, 135), references),
    ):
        result = check(2237, f"Missing or misplaced {kind} at {gold}", [gold], found)
        result["metrics"]["span_accuracy"] = result["metrics"]["recall"]
        rows[f"native/{NOTEBOOK}/{kind}"] = result
    return rows


def task_rows():
    rows = {}
    for task in table("tasks"):
        scope = task["scope"]
        clients = CLIENTS if scope == "client" else ("shared",)
        arms = ["native", "fyrr"]
        if scope in ("code", "handoff", "common", "client"):
            arms.append("Loom")
        if scope in ("engram", "common", "client"):
            arms.append("Engram")
        for arm in arms:
            for client in clients:
                for name in task["capabilities"].split():
                    key = f"{arm}/{client}/{name}"
                    if key in rows:
                        raise ValueError(f"Duplicate task: {key}")
                    rows[key] = check(int(task["owner"]), task["failing_example"])
    return rows


def language_rows(path, row):
    for arm in ("native", "fyrr", "Loom"):
        prefix = f"{arm}/{path}/"
        yield prefix + "discovery", check(2235, f"Skip {path}")
        yield prefix + "text", check(2235, f"Miss the literal in {path}")
        yield prefix + "freshness", check(2236, "Serve previous blob after rename")
        for name, owner, example in (
            ("syntax", 2237, "Wrong definition, qualified name, signature or byte range"),
            ("resolved", 2238, "Missing reference or false exact target under partial coverage"),
        ):
            available = row["edges"] != "-" and not (name == "syntax" and row["language"] == "Docs")
            yield prefix + name, check(owner, example, available=available)
        if row["edges"] != "-":
            for edge in row["edges"].split():
                yield prefix + edge, check(2238, f"Miss {edge} or bind same-name decoy")


def denied(query, fetch):
    leaked = query["hits"] or fetch["documents"] or "Forbidden" in json.dumps([query, fetch])
    return check(2228, "Denied content or metadata", [True], [not leaked])


def task(rows, name, **checks):
    row = rows["fyrr/shared/" + name]
    row.update(status="passed" if checks and all(checks.values()) else "failed", metrics=checks)


SIGNATURES = {
    "a.rs": "fn Needle()",
    "a.py": "def Needle():",
    "a.pyw": "def Needle():",
    NOTEBOOK: "def Needle():",
    "a.pyi": "def Needle() -> int:",
    "py-script": "def Needle():",
    "a.ts": "function Needle(): number",
    "a.tsx": "function Needle()",
    "a.js": "function Needle()",
    "a.mjs": "function Needle()",
    "a.cjs": "function Needle()",
    "a.jsx": "function Needle()",
    "a.go": "func Needle()",
    "A.java": "class Needle",
    "A.kt": "class Needle",
    "A.kts": "class Needle",
    "A.cs": "class Needle",
    "a.php": "function Needle()",
    "a.c": "int Needle(void)",
    "a.h": "int Needle(void)",
    "include/a.h": "int Needle()",
    "a.cc": "int Needle()",
    "a.cpp": "int Needle()",
    "a.cxx": "int Needle()",
    "a.hpp": "int Needle()",
    "a.hxx": "int Needle()",
    "a.ipp": "int Needle()",
    "a.inl": "int Needle()",
    "A.scala": "class Needle",
    "A.sc": "class Needle",
    "a.swift": "func Needle()",
    "a.rb": "class Needle",
    "a.rake": "class Needle",
    "a.gemspec": "class Needle",
    "Gemfile": "class Needle",
    "Rakefile": "class Needle",
    "a.lua": "function Needle()",
    "a.vue": "function Needle()",
    "a.svelte": "function Needle()",
    "a.astro": "function Needle()",
    "a.sql": "CREATE TABLE Needle",
    "a.tf": 'variable "Needle"',
    "a.tfvars": "Needle",
    "a.hcl": "Needle",
    "Makefile": "Needle:",
    "Dockerfile": "FROM scratch AS Needle",
    ".github/workflows/job.yml": "Needle",
    "deploy.yaml": "name: job",
    "a.md": "# Needle",
    "query.py": "Needle",
    "query.sh": "Needle",
}


def extract(path, data, info):
    # The frozen C++ header contains no distinguishing C++ syntax.
    override = "cpp" if path == "include/a.h" else ""
    return code_extract.extract(path, data, override, info)


def syntax(path, data, info):
    """Match the declaration in the original UTF-8 blob, including its line bounds."""
    start = data.index(SIGNATURES[path].encode())
    suffix = {
        "a.vue": b"</script>",
        "a.svelte": b"</script>",
        "a.astro": b"\n---",
        "a.sql": b";",
        ".github/workflows/job.yml": b"}",
        "deploy.yaml": b", labels: {id: Needle}}",
        "query.py": b'")',
        "query.sh": b"'",
    }
    end = len(data.removesuffix(suffix.get(path, b"")))
    if path == NOTEBOOK:
        end = start + len(b"def Needle(): return 42")
    gold = lookup.location(data, start, end)
    kind = "class" if SIGNATURES[path] == "class Needle" else "function"
    kind = {
        "a.sql": "table",
        "a.tf": "variable",
        "a.tfvars": "attribute",
        "a.hcl": "attribute",
        "Makefile": "target",
        "Dockerfile": "stage",
        ".github/workflows/job.yml": "job",
        "deploy.yaml": "resource",
        "a.md": "heading",
        "query.py": "table_reference",
        "query.sh": "table_reference",
    }.get(path, kind)
    name = "job" if path == "deploy.yaml" else "Needle"
    expected = (name, SIGNATURES[path], kind, *gold.values())
    symbols = [s["code_symbol"] for s in info["sections"] if "code_symbol" in s]
    found = [
        (s["qualified_name"], s["signature"], s["kind"], *(s["source_span"][k] for k in gold))
        for s in symbols
    ]
    row = check(
        2237, "Wrong definition, qualified name, signature or byte range", [expected], found
    )
    row["metrics"]["span_accuracy"] = [int([s["source_span"] for s in symbols] == [gold]), 1]
    # Shell gets SQL names but no definitions of its own.
    if info["extraction_status"] != ("text_fallback" if path == "query.sh" else "parsed"):
        row["status"] = "failed"
    return row


SCIP = FACTORY / "code_scip/fixtures"
# Independent call token and definition byte spans. None requires uncertain dispatch.
BINDING = ("generated.ts", (44, 49))
ByteSpan = tuple[int, int]
CALLS: dict[str, tuple[str, dict[ByteSpan, tuple[str, ByteSpan] | None]]] = {
    **{
        f"A.{ext}": (
            path,
            {(180, 185): (path, (72, 77)), (198, 203): (path, (104, 109)), (222, 227): None},
        )
        for ext, path in (("java", "Orders.java"), ("cs", "Orders.cs"))
    },
    "A.kt": (
        "Orders.kt",
        {
            (128, 133): ("Orders.kt", (45, 50)),
            (141, 146): ("Orders.kt", (66, 71)),
            (160, 165): None,
        },
    ),
    "A.scala": (
        "Orders.scala",
        {
            (190, 195): ("Orders.scala", (71, 76)),
            (203, 208): ("Orders.scala", (110, 115)),
            (222, 227): None,
        },
    ),
    "a.swift": (
        "orders.swift",
        {
            (138, 143): ("orders.swift", (47, 52)),
            (151, 156): ("orders.swift", (71, 76)),
            (170, 175): None,
        },
    ),
    "a.php": ("orders.php", {(71, 76): ("orders.php", (15, 20)), (91, 96): None}),
    "a.lua": ("orders.lua", {(71, 76): ("orders.lua", (15, 20)), (88, 93): None}),
    "a.rb": ("orders.rb", {(71, 81): None, (93, 103): None}),
    "a.sh": ("orders.sh", {(44, 49): None, (56, 60): None}),
    "a.c": ("meter.c", {(134, 139): ("meter.c", (36, 41)), (145, 151): None}),
    "a.cpp": (
        "orders.cpp",
        {
            (273, 278): ("orders.cpp", (169, 174)),
            (293, 298): ("orders.cpp", (197, 202)),
            (311, 316): None,
            (327, 332): None,
            (402, 407): None,
        },
    ),
    "a.go": (
        "client.go",
        {
            (152, 157): ("client.go", (76, 81)),
            (239, 245): ("client.go", (116, 122)),
            (258, 263): None,
            (438, 443): ("client.go", (306, 311)),
        },
    ),
    "a.rs": (
        "src/lib.rs",
        {
            (85, 90): ("src/a.rs", (7, 12)),
            (101, 106): ("src/b.rs", (7, 12)),
            (136, 137): None,
            (148, 151): ("src/a.rs", (25, 28)),
        },
    ),
    "a.py": ("service.py", {(93, 98): ("service.py", (4, 9)), (148, 151): None, (184, 185): None}),
    "a.ts": (
        "app.ts",
        {
            (250, 255): BINDING,
            (350, 355): BINDING,
            (374, 379): None,
            (392, 397): None,
            (425, 426): None,
        },
    ),
    "a.tsx": ("form.tsx", {(71, 75): BINDING, (80, 81): None}),
    "a.js": ("worker.js", {(59, 63): BINDING, (68, 69): None}),
    "a.jsx": ("panel.jsx", {(64, 68): BINDING, (73, 74): None}),
}


# Non-call references in each excerpt. SCIP also covers module and parameter uses.
USES = {
    "a.c": {(109, 114): ("meter.c", (36, 41))},
    "a.cpp": {(392, 397): ("orders.cpp", (197, 202))},
    "a.go": {
        (180, 186): ("client.go", (21, 27)),
        (208, 213): ("client.go", (76, 81)),
        (298, 304): ("client.go", (275, 281)),
        (350, 356): ("client.go", (275, 281)),
        (377, 382): ("client.go", (342, 347)),
        (429, 435): ("client.go", (362, 368)),
        (469, 474): ("client.go", (342, 347)),
        (484, 489): ("client.go", (455, 460)),
    },
    "a.rs": {
        (4, 5): ("src/a.rs", (0, 44)),
        (11, 12): ("src/b.rs", (0, 18)),
        (18, 19): ("src/a.rs", (0, 44)),
        (21, 26): ("src/a.rs", (7, 12)),
        (30, 35): ("src/a.rs", (7, 12)),
        (98, 99): ("src/b.rs", (0, 18)),
        (122, 123): ("src/a.rs", (0, 44)),
        (125, 130): ("src/a.rs", (7, 12)),
        (145, 146): ("src/a.rs", (0, 44)),
    },
    "a.py": {
        (29, 34): ("service.py", (10, 15)),
        (99, 104): ("service.py", (70, 75)),
        (123, 130): ("service.py", (43, 50)),
        (144, 147): ("service.py", (118, 121)),
        (152, 157): ("service.py", (132, 137)),
        (167, 172): ("service.py", (4, 9)),
        (186, 191): ("service.py", (132, 137)),
        (211, 218): ("service.py", (43, 50)),
        (247, 254): ("service.py", (43, 50)),
        (299, 304): ("service.py", (275, 280)),
        (333, 342): ("service.py", (201, 210)),
        (343, 346): ("service.py", (60, 63)),
        (348, 356): ("service.py", (238, 246)),
        (357, 360): ("service.py", (265, 268)),
    },
    "a.ts": {
        (17, 22): BINDING,
        (146, 153): ("app.ts", (52, 59)),
        (288, 292): ("app.ts", (130, 134)),
        (323, 330): ("app.ts", (52, 59)),
        (339, 344): ("app.ts", (274, 279)),
        (370, 373): ("app.ts", (318, 321)),
        (386, 391): ("app.ts", (332, 337)),
        (416, 421): BINDING,
    },
    "a.tsx": {(9, 13): BINDING},
    "a.js": {(9, 13): BINDING},
    "a.jsx": {(9, 13): BINDING},
}
PROJECT = ("demo", "main")


def calls(view, path, gold, references=None):
    edges = [
        (e.use[2], e.target, e.kind)
        for e in view.edges
        if e.use[1] == path
        and (references is not None or e.kind != "reference" or e.use[2] in gold)
    ]
    expected_edges = [
        (use, (PROJECT, *t) if t else None, "confirmed_call" if t else "possible_invocation")
        for use, t in gold.items()
    ]
    if references is not None:
        expected_edges.extend((use, (PROJECT, *t), "reference") for use, t in references.items())
    row = check(2238, "Missing reference or false exact target", expected_edges, edges)
    exact = [e for e in edges if e[1]]
    correct = len(set(exact).intersection(expected_edges))
    expected = sum(bool(e[1]) for e in expected_edges)
    row["metrics"].update(
        source=path,
        precision=[correct, len(exact)],
        recall=[correct, expected],
        incorrect_exact_edges=len(exact) - correct,
    )
    return row


def rust_dispatch(rows, read, parse):
    folder = SCIP / "dispatch"
    hashes = json.loads((folder / "sha256.json").read_bytes())
    config = hashlib.sha256((folder / "rust-project.json").read_bytes()).hexdigest()
    stamp = graph.Stamp("dispatch", config, "lock")
    build = replace(stamp, config=hashes["rust-project.json"])
    artifact = build, hashes, hashes["dispatch.scip"], (folder / "dispatch.scip").read_bytes()
    sources = read({p: (folder / p).read_bytes() for p in ("lib.rs", "worker.rs")})
    index = graph.load(stamp, sources, parse, artifact=artifact)
    view = graph.View({PROJECT: index}, {PROJECT: stamp}, lambda _, path: path in sources)

    lib = PROJECT, "lib.rs"
    worker = PROJECT, "worker.rs"
    crate = *lib, (0, 191)
    run = *lib, (77, 80)
    module = *worker, (0, 200)
    prefix = "rust-analyzer cargo dispatch . worker/"

    def symbol(site):
        definition = view.definitions.get(site)
        return definition.symbol if definition else None

    def binding(owner, use, target, kind="reference"):
        span, name = target
        return graph.Edge(owner, (*owner[:2], use), (*worker, span), kind), prefix + name

    free = (7, 12), "retry()."
    trait = (29, 34), "Retry#"
    primary = (72, 78), "Worker#"
    backup = (142, 148), "Backup#"
    method = (112, 117), "impl#[Worker][Retry]retry()."
    other = (182, 187), "impl#[Backup][Retry]retry()."
    dynamic = graph.Edge(run, (*lib, (180, 185)), None, "possible_invocation")
    rows["fyrr/a.rs/use"] = check(
        2238,
        "Misbind a re-export, call a method value or confirm dynamic dispatch",
        [
            binding(crate, (4, 10), ((0, 200), "")),
            binding(crate, (20, 26), ((0, 200), "")),
            binding(crate, (29, 34), free),
            binding(crate, (38, 43), free),
            binding(crate, (45, 51), backup),
            binding(crate, (53, 58), trait),
            binding(crate, (60, 66), primary),
            binding(run, (95, 100), trait),
            binding(run, (108, 113), free, "confirmed_call"),
            binding(run, (152, 158), primary),
            binding(run, (160, 165), method),
            (dynamic, None),
        ],
        [(e, symbol(e.target)) for e in view.edges if e.use[:2] == lib],
    )

    # Only the syntax of an impl block relates its two resolved header tokens
    # to the method definition in its body. SCIP names alone do not prove this.
    members = {}
    root = parse("worker.rs", sources["worker.rs"])
    for item in root.named_children:
        if item.type != "impl_item" or item.has_error:
            continue
        # Each of the two frozen implementations declares a single method.
        body = item.child_by_field_name("body")
        if body.named_child_count != 1 or body.named_child(0).type != "function_item":
            continue
        site = *worker, body.named_child(0).child_by_field_name("name").byte_range
        for field in ("trait", "type"):
            token = item.child_by_field_name(field)
            if token:
                members[*worker, token.byte_range] = field, site, symbol(site)
    expected: list[tuple[object, ...]] = [(dynamic, None, None)]
    for trait_use, type_use, receiver, (span, name) in (
        ((86, 91), (96, 102), primary, method),
        ((156, 161), (166, 172), backup, other),
    ):
        for field, use, target in (("trait", trait_use, trait), ("type", type_use, receiver)):
            expected.append(
                (*binding(module, use, target), (field, (*worker, span), prefix + name))
            )
    rows["fyrr/a.rs/impl"] = check(
        2238,
        "Lose a trait or receiver binding, swap method bodies or confirm dynamic dispatch",
        expected,
        [
            (e, symbol(e.target), members.get(e.use))
            for e in view.edges
            if e.use[:2] == worker or e.use == dynamic.use
        ],
    )


def ts_current(view, file, revision):
    record = view.coverage.get(file)
    return (
        isinstance(record, graph.Coverage)
        and record.revision == revision
        and record.source_matches is True
        and record.compiler == "matched"
        and record.producer == ("scip-typescript", "0.6.2")
        and record.language == "typescript"
    )


def ts_override(read):
    folder = SCIP / "ts_override"
    caller, base = (PROJECT, "caller.ts"), (PROJECT, "base.ts")
    child = *caller, (73, 80)
    method = *caller, (122, 125)
    probe = *caller, (449, 454)
    cases = (("a", "Alpha", 66), ("b", "Bravo", 141))
    expected = [(rev, method, (*base, (start + 28, start + 31))) for rev, _, start in cases]
    observed = []

    def labelled(view, rev, name, start, target):
        parent = *base, (start, start + 5)
        declarations = (
            (child, "Derived#", (60, 155)),
            (method, "Derived#run().", (113, 153)),
            (parent, name + "#", (start - 13, start + 61)),
            (target, name + "#run().", (start + 28, start + 59)),
        )
        counts = Counter(d.symbol for d in view.definitions.values())
        for point, suffix, scope in declarations:
            symbol = f"scip-typescript npm override-proof 1.0.0 `{point[1]}`/{suffix}"
            value = view.definitions.get(point)
            if (
                counts[symbol] != 1
                or value != graph.Occurrence(point[2], symbol, True, scope, False)
                or value.definition is not True
                or not all(type(n) is int for n in (*value.span, *value.enclosing))
            ):
                return False

        # The alias, both export tokens and the extends clause must still agree.
        links = [
            graph.Edge(owner, (*file, span), parent, "reference")
            for owner, file, span in (
                (None, caller, (31, 37)),
                (None, base, (267, 272)),
                (None, base, (276, 284)),
                (child, caller, (89, 95)),
            )
        ]
        # Method values are references. No invocation can acquire a target from the pair.
        links.extend(
            graph.Edge(probe, (*caller, (pos, pos + 3)), dest, "reference")
            for pos, dest in (
                (560, method),
                (567, target),
                (574, target),
                (590, (*caller, (247, 250))),
            )
        )
        links.extend(
            graph.Edge(
                probe if pos != 658 else None,
                (*caller, (pos, pos + 3)),
                None,
                "possible_invocation",
            )
            for pos in (612, 623, 634, 645, 658)
        )
        sites = {e.use for e in links}
        actual = [
            e
            for e in view.edges
            if e.kind != "reference"
            or e.use in sites
            or e.use in view.definitions
            or view.definitions[e.target].symbol.endswith("#run().")
        ]
        return (
            all(ts_current(view, file, rev) for file in (caller, base))
            and len(view.edges) == 40  # 35 references and five unresolved invocations.
            and Counter(actual) == Counter(links)
            and all(
                type(n) is int
                for e in actual
                for s in (e.caller, e.use, e.target)
                if s
                for n in s[2]
            )
        )

    try:
        pins = json.loads((folder / "sha256.json").read_bytes())
        config, deps = (
            hashlib.sha256((folder / p).read_bytes()).hexdigest()
            for p in ("tsconfig.json", "package.json")
        )
        original = (folder / "base.ts").read_bytes()
        for (rev, name, start), (_, _, target) in zip(cases, expected, strict=True):
            stamp = graph.Stamp(rev, config, deps)
            hashes = pins | pins[rev]
            build = stamp, hashes, hashes["override.scip"], (folder / f"{rev}.scip").read_bytes()
            sources = read(
                {
                    "base.ts": original.replace(
                        b"Alpha as Selected", name.encode() + b" as Selected"
                    ),
                    "caller.ts": (folder / "caller.ts").read_bytes(),
                }
            )
            index = excerpts.load_ts_override(
                stamp, sources, build, (folder / f"{rev}.check").read_bytes()
            )
            view = graph.View(
                {PROJECT: index}, {PROJECT: stamp}, lambda _, p, files=sources: p in files
            )
            valid = index.stamp == stamp and labelled(view, rev, name, start, target)
            # This dedicated map is the only direct override relation.
            pairs = view.typescript_overrides
            if isinstance(pairs, dict):
                for left, right in pairs.items():
                    exact = valid and (left, right) == (method, target)
                    exact = exact and all(type(n) is int for n in (*left[2], *right[2]))
                    observed.append((rev, left, right) if exact else None)
    except (AttributeError, LookupError, TypeError, ValueError, OSError):
        # A malformed or incomplete build cannot establish the pair.
        observed.append(None)
    row = check(2238, "Miss a rebound method override or infer a call", expected, observed)
    row["metrics"]["incorrect_exact_edges"] = len(observed) - row["metrics"]["precision"][0]
    return row


def ts_reads(read, parse):
    folder = SCIP / "ts_values"
    pins = json.loads((folder / "sha256.json").read_bytes())
    build = graph.Stamp("palette", pins["tsconfig.json"], pins["package.json"])
    stamp = graph.Stamp(
        "palette",
        hashlib.sha256((folder / "tsconfig.json").read_bytes()).hexdigest(),
        hashlib.sha256((folder / "package.json").read_bytes()).hexdigest(),
    )
    artifact = build, pins, pins["values.scip"], (folder / "values.scip").read_bytes()
    sources = read({p: (folder / p).read_bytes() for p in ("paint.ts", "colors.ts")})
    paint = PROJECT, "paint.ts"
    colors = PROJECT, "colors.ts"
    sample = *paint, (128, 134)
    prefix = "scip-typescript npm palette 1.0.0 "
    expected = [
        (graph.Edge(sample, (*paint, use), (*colors, span), "reference"), name)
        for use, span, name in (
            ((202, 207), (13, 17), "dusk."),
            ((312, 317), (13, 17), "dusk."),
            ((327, 331), (13, 17), "dusk."),
            ((333, 336), (36, 39), "ink."),
            ((337, 340), (44, 47), "hue0:"),
        )
    ]

    def score(observed):
        row = check(
            2238,
            "Miss a value read or count a write or type query",
            [e for e, _ in expected],
            observed,
        )
        row["metrics"]["incorrect_exact_edges"] = len(observed) - row["metrics"]["precision"][0]
        return row

    try:
        index = graph.load(stamp, sources, parse, artifact=artifact)
    except ValueError:
        return score([])
    view = graph.View({PROJECT: index}, {PROJECT: stamp}, lambda _, path: path in sources)

    if not (
        isinstance(getattr(view, "coverage", None), dict)
        and isinstance(getattr(view, "definitions", None), dict)
        and isinstance(getattr(view, "edges", None), list)
        and isinstance(getattr(view, "typescript_reads", None), list)
    ):
        return score([])

    def defined(site, name):
        declaration = view.definitions.get(site)
        return (
            isinstance(declaration, graph.Occurrence)
            and declaration.definition is True
            and declaration.span == site[2]
            and all(type(n) is int for n in declaration.span)
            and declaration.symbol == prefix + name
        )

    fresh = (
        ts_current(view, paint, "palette")
        and ts_current(view, colors, "palette")
        and defined(sample, "`paint.ts`/sample().")
    )

    def evidence(edge):
        # Compare before hashing. Even a malformed or unexpected read counts in precision.
        for wanted, name in expected:
            if (
                edge == wanted
                and fresh
                and all(
                    type(n) is int for site in (edge.caller, edge.use, edge.target) for n in site[2]
                )
                and defined(edge.target, "`colors.ts`/" + name)
                and [e for e in view.edges if getattr(e, "use", None) == edge.use] == [edge]
            ):
                return edge
        return None

    return score([evidence(e) for e in view.typescript_reads])


def c_include(view):
    file = PROJECT, "meter.c"
    coverage = view.coverage.get(file)
    current = (
        isinstance(coverage, graph.Coverage)
        and coverage.revision == "meter.c"
        and coverage.source_matches is True
        and coverage.compiler == "matched"
        and coverage.producer == ("clang", "21.1.8")
        and coverage.language == "c"
    )
    # The quoted name selects the whole header, which has no symbol coverage of its own.
    includes = getattr(view, "includes", None)
    observed = [
        current
        and use == (*file, (10, 17))
        and target == (PROJECT, "meter.h", (0, 18))
        and all(type(offset) is int for offset in (*use[2], *target[2]))
        for use, target in (includes.items() if isinstance(includes, dict) else ())
    ]
    row = check(2238, "Miss the quoted header or resolve it to a function", [True], observed)
    row["metrics"]["incorrect_exact_edges"] = len(observed) - row["metrics"]["precision"][0]
    return row


def cpp_relationships(rows, view):
    file = PROJECT, "orders.cpp"
    run = *file, (244, 247)
    uncertain = [
        graph.Edge(run, (*file, (311, 316)), None, "possible_invocation"),
        graph.Edge(run, (*file, (327, 332)), None, "possible_invocation"),
        graph.Edge(None, (*file, (402, 407)), None, "possible_invocation"),
    ]
    sites = {e.use for e in uncertain}
    dispatch = Counter(e for e in view.edges if e.use in sites) == Counter(uncertain)

    # The base-clause mention and the overridden method are distinct Clang facts.
    child = excerpts.CppInheritance(
        (88, 93), "c:@S@Child", True, (81, 137), False, (7, 14), (96, 103)
    )
    service = graph.Occurrence((7, 14), "c:@S@Service", True, (0, 79), False)
    override = excerpts.CppOverride(
        (113, 118), "c:@S@Child@F@retry#I#", True, (108, 135), False, (32, 37)
    )
    base = graph.Occurrence((32, 37), "c:@S@Service@F@retry#I#", True, (19, 45), False)
    for kind, source, target in (("inherit", child, service), ("override", override, base)):
        observed = [
            (site, value, view.definitions.get((*site[:2], value.base)))
            for site, value in view.definitions.items()
            if isinstance(value, type(source))
        ]
        row = check(
            2238,
            f"Miss {source.symbol}, select the wrong base or bind uncertain dispatch",
            [((*file, source.span), source, target)],
            observed,
        )
        # Neither relationship may promote virtual or indirect calls.
        row["metrics"]["uncertain_dispatch"] = dispatch
        if not dispatch:
            row["status"] = "failed"
        rows[f"fyrr/a.cpp/{kind}"] = row


def go_implementation(view):
    file = PROJECT, "client.go"
    runner = (*file, (21, 27)), "example.org/client.Runner"
    client = (*file, (362, 368)), "example.org/client.Client"
    decoy = (*file, (455, 460)), "example.org/client.Decoy"
    promoted = (*file, (306, 311)), "(example.org/client.Worker).Retry"
    shadow = (*file, (491, 496)), "(example.org/client.Decoy).Retry"
    dispatch = graph.Edge((*file, (169, 172)), (*file, (258, 263)), None, "possible_invocation")

    def definition(site):
        occurrence = view.definitions.get(site)
        return site, occurrence.symbol if occurrence else None

    observed = [e for e in view.edges if e.use == dispatch.use]
    for origin, value in view.definitions.items():
        if isinstance(value, excerpts.GoCheck):
            interface = definition((*origin[:2], value.interface))
            method = definition((*origin[:2], value.method))
            observed.append((definition(origin), interface, method, value.implements))
    return check(
        2238,
        "Miss the promoted method, accept a shadow with the wrong result or bind dynamic dispatch",
        [(client, runner, promoted, True), (decoy, runner, shadow, False), dispatch],
        observed,
    )


def python_reads(read, parse):
    folder = HERE / "receivers"
    client = PROJECT, "client.py"
    prefix = "scip-python python service 1 "
    cases = ("alpha", "bravo")
    # Independent byte labels for the owner, its extent, receiver, clause and module.
    labels = (
        ("batch", (70, 75), (66, 132), (115, 123), (18, 26), (5, 10)),
        ("renamed", (139, 146), (135, 176), (161, 167), (45, 63), (32, 37)),
    )
    expected = []
    observed = []
    complete = True
    for rev in cases:
        target = PROJECT, rev + ".py", (34, 42)
        for fn, owner, scope, use, clause, module in labels:
            edge = graph.Edge((*client, owner), (*client, use), target, "reference")
            expected.append((rev, edge, prefix + f"client/{fn}().", scope, clause, module))

    def measure(index, view, sources, stamp):
        rev = stamp.revision
        dest = PROJECT, rev + ".py", (34, 42)
        symbol = prefix + rev + "/settings."
        tree = index.syntax["client.py"]
        root = parse("client.py", sources["client.py"])
        declarations = Counter(d.symbol for d in view.definitions.values())
        occurrences = index.documents["client.py"][1]
        tokens = {o.span: o for o in occurrences}

        def read_access(span, name):
            token = tokens[span]
            return (
                token.definition is False
                and token.symbol == name
                and type(token.reference_roles) is int
                and token.reference_roles == 8
                and all(type(n) is int for n in token.span)
            )

        def evidence(edge):
            # Require the receiver itself, directly returned or in a returned tuple.
            span = edge.use[2]
            name = root.descendant_for_byte_range(*span)
            attr = name.parent
            stmt = attr.parent
            if stmt.type in ("tuple", "expression_list"):
                stmt = stmt.parent
            fn = stmt.parent.parent
            clause = tree._import_values[span]
            module = tree._import_clauses[clause]
            owner = view.definitions[edge.caller]
            owners = [
                d
                for d in occurrences
                if d.definition
                and d.enclosing
                and d.enclosing[0] <= span[0]
                and span[1] <= d.enclosing[1]
            ]
            if (
                name.byte_range == span
                and name.type == "identifier"
                and attr.type == "attribute"
                and attr.child_by_field_name("object") == name
                and stmt.type == "return_statement"
                and stmt.parent.type == "block"
                and fn.type == "function_definition"
                and fn.parent == root
                and fn.child_by_field_name("name").byte_range == edge.caller[2]
                and owners == [owner]
                and owner.function is True
                and owner.definition is True
                and owner.span == edge.caller[2]
                and owner.span in tree.functions
                and declarations[owner.symbol] == 1
                and all(type(n) is int for n in (*owner.span, *owner.enclosing, *clause, *module))
                and read_access(span, symbol)
                and read_access(clause, symbol)
                and read_access(module, prefix + rev + "/__init__:")
            ):
                return rev, edge, owner.symbol, owner.enclosing, clause, module
            return None

        # Account for every other edge once, including real references with ReadAccess.
        local = *client, (204, 209)
        controls = *client, (256, 264)
        other = [graph.Edge(None, (*client, clause), dest, "reference") for *_, clause, _ in labels]
        other.extend(
            graph.Edge(controls, (*client, span), dest, "reference")
            for span in ((272, 278), (294, 302), (328, 334), (355, 363))
        )
        other.extend(
            (
                graph.Edge(local, (*client, (232, 240)), (*client, (210, 218)), "reference"),
                graph.Edge(controls, (*client, (314, 319)), (*client, (265, 270)), "reference"),
                graph.Edge(controls, (*client, (364, 372)), None, "possible_invocation"),
            )
        )
        other.extend(
            graph.Edge(None, (PROJECT, key + ".py", (45, 51)), None, "possible_invocation")
            for key in cases
        )
        matches = (
            index.stamp == stamp
            and index.producer == ("scip-python", "0.6.8")
            and len(tokens) == len(occurrences)
            and not root.has_error
            and view.definitions
            == {
                (PROJECT, path, o.span): o
                for path, (_, items) in index.documents.items()
                for o in items
                if o.definition
            }
            and tree.calls == {(364, 372): False}
            and set(sources) == set(index.documents)
            and declarations[symbol] == 1
            and view.definitions[dest] == graph.Occurrence(dest[2], symbol, True, None, False)
            and all(type(n) is int for n in view.definitions[dest].span)
            and all(
                view.coverage[PROJECT, path].source_matches is True
                and view.coverage[PROJECT, path]
                == graph.Coverage(rev, True, "matched", index.producer, "python", (1, 1), (0, 1))
                for path in sources
            )
        )
        for edge in view.edges:
            # Malformed and duplicate extras must count against precision too.
            fact = None
            try:
                if isinstance(edge, graph.Edge) and all(
                    type(n) is int
                    for site in (edge.caller, edge.use, edge.target)
                    if site
                    for n in site[2]
                ):
                    if edge in other:
                        other.remove(edge)
                        continue
                    if matches:
                        fact = evidence(edge)
            except (AttributeError, LookupError, TypeError, ValueError, OverflowError):
                pass
            observed.append(fact if fact in expected else None)
        return matches and not other

    try:
        pins = json.loads((folder / "sha256.json").read_bytes())
        deps = hashlib.sha256((folder / "env.json").read_bytes()).hexdigest()
        original = {p: (folder / p).read_bytes() for p in ("client.py", "alpha.py", "bravo.py")}
        for rev in cases:
            stamp = graph.Stamp(rev, "service 1", deps)
            hashes = pins | pins[rev]
            raw = (folder / f"{rev}.scip").read_bytes()
            build = replace(stamp, dependencies=pins["env.json"]), hashes, hashes["index.scip"], raw
            data = original["client.py"].replace(b"from alpha", b"from " + rev.encode())
            source = original | {"client.py": data}
            sources = read(source.copy())
            if sources != source or any(type(v) is not bytes for v in sources.values()):
                raise UnverifiedSource
            index = graph.load(stamp, sources, parse, artifact=build)
            view = graph.View({PROJECT: index}, {PROJECT: stamp}, lambda _, p, fs=sources: p in fs)
            complete &= measure(index, view, sources, stamp)
    except (AttributeError, LookupError, TypeError, ValueError, OSError):
        complete = False
    row = check(2238, "Miss a returned receiver or bind a member or local", expected, observed)
    row["metrics"]["incorrect_exact_edges"] = len(observed) - row["metrics"]["precision"][0]
    if not complete:
        row["status"] = "failed"
    return row


def python_imports(view, index):
    prefix = "scip-python python service 1 "
    retry = "service.py", (4, 9), "service/retry()."
    # Module and named clause spans in py.scip. Even the five unproven
    # clauses have a compiler occurrence claiming service.retry.
    clauses = (
        ("api/m.py", (5, 6), (14, 19), ("api/__init__.py", (4, 9), "api/local().")),
        ("api/m.py", (25, 33), (41, 46), None),
        ("api/m.py", (52, 54), (62, 68), ("api/x.py", (4, 10), "`api.x`/direct().")),
        ("api/service.py", (82, 89), (97, 102), retry),
        ("api/service.py", (166, 175), (183, 188), None),
        ("compat.py", (14, 21), (29, 34), retry),
        ("compat.py", (98, 107), (115, 120), None),
        ("rebound.py", (5, 11), (19, 36), None),
        ("rebound.py", (76, 83), (91, 106), retry),
        ("rebound.py", (146, 153), (161, 177), retry),
        ("rebound.py", (183, 191), (199, 203), ("wildcard.py", (138, 142), "wildcard/send().")),
        ("rebound.py", (253, 260), (268, 273), retry),
        ("rebound.py", (303, 312), (320, 325), None),
        ("wildcard.py", (5, 14), (22, 27), ("alternate.py", (4, 9), "alternate/retry().")),
    )
    coverage = {
        "api/m.py": (2, 3),
        "rebound.py": (2, 10),
        "service.py": (1, 3),
        "wildcard.py": (0, 1),
    }
    complete = len(index.documents) == 9 and index.producer == ("scip-python", "0.6.8")
    uses: dict[tuple, str] = {}
    for path, (language, occurrences) in index.documents.items():
        record = view.coverage.get((PROJECT, path))
        if (
            not record
            or record.revision != index.stamp.revision
            or not record.source_matches
            or record.compiler != "matched"
            or record.producer != index.producer
            or record.language != language
            or language != "python"
            or record.syntax_coverage is None
            or record.semantic_coverage != coverage.get(path, (0, 0))
        ):
            complete = False
            continue
        uses.update(((PROJECT, path, o.span), o.symbol) for o in occurrences if not o.definition)
    expected = []
    for path, module, span, target in clauses:
        use = PROJECT, path, span
        name = prefix + (target or retry)[2]
        if uses.pop(use, None) != name or (PROJECT, path, module) not in uses:
            complete = False
        if target:
            expected.append((graph.Edge(None, use, (PROJECT, *target[:2]), "reference"), name))

    uncertain = {
        "api/m.py": ((75, 77), [(92, 97)]),
        "rebound.py": (
            None,
            [
                (642, 646),
                (650, 659),
                (663, 668),
                (672, 679),
                (683, 688),
                (703, 711),
                (715, 719),
                (816, 824),
            ],
        ),
        "service.py": ((112, 117), [(148, 151), (184, 185)]),
        "wildcard.py": ((138, 142), [(157, 162)]),
    }
    pending = [
        graph.Edge(
            (PROJECT, path, owner) if owner else None,
            (PROJECT, path, span),
            None,
            "possible_invocation",
        )
        for path, (owner, spans) in uncertain.items()
        for span in spans
    ]
    for invocation in pending:
        if uses.pop(invocation.use, None) is None:
            complete = False
    observed = []
    for edge in view.edges:
        if edge.kind == "possible_invocation" and edge.target is None:
            continue
        definition = view.definitions.get(edge.target)
        symbol = None
        if definition and definition.definition and definition.span == edge.target[2]:
            symbol = definition.symbol
        # Ignore only other compiler-backed uses, once per site. A call
        # token must never pass as an additional import or value reference.
        _, path, span = edge.use
        tree = index.syntax.get(path)
        if tree and symbol and uses.get(edge.use) == symbol:
            kind = "confirmed_call" if span in tree.calls else "reference"
            if edge.kind == kind:
                del uses[edge.use]
                continue
        observed.append((edge, symbol))
    dispatch = Counter(e for e in view.edges if e.kind == "possible_invocation") == Counter(pending)
    row = check(
        2238, "Miss a named import or bind a fallback or conditional re-export", expected, observed
    )
    row["metrics"].update(
        clauses=len(clauses),
        complete=complete,
        uncertain_dispatch=dispatch,
        incorrect_exact_edges=len(observed) - row["metrics"]["precision"][0],
    )
    if not complete or not dispatch:
        row["status"] = "failed"
    return row


WEB_CALLERS = {
    "a.ts": ((218, 223), (312, 317)),
    "a.tsx": ((49, 53),),
    "a.jsx": ((49, 54),),
    "a.js": ((49, 53),),
}


def ts_inheritance(web, client, rebound, rebound_index):
    file = PROJECT, "app.ts"
    prefix = "scip-typescript npm client 1.0.0 `app.ts`/"
    base, child, start = (130, 134), (274, 279), (312, 317)
    declarations = {
        (*file, span): graph.Occurrence(span, prefix + name, True, scope, span == start)
        for span, name, scope in (
            ((52, 59), "Service#", (42, 123)),
            (base, "Base#", (124, 267)),
            (child, "Child#", (268, 295)),
            (start, "start().", (296, 432)),
            ((318, 321), "start().(svc)", None),
            ((332, 337), "start().(child)", None),
        )
    }
    # The class headers own implements and extends. start owns both types and receivers.
    owners = {(146, 153): base, (288, 292): child}
    edges = [
        graph.Edge((*file, owners.get(use, start)), (*file, use), (PROJECT, *target), "reference")
        for use, target in USES["a.ts"].items()
        if target != BINDING
    ]
    # Each overload group shares a static symbol. Neither call has an exact target.
    methods = [
        graph.Occurrence((374, 379), prefix + "Service#retry().", False, None, False),
        graph.Occurrence((392, 397), prefix + "Base#retry().", False, None, False),
    ]
    edges.extend(
        graph.Edge((*file, start), (*file, o.span), None, "possible_invocation") for o in methods
    )
    sites = {e.use for e in edges}
    classes = {(*file, base), (*file, child)}
    symbols = {d.symbol for d in declarations.values()}
    groups = {m.symbol for m in methods}
    tokens = {m.span for m in methods}
    expected: list[tuple[str, object]] = []
    observed: list[tuple[str, object]] = []
    for revision, view, index in (("ts", web, client), ("ts-rebound", rebound, rebound_index)):
        expected.extend((revision, fact) for fact in [*declarations.items(), *edges, *methods])
        coverage = view.coverage.get(file)
        if (
            coverage is None
            or not coverage.source_matches
            or coverage.compiler != "matched"
            or coverage.revision != revision
            or index.stamp != graph.Stamp(revision, "debug", "lock")
        ):
            continue
        observed.extend(
            (revision, (site, value))
            for site, value in view.definitions.items()
            if site in declarations or value.symbol in symbols
        )
        observed.extend(
            (revision, edge)
            for edge in view.edges
            if edge.use in sites or edge.target in declarations or edge.caller in classes
        )
        _, occurrences = index.documents.get("app.ts", (None, []))
        observed.extend(
            (revision, o)
            for o in occurrences
            if o.span in tokens or (not o.definition and o.symbol in groups)
        )
    return check(2238, "Miss the inherited method or confirm dynamic dispatch", expected, observed)


def web_references(rows, web, client, sources, read, parse):
    matrix = SCIP / "matrix"
    pins = json.loads((matrix / "ts-rebound.json").read_bytes())
    raw = (matrix / "ts-rebound.scip").read_bytes()
    stamp = graph.Stamp("ts-rebound", "debug", "lock")
    edited = sources["public.ts"].replace(b"./generated", b"./rebound")
    fetched = read(sources | {"public.ts": edited})
    index = graph.load(stamp, fetched, parse, artifact=(stamp, pins, pins["ts-rebound.scip"], raw))
    rebound = graph.View({PROJECT: index}, {PROJECT: stamp}, lambda _, path: path in fetched)
    rows["fyrr/a.ts/inherit"] = ts_inheritance(web, client, rebound, index)
    mutable = "scip-typescript npm client 1.0.0 `rebound.js`/retry()."

    for key, owners in WEB_CALLERS.items():
        path, calls = CALLS[key]
        file = PROJECT, path
        local = {(*file, span) for span, target in USES[key].items() if target != BINDING}
        expected: list[tuple[bool, object, str | None]] = []
        observed = []
        for view, target, symbol in (
            (web, BINDING, "scip-typescript npm client 1.0.0 `generated.ts`/retry()."),
            (rebound, ("rebound.js", (16, 21)), mutable),
        ):
            changed = view is rebound
            destination = PROJECT, *target
            for span in ((9, 14), (18, 22)):
                export = graph.Edge(None, (PROJECT, "public.ts", span), destination, "reference")
                expected.append((changed, export, symbol))
            for span, origin in USES[key].items():
                if origin == BINDING:
                    # Only the function value inside start has an enclosing caller.
                    owner = (*file, owners[-1]) if span == (416, 421) else None
                    ref = graph.Edge(owner, (*file, span), destination, "reference")
                    expected.append((changed, ref, symbol))
            direct = iter(owners)
            for span, binding in sorted(calls.items()):
                caller = (*file, next(direct) if binding else owners[-1])
                confirmed = binding is not None and not changed
                kind = "confirmed_call" if confirmed else "possible_invocation"
                edge = graph.Edge(caller, (*file, span), destination if confirmed else None, kind)
                expected.append((changed, edge, symbol if confirmed else None))

            for edge in view.edges:
                if edge.use[1] not in (path, "public.ts"):
                    continue
                # Local type and parameter references belong to the resolved row.
                if (
                    edge.use in local
                    and edge.kind == "reference"
                    and edge.target
                    and edge.target[:2] == file
                ):
                    continue
                definition = view.definitions.get(edge.target)
                observed.append((changed, edge, definition.symbol if definition else None))
        row = check(
            2238,
            "Miss a re-export, retain an obsolete binding or confirm a mutable call or callback",
            expected,
            observed,
        )
        # A missing occurrence would also leave the call uncertain. Require the
        # new static binding separately, without giving it a confirmed call.
        _, occurrences = index.documents.get(path, (None, []))
        sites = {span for span, target in calls.items() if target}
        bound = {o.span for o in occurrences if not o.definition and o.symbol == mutable}
        if not sites <= bound:
            row["status"] = "failed"
        rows[f"fyrr/{key}/import"] = row


def walks(rows, original, changed, python, web, go):
    def call(path, caller, use, target):
        owner = (PROJECT, path, caller) if caller else None
        return graph.Edge(owner, (PROJECT, path, use), (PROJECT, *target), "confirmed_call")

    def labelled(key, *owners):
        # Caller spans in source order for the confirmed tokens already labelled in CALLS.
        path, sites = CALLS[key]
        direct = sorted((use, target) for use, target in sites.items() if target)
        return [call(path, owner, *site) for owner, site in zip(owners, direct, strict=True)]

    sample = (40, 46)
    alias, direct, via_run = labelled("a.rs", sample, sample, sample)
    local = call("src/a.rs", via_run.target[2], (33, 38), alias.target[1:])
    rust = [direct, via_run, local]
    (retry,) = labelled("a.py", (60, 63))
    api = [
        retry,
        call("api/m.py", (75, 77), (102, 108), ("api/x.py", (4, 10))),
        call("api/m.py", (75, 77), (113, 118), ("api/__init__.py", (4, 9))),
        call("rebound.py", None, (435, 439), ("rebound.py", (366, 370))),
        call("rebound.py", None, (693, 699), retry.target[1:]),
    ]
    client = [e for key, owners in WEB_CALLERS.items() for e in labelled(key, *owners)]
    go_calls = labelled("a.go", (116, 122), (169, 172), (391, 399))
    rows["fyrr/a.go/implement"] = go_implementation(go)
    builds = [
        ("", go, go_calls),
        ("a/", original, [alias, *rust]),
        ("b/", changed, [replace(alias, target=direct.target), *rust]),
        ("", python, api),
        ("", web, client),
    ]

    def reference(key, owner, use):
        site = PROJECT, CALLS[key][0]
        return graph.Edge((*site, owner), (*site, use), (PROJECT, *USES[key][use]), "reference")

    # Both classes name the same base. Only Inherited.run selects its method.
    methods = (311, 318)
    service = PROJECT, "service.py"
    dispatch = graph.Edge(
        (*service, (112, 117)), (*service, (148, 151)), None, "possible_invocation"
    )
    for kind, subclass, base, receiver, method in (
        ("inherit", (201, 210), (211, 218), (333, 342), (343, 346)),
        ("override", (238, 246), (247, 254), (348, 356), (357, 360)),
    ):
        expected = [
            reference("a.py", subclass, base),
            reference("a.py", methods, receiver),
            reference("a.py", methods, method),
            dispatch,
        ]
        sites = {edge.use for edge in expected}
        rows[f"fyrr/a.py/{kind}"] = check(
            2238,
            "Select the wrong method value or confirm dynamic dispatch",
            expected,
            [e for e in python.edges if e.use in sites],
        )

    # Client embeds Alias, which names Worker. Check the owners of the two
    # type references as well as the method selected on the Client literal.
    embedded = [
        reference("a.go", (362, 368), (377, 382)),
        reference("a.go", (342, 347), (350, 356)),
        go_calls[-1],
    ]
    sites = {edge.use for edge in embedded}
    rows["fyrr/a.go/embed"] = check(
        2238,
        "Lose the embedded alias or select the interface method",
        embedded,
        [e for e in go.edges if e.use in sites],
    )
    site = PROJECT, "src/lib.rs", (136, 137)
    uncertain = all(
        [e for e in view.edges if e.use == site]
        == [graph.Edge(alias.caller, site, None, "possible_invocation")]
        for view in (original, changed)
    )
    for name, incoming in (("callers", True), ("callees", False)):
        checks: dict[str, bool] = {}
        walked = []
        for prefix, view, expected in builds:
            seeds: dict[tuple, Counter] = {seed: Counter() for seed in view.definitions}
            for edge in expected:
                seed = edge.target if incoming else edge.caller
                if seed is not None:
                    seeds.setdefault(seed, Counter())[edge] += 1
            for seed, delta in seeds.items():
                if not incoming:
                    checks.setdefault(prefix + seed[1], True)
                if seed in view.definitions:
                    delta.subtract(view.walk(seed, incoming=incoming))
                    walked.append((prefix, seed))
                # Incoming walks can share a target across dialects.
                for edge, count in delta.items():
                    path = prefix + (edge.use if incoming else seed)[1]
                    checks[path] = checks.get(path, True) and count == 0
        # Pin the frozen definition sites independently of the expected edges.
        # A missing probe is not an empty walk. Only name files we could walk.
        digest = hashlib.sha256(json.dumps(sorted(walked)).encode()).hexdigest()
        complete = digest == "5a08c730665e5b08f13a47e567cf2ac7b5914b25b44571fcb4288ce6cdd6beae"
        visible = {prefix + site[1] for prefix, site in walked}
        task(
            rows,
            name,
            exact=complete and all(checks.values()),
            indirect=uncertain,
            **{path: ok for path, ok in checks.items() if path in visible},
        )


def contract_checks(rows, web, api, schema):
    client, service = ("client", "main"), ("api", "release")
    indexes = {client: web, service: api}
    heads = {client: web.stamp, service: api.stamp}
    digest = "21144481a361ce9f4ad649fa9262dabac12ae8c771ae44acba4c19a6a2be970e"
    origin = (client, *BINDING)
    handler = (service, "service.py", (4, 9))

    def links(stamp, data, *, hidden=None, current=heads):
        contract = (
            (client, web.stamp),
            (service, stamp),
            "openapi.json",
            "/orders/retry",
            "post",
            digest,
            data,
        )

        def allowed(p, path):
            return (p, path) != hidden

        view = graph.View(indexes, current, allowed, contract=contract if data else None)
        return [e for e in view.edges if e.target and e.target[0] != e.use[0]]

    try:
        rejected = not links(api.stamp, schema + b" ")
    except ValueError:
        rejected = True
    task(
        rows,
        "contract",
        linked=links(api.stamp, schema)
        == [graph.Edge(origin, origin, handler, "service_contract")],
        schema=rejected,
        isolated=not links(api.stamp, None),
        revoked=all(
            not links(api.stamp, schema, hidden=site)
            for site in ((client, "openapi.json"), origin[:2], handler[:2])
        ),
        stale=all(
            not links(api.stamp, schema, current=heads | {p: replace(head, dependencies="new")})
            for p, head in heads.items()
        ),
        build=not links(replace(api.stamp, config="other"), schema),
    )


class UnverifiedSource(Exception):
    """The publication did not return one complete record matching the pinned file."""


def references(rows, files, read):
    parse = import_module("code_scip.syntax").parse
    matrix = SCIP / "matrix"
    hashes = json.loads((matrix / "sha256.json").read_bytes())
    hashes.update(
        {
            "a.scip": "345ff40ef9c02aa047f1902a54f8052e9d4dca1e93b925d8a1f77b635939c32e",
            "b.scip": "7b650cd2cd915a2ee55f7dbca01ff3075ce508699712f37f3a0d779ee39adf43",
        }
    )

    extra_path, extra_source = "src/extra.rs", b"fn extra() { other(); }"

    def build(name, suffixes):
        rust = ".rs" in suffixes
        artifact = (SCIP if rust else matrix) / f"{name}.scip"
        source = (
            {f"src/{p.name}": p.read_bytes() for p in (SCIP / "src").glob("*.rs")}
            if rust
            else {p: (matrix / p).read_bytes() for p in hashes if p.endswith(suffixes)}
        )
        if name == "b":
            source["src/lib.rs"] = source["src/lib.rs"].replace(b"use a", b"use b")
        stamp = graph.Stamp(name, "debug", "lock")
        manifest = None
        if artifact.is_file():
            raw = artifact.read_bytes()
            digests = (
                {p: hashlib.sha256(data).hexdigest() for p, data in source.items()}
                if rust
                else hashes
            )
            manifest = stamp, digests, hashes[artifact.name], raw
        if rust:
            # The pinned tree includes a source the compiler did not index.
            source[extra_path] = extra_source
        fetched = read(source)
        index = graph.load(stamp, fetched, parse, artifact=manifest)
        view = graph.View({PROJECT: index}, {PROJECT: stamp}, lambda *_: True)
        return view, index, manifest, fetched

    rust_dispatch(rows, read, parse)
    rust, index, manifest, initial = build("a", (".rs",))
    python, api, _, _ = build("py", (".py",))
    rows["fyrr/a.py/import"] = python_imports(python, api)
    web, client, _, sources = build("ts", (".ts", ".tsx", ".js", ".jsx"))
    web_references(rows, web, client, sources, read, parse)
    schema = read({"openapi.json": (matrix / "openapi.json").read_bytes()})
    contract_checks(rows, client, api, schema["openapi.json"])
    views = {"a.rs": rust, "a.py": python, "a.ts": web, "a.tsx": web, "a.js": web, "a.jsx": web}
    for key, (path, gold) in CALLS.items():
        if path in excerpts.EXCERPTS:
            stamp = graph.Stamp(path, "matrix", "lock")
            companion = excerpts.companion(path, stamp, hashes, read)
            views[key] = graph.View({PROJECT: companion}, {PROJECT: stamp}, lambda *_: True)
        elif key == "a.sh":
            stamp = graph.Stamp(path, "syntax", "lock")
            source = read({path: (matrix / path).read_bytes()})
            shell = graph.load(stamp, source, parse, artifact=None)
            views[key] = graph.View({PROJECT: shell}, {PROJECT: stamp}, lambda *_: True)
        current = views[key]
        # Dynamic-only probes must also have zero exact references.
        if not any(gold.values()):
            rows[f"fyrr/{key}/call"] = calls(current, path, gold, {})
            continue
        rows[f"fyrr/{key}/call"] = calls(current, path, gold)
        coverage = current.coverage.get((PROJECT, path))
        covered = coverage.semantic_coverage if coverage is not None else None
        resolved = calls(current, path, gold, USES.get(key, {}))
        resolved["metrics"]["coverage"] = covered
        if covered != (sum(bool(t) for t in gold.values()), len(gold)):
            resolved["status"] = "failed"
        rows[f"fyrr/{key}/resolved"] = resolved
        files[key]["incorrect_exact_edges"] = resolved["metrics"]["incorrect_exact_edges"]
        files[key]["reference_source"] = path

    rows["fyrr/a.c/include"] = c_include(views["a.c"])
    cpp_relationships(rows, views["a.cpp"])
    path, gold = CALLS["a.rs"]
    changed, second, _, edited = build("b", (".rs",))
    walks(rows, rust, changed, python, web, views["a.go"])
    try:
        rows["fyrr/a.py/read"] = python_reads(read, parse)
    except UnverifiedSource:
        rows["fyrr/a.py/read"].update(status="failed", metrics=dict(source_verified=False))
    try:
        rows["fyrr/a.ts/read"] = ts_reads(read, parse)
    except UnverifiedSource:
        rows["fyrr/a.ts/read"].update(status="failed", metrics=dict(source_verified=False))

    def syntax_only(view, revision, sources):
        file = PROJECT, extra_path
        extra = view.coverage.get(file)
        return (
            sources.get(extra_path) == extra_source
            and extra is not None
            and extra.revision == revision
            and extra.source_matches
            and extra.compiler == "missing"
            and extra.semantic_coverage is None
            and extra.syntax_coverage == (1, 1)
            and not any(site[:2] == file for site in view.definitions)
            and [e for e in view.edges if e.use[:2] == file]
            == [graph.Edge(None, (*file, (13, 18)), None, "possible_invocation")]
        )

    original = rust.coverage.get((PROJECT, path))
    try:
        graph.load(index.stamp, edited, parse, artifact=manifest)
    except ValueError:
        rejected = True
    else:
        rejected = False
    task(
        rows,
        "scip_ingest",
        partial=original is not None
        and original.compiler == "matched"
        and syntax_only(rust, "a", initial)
        and syntax_only(changed, "b", edited),
        stale=rejected and manifest is not None and second.producer is not None,
    )
    old = graph.View({PROJECT: index}, {PROJECT: second.stamp}, lambda *_: True)
    stale = old.coverage.get((PROJECT, path))
    updated = changed.coverage.get((PROJECT, path))
    retry = ("src/b.rs", (7, 12))
    imports = {(18, 19): ("src/b.rs", (0, 18)), (21, 26): retry, (30, 35): retry}
    rebound = calls(changed, path, gold | {(85, 90): retry}, USES["a.rs"] | imports)
    task(
        rows,
        "scip_status",
        stale=not old.edges and stale is not None and stale.compiler == "stale",
        rebound=rebound["status"] == "passed",
        partial=updated is not None and updated.semantic_coverage == (3, 4),
    )


def publish(writer, repo, event, data, *, limit=1000):
    blobs = {p: lookup.blob_sha(b) for p, b in data.items()}
    repo.publish(
        writer,
        event,
        str(event) * 40 if data else None,
        blobs,
        {p: publication.File(blobs[p], (b.decode(),)) for p, b in data.items()},
        limit=limit,
    )
    return repo.status()[0]


def branch_checks(rows, work, writer, ann, ben, read, search):
    branch = publication.Source(work / "stable")
    branch.initialize(writer)
    branch.access(writer, 1, TEAM, minimum=1)
    path = "a.rs"
    local = work / path
    local.write_bytes(b"fn stable() {}")
    tree = {path: local.read_bytes()}
    old = publish(writer, branch, 1, tree)

    def closed(source, version):
        return (
            read(source, ann, version, path) is None
            and search(source, ben, version, "stable") is None
        )

    before = read(branch, ann, old, path)
    local.write_bytes(b"fn draftonly() {}")
    task(
        rows,
        "overlay",
        published=all(read(branch, user, old, path) == [tree[path]] for user in (ann, ben)),
        visible=search(branch, ann, old, "stable") == ["file:a.rs"],
        private=all(search(branch, user, old, "draftonly") == [] for user in (ann, ben)),
    )

    def rejected(event, revision, expected, files):
        try:
            branch.publish(writer, event, revision, expected, files)
        except ValueError as error:
            return str(error) == "partial scan"
        return False

    incomplete = rejected(2, None, None, {})
    scan = branch.status() == (old, "scan") and closed(branch, old)
    sha = lookup.blob_sha(tree[path])
    unrendered = (
        rejected(
            3,
            "3" * 40,
            {path: sha, "lib.rs": "0" * 40},
            {path: publication.File(sha, (tree[path].decode(),))},
        )
        and branch.status() == (old, "scan")
        and closed(branch, old)
    )

    # Lose the first acknowledgement of a two-batch update. The reader now
    # has new bytes for a.rs while the dependent file has not been written.
    updated = {path: b"fn stable() { repair(); }", "lib.rs": b"fn repair() {}"}
    target = replace(old, event=4, revision="4" * 40)
    write = writer.write

    def interrupt(namespace, request):
        write(namespace, request)
        raise httpx.ReadError("lost reply")

    with patch.object(writer, "write", interrupt):
        try:
            publish(writer, branch, target.event, updated, limit=1)
        except httpx.ReadError:
            cancelled = True
        else:
            cancelled = False
    pending = branch.status() == (old, "write")
    task(
        rows,
        "index_status",
        incomplete=incomplete,
        scan=scan,
        unrendered=unrendered,
        pending=pending,
    )
    task(
        rows,
        "refresh",
        cancelled=cancelled and pending,
        stale=closed(branch, old),
        partial=closed(branch, target),
    )

    def write_blocked():
        return branch.status() == (old, "write") and closed(branch, old) and closed(branch, target)

    branch = publication.Source(work / "stable")
    reopened = write_blocked()
    blocked = False

    def repair(namespace, request):
        nonlocal blocked
        if any(row["id"] == "file:lib.rs" for row in request["upserts"]):
            blocked = write_blocked()
        return write(namespace, request)

    with patch.object(writer, "write", repair):
        current = publish(writer, branch, target.event, updated, limit=1)
    task(
        rows,
        "reindex",
        reopened=reopened,
        blocked=blocked,
        ready=branch.status() == (target, None),
        repaired=all(read(branch, ann, current, p) == [data] for p, data in updated.items()),
        indexed=sorted(search(branch, ben, current, "repair") or [])
        == ["file:a.rs", "file:lib.rs"],
        obsolete=closed(branch, old),
    )

    replica = publication.Source(work / "replica")
    replica.initialize(writer)
    replica.access(writer, 1, TEAM, minimum=target.event)
    behind = publish(writer, replica, 1, tree)
    expected = replace(target, namespace=behind.namespace)
    refused = closed(replica, behind) and closed(replica, expected)
    synced = publish(writer, replica, target.event, updated)
    task(
        rows,
        "shipping",
        refused=refused,
        synced=replica.status() == (expected, None),
        complete=all(read(replica, ben, synced, p) == [data] for p, data in updated.items()),
    )
    removed = publish(writer, branch, 5, {})
    return dict(
        branch=before == [tree[path]],
        removed=removed.revision is None and closed(branch, current) and closed(branch, removed),
    )


def revisions(rows, files, docs, queries, work, writer, ann, ben, statuses):
    upstream = publication.Source(work / "upstream")
    fork = publication.Source(work / "fork")
    for repo in (upstream, fork):
        repo.initialize(writer)
        repo.access(writer, 1, ["usr:ann", "usr:ben"], minimum=1)

    def complete(page):
        meta = page["metadata"]
        return not (
            page["next_cursor"]
            or page["document_changed"]
            or meta["stale_version"]
            or meta["degraded"]
            or meta["omitted_bytes"]
        )

    def read(repo, user, version, path):
        try:
            page = repo.fetch(user, writer, version, path)
        except publication.Unavailable:
            return None
        documents = page["documents"]
        if not complete(page) or any(
            d["source_id"] != "_api"
            or d["root_id"] != "file:" + path
            or d.get("document_changed")
            or not d.get("records")
            or any(not isinstance(r.get("text"), str) for r in d["records"])
            for d in documents
        ):
            return False  # Neither a refusal (None) nor a confirmed absence ([]).
        return [r["text"].encode() for d in documents for r in d["records"]]

    def search(source, user, version, word):
        try:
            return [h["root_id"] for h in source.search(user, writer, version, word)["hits"]]
        except publication.Unavailable:
            return None

    # Keep the shebang first. A multibyte comment separates byte and character offsets.
    original = {p: docs[p]["text"].encode() for p in queries}
    for p, sig in SIGNATURES.items():
        if p == NOTEBOOK:
            original[p] = (
                docs[p]["text"].replace('"def Needle', '"# π\\n",\r\n"def Needle').encode()
            )
            continue
        language = files[p]["language"]
        if language in {"CI", "Kubernetes", "PythonSQL", "ShellSQL", "Markdown"}:
            comment = "<!-- π -->" if language == "Markdown" else "# π"
            original[p] = (comment + "\r\n" + docs[p]["text"]).encode()
            continue
        if language in {"Python", "Ruby", "Make", "Docker", "Terraform", "HCL"}:
            comment = "# π"
        elif language in {"Lua", "SQL"}:
            comment = "-- π"
        else:
            comment = "// π"
        original[p] = docs[p]["text"].replace(sig, comment + "\r\n" + sig).encode()
    first = publish(writer, upstream, 1, original)
    other = publish(writer, fork, 1, {"a.rs": b"fn fork() {}"})
    branch = branch_checks(rows, work, writer, ann, ben, read, search)
    checks = {}
    for path, data in original.items():
        fetched = read(upstream, ben, first, path)
        checks[path] = dict(original=fetched == [data])
        if path not in SIGNATURES:
            continue
        info: dict = {}
        extract(path, b"".join(fetched or []), info)
        row = rows[f"fyrr/{path}/syntax"]
        variant = syntax(path, data, info)
        if fetched != [data] or variant["status"] != "passed":
            row["status"] = "failed"
        row["metrics"]["unicode"] = variant["metrics"]
    before = read(upstream, ben, first, "a.rs")
    separate = dict(
        upstream=before == [original["a.rs"]],
        fork=read(fork, ben, other, "a.rs") == [b"fn fork() {}"],
    )
    task(
        rows,
        "repo.add",
        **branch,
        **separate,
        isolated=read(upstream, ann, other, "a.rs") is None
        and read(fork, ann, first, "a.rs") is None
        and search(upstream, ann, other, "fork") is None
        and search(fork, ann, first, "Needle") is None,
    )
    upstream.access(writer, 2, ["usr:ann"], minimum=1)
    grant = upstream.status()[0]
    task(
        rows,
        "repo.set_access",
        visible=before == [original["a.rs"]],
        unchanged=replace(first, grant=2) == grant,
        denied=read(upstream, ben, grant, "a.rs") is None,
        old=read(upstream, ben, first, "a.rs") is None,
        owner=read(upstream, ann, grant, "a.rs") == before,
    )
    task(rows, "repos", **separate)
    for p in original:
        checks[p]["revoked"] = read(upstream, ben, grant, p) is None
    moved = {"č/" + p: data.replace(queries[p].encode(), b"Moved") for p, data in original.items()}
    new = publish(writer, upstream, 2, moved)
    pinned = (
        first.event == first.grant == 1
        and first.revision == "1" * 40
        and grant == replace(first, grant=2)
        and new == replace(grant, event=2, revision="2" * 40)
        and upstream.status() == (new, None)
    )
    for p, data in original.items():
        target = "č/" + p
        rows[f"fyrr/{p}/freshness"] = check(
            2236,
            "Serve previous blob after rename",
            [moved[target]],
            read(upstream, ann, new, target),
        )
        checks[p].update(
            edited=moved[target] != data,
            pinned=pinned,
            obsolete=read(upstream, ann, grant, p) is None,
            obsolete_target=read(upstream, ann, grant, target) is None,
            absent=read(upstream, ann, new, p) == [],
            denied=read(upstream, ben, new, target) is None,
        )
    removed = publish(writer, upstream, 3, {})
    for p, facts in checks.items():
        path = "č/" + p
        # The adapter rejects a removed generation before it reaches the reader.
        page = writer.fetch(
            new.namespace, dict(source_id="_api", root_id="file:" + path, consistency="strong")
        )
        facts.update(
            deleted=complete(page) and not page["documents"],
            removed=removed == replace(new, event=3, revision=None),
            current=read(upstream, ann, removed, path) is None,
            stale=read(upstream, ann, new, path) is None,
        )
        result = rows[f"fyrr/{p}/freshness"]
        result["metrics"].update(facts)
        if not all(facts.values()):
            result["status"] = "failed"

    task(
        rows,
        "repo.remove",
        removed=removed.revision is None,
        deleted=all(c["deleted"] for c in checks.values()),
        current=all(c["current"] for c in checks.values()),
        stale=all(c["stale"] for c in checks.values()),
    )

    def verified(source):
        version = publish(writer, fork, fork.status()[0].event + 1, source)
        fetched = {}
        for path, expected in source.items():
            records = read(fork, ben, version, path)
            if records != [expected]:
                raise UnverifiedSource
            (fetched[path],) = records
        return fetched

    try:
        references(rows, files, verified)
    except UnverifiedSource:
        task(rows, "scip_ingest", source_verified=False)
        return 0

    before = statuses.total()
    key = "fyrr/a.ts/override"
    try:
        rows[key] = ts_override(verified)
    except UnverifiedSource:
        rows[key].update(status="failed", metrics=dict(source_verified=False))
    return statuses.total() - before


def pin(client, root):
    page = client.fetch("task", dict(source_id="_api", root_id=root, consistency="strong"))
    record = page["documents"][0]["records"][0]
    loc = refs.Location("task", "_api", root, record["record_id"], record["revision"], 0)
    return refs.Batch(page["metadata"]["publication_id"], (loc.encode(),), (len(record["text"]),))


REV = "a" * 40
TEAM = ["usr:ann", "usr:ben"]


def symbol_file(path, data, repo="demo", reader="usr:ann"):
    info: dict = {}
    extract(path, data, info)
    facts = []
    for section in info["sections"]:
        if symbol := section.get("code_symbol"):
            span = symbol["source_span"]
            fact = labels.symbol(
                info["language"],
                symbol["qualified_name"],
                symbol["signature"],
                (span["start_byte"], span["end_byte"]),
                kind=symbol["kind"],
            )
            fact["enclosing_symbol"] = symbol["enclosing_symbol"] or ""
            facts.append(fact)
    return labels.File(
        path,
        data,
        facts,
        repo,
        reader,
        version=info["extractor_version"],
        coverage="ok" if info["extraction_status"] == "parsed" else "partial",
    )


def symbol_pin(reader, namespace, files, revision=REV):
    page = reader.query(namespace, dict(order="updated_at", limit=1, consistency="strong"))
    return SimpleNamespace(
        publication=page["metadata"]["publication_id"],
        blobs={(f.repo, f.path): f.data for f in files},
        revisions={f.repo: revision for f in files},
    )


def symbol_checks(rows, writer, ann, ben):
    nested = (
        '# π\r\ndef outer():\r\n    def inner():\r\n        return "čaj"\r\n    return inner()\r\n'
    ).encode()
    java = b"class B { void run() {} void run(int x) {} }"
    payload = "π" * 450
    bodies = [f'def f{i}(): return "{payload}"' for i in range(4)]
    files = [
        symbol_file("B.java", java),
        symbol_file("comments.py", b"# def run(): pass"),
        symbol_file("nested.py", nested),
        symbol_file("large.py", "\n".join(bodies).encode()),
        symbol_file("B.java", java, "other", "usr:ben"),
    ]
    docs = [doc for f in files for doc in lookup.documents(f, sections=True)]
    settings = dict(write_api=dict(open=False), attributes=lookup.attributes(True))
    writer.write("symbols", dict(settings=settings, upserts=docs))
    pin = symbol_pin(ann, "symbols", files)

    def ask(reader=ann, **kwargs):
        return lookup.lookup(lambda **q: reader.query("symbols", q), pin, sections=True, **kwargs)

    methods = ask(name="run")
    task(
        rows,
        "symbol",
        overloads=methods["state"] == "ambiguous"
        and [(i["path"], i["qualified_name"], i["signature"]) for i in methods.get("items", [])]
        == [("B.java", "B.run", "void run()"), ("B.java", "B.run", "void run(int x)")],
        decoy=ask(path="comments.py", name="run") == dict(state="missing", items=[]),
    )
    outline = ask(path="nested.py")
    task(
        rows,
        "outline",
        spans=outline["state"] == "ok"
        and [
            (
                i["qualified_name"],
                i["signature"],
                i["start_byte"],
                i["end_byte"],
                i["start_line"],
                i["end_line"],
            )
            for i in outline.get("items", [])
        ]
        == [("outer", "def outer():", 6, 79, 2, 5), ("outer.inner", "def inner():", 24, 59, 3, 4)],
    )
    inner = ask(path="nested.py", name="inner", body=80)
    task(
        rows,
        "enclosing",
        inner=inner["state"] == "ok"
        and [
            (i["qualified_name"], i["enclosing_symbol"], i["start_byte"], i["end_byte"])
            for i in inner.get("items", [])
        ]
        == [("outer.inner", "outer", 24, 59)],
    )
    # Stop inside č. A byte budget must never emit a partial code point.
    prefix = b'def inner():\r\n        return "'
    short = ask(qualified="outer.inner", body=len(prefix) - len(b"def inner():") + 1)
    first = ask(path="large.py", body=1024)
    second = ask(path="large.py", body=1024, cursor=first.get("next"))
    pin.blobs["demo", "nested.py"] = nested + b"# edited"
    stale = ask(qualified="outer.inner", body=80)
    pin.blobs["demo", "nested.py"] = nested
    task(
        rows,
        "read",
        stale=stale == dict(state="changed"),
        exact=[(i["revision"], i["text"].encode(), i["truncated"]) for i in inner.get("items", [])]
        == [(REV, nested[24:59], False)],
        bounded=[(i["text"].encode(), i["truncated"]) for i in short.get("items", [])]
        == [(prefix, True)],
        pages="next" in first
        and "next" not in second
        and [i["text"] for page in (first, second) for i in page.get("items", [])] == bodies,
        budget=all(
            len(lookup.encode(p)) <= 4096 for p in (methods, outline, inner, short, first, second)
        ),
    )
    # Feed the connector a frozen Git tree, including excluded and unmatched controls.
    paths = ("src/tool", "src/a.kt", "src/generated/b.kt", "outside.py")
    entries = [dict(path=p, sha=REV, mode="100644", type="blob") for p in paths]
    repo = tree.Repository(1, "demo/shop", "private", 1, "Organization", False)
    listing = tree.Tree(
        {
            repo.path + "/git/commits/" + REV: dict(tree=dict(sha=REV)),
            repo.path + "/git/trees/" + REV: dict(sha=REV, truncated=False, tree=entries),
        }
    )
    scope = tree.SelectedRepository(
        id=1,
        branch="main",
        issues=False,
        pull_requests=False,
        prose=False,
        code=True,
        by_pattern=False,
        default_branch=False,
        history_depth=0,
        code_paths=("src/*",),
        code_exclude=("src/generated/*",),
    )
    task(
        rows,
        "file_selection",
        globs=[f.path for f in listing.files(repo, scope, REV)] == ["src/tool", "src/a.kt"],
        scoped=ask(repo="other", path="B.java") == dict(state="missing", items=[])
        and ask(ben, repo="other", path="B.java")["state"] == "ok"
        and {i["repo"] for i in methods.get("items", [])} == {"demo"},
    )


def history_checks(rows, writer, ann, ben):
    project, old, path = "demo/shop", "src/účtuj.py", "src/pay.py"
    declaration = 'def účtuj(): return "platba"'
    fix = "4" * 40
    handler = symbol_file(path, declaration.encode(), project)
    (doc,) = lookup.documents(handler, sections=True)
    doc["readers"] = TEAM
    reason = "Retrying a payment can charge the customer twice."

    def event(key, day, status, text, *, kind="git-change", branch="main", file=path, **extra):
        data = dict(
            path=file, branch=branch, commit=str(day) * 40, status=status, text=text, **extra
        )
        return dict(
            id=key,
            project=project,
            source_type=kind,
            source_uri=f"https://example.test/{key}",
            updated_at=f"2026-01-{day:02}T00:00:00Z",
            readers=TEAM,
            text=json.dumps(data, ensure_ascii=False),
        )

    docs = [
        doc,
        dict(id="deleted/retry", source_type="branch", text="2" * 40, readers=TEAM),
        event("stable", 1, "affected", declaration, branch="stable", file=old),
        event("related", 2, "closed", reason, kind="review", branch="deleted/retry", file=old),
        event("move", 3, "rename", declaration, previous_path=old),
        event("fix", 4, "fix", "Guard retries"),
        event("match", 5, "open", "Opakovat platbu safely", kind="review", branch="proposal"),
    ]
    settings = dict(write_api=dict(open=False), attributes=lookup.attributes(True))
    writer.write("history", dict(settings=settings, upserts=docs))
    book = history.Decisions(
        "history", "main", "usr:admin", writer, {"ann": ann, "ben": ben}, set()
    )
    options = dict(
        settings=dict(history_depth=20, code=True, pull_requests=True, incidents=True),
        releases={"stable"},
        proposal="opakovat platbu",
    )

    def by_path(reader, **kwargs):
        return history.trace(reader, "history", project, path, default="main", **options, **kwargs)

    def by_name(worker, pin):
        return history.trace_symbol(
            book, worker, project, "účtuj", pin=pin, topic="retry", **options
        )

    before = by_path(ann)
    original = by_name("ann", symbol_pin(ann, "history", [handler], fix))
    writer.write("history", dict(deletes=["deleted/retry"]))
    incident = event("INC-782", 6, "resolved", "Private outage", kind="incident")
    writer.write("history", dict(upserts=[dict(incident, readers=["usr:ben"])]))
    pin = symbol_pin(ann, "history", [handler], fix)
    public, private = by_path(ann), by_path(ben)
    named, authorized = by_name("ann", pin), by_name("ben", pin)
    timeline = public["timeline"]
    events = {e["root_id"]: e for e in timeline}
    related = events.get("related", {})
    visible = [e["root_id"] for e in timeline] == ["stable", "related", "move", "fix", "match"]
    hidden = (
        public == before
        and named == original
        and all(marker not in str((public, named)) for marker in ("INC-782", "Private outage"))
    )
    granted = private["timeline"] == authorized["timeline"] and [
        (e["root_id"], e["text"]) for e in private["timeline"] if e["source_type"] == "incident"
    ] == [("INC-782", "Private outage")]
    moved = [
        (e["path"], e["previous_path"], e["branch"], e["applicability"], e["commit"])
        for e in timeline
        if e["source_type"] == "git-change"
    ] == [
        (old, None, "stable", "release", "1" * 40),
        (path, old, "main", "default", "3" * 40),
        (path, None, "main", "default", fix),
    ] and all(events.get(k, {}).get("text") == declaration for k in ("stable", "move"))
    # A cutoff is a pinned publication. Neither API may silently advance it.
    backport = event("backport", 7, "fix", f"(cherry picked from commit {fix})", branch="stable")
    writer.write("history", dict(upserts=[backport]))
    try:
        by_path(ann, expected_publication=pin.publication)
    except ValueError as error:
        refused = str(error) == "publication changed"
    else:
        refused = False
    cutoff = refused and by_name("ann", pin) == dict(state="changed", timeline=[])
    latest = by_path(ann)["timeline"]
    caught_up = (
        len(latest) == len(timeline) + 1
        and latest[:-1] == timeline
        and latest[-1]["root_id"] == "backport"
    )
    task(
        rows, "history", moved=moved, visible=visible, hidden=hidden, granted=granted, cutoff=cutoff
    )
    definition = named.get("definition", {})
    task(
        rows,
        "symbol_history",
        moved=moved and named["timeline"] == timeline,
        pinned=named["state"] == "ok"
        and definition.get("qualified_name") == "účtuj"
        and definition.get("path") == path
        and definition.get("revision") == fix,
        hidden=hidden,
        granted=granted,
        cutoff=cutoff,
    )
    closed = (
        related.get("status") == "closed"
        and related.get("applicability") == "unmerged"
        and related.get("branch") == "deleted/retry"
    )
    task(
        rows,
        "why",
        moved=moved,
        closed=closed and related.get("path") == old and related.get("text") == reason,
        uncertain="Cause unknown" in public["uncertainty"],
        hidden=hidden,
        cutoff=cutoff,
    )
    task(rows, "catch_up", visible=visible and caught_up, moved=moved, cutoff=cutoff, hidden=hidden)
    task(
        rows,
        "pr_check",
        visible=visible and hidden,
        closed=closed,
        related=related.get("possible_duplicate") is False,
        literal=events.get("match", {}).get("possible_duplicate") is True,
    )
    task(
        rows,
        "backport_gap",
        unfixed=visible
        and moved
        and events["stable"]["status"] == "affected"
        and events["fix"]["status"] == "fix"
        and not any(e.get("cherry_pick_of") for e in timeline),
        fixed=caught_up
        and latest[-1]["branch"] == "stable"
        and latest[-1]["applicability"] == "release"
        and latest[-1].get("cherry_pick_of") == events.get("fix", {}).get("commit"),
    )


def cli(reader, url, key, namespace, **body):
    search = "question" in body
    output = subprocess.check_output(
        [str(reader), "context", *([] if search else ["read"])],
        env=dict(FYRR_READER=url, FYRR_NAMESPACE=namespace, FYRR_API_KEY=key),
        input=json.dumps(body).encode(),
        timeout=20,
    )
    return json.loads(output)["hits" if search else "items"]


def citations(rows, writer, ann, reader, url, key):
    def ask(**body):
        return cli(reader, url, key, "task", **body)

    question = "Backups"
    text = "Backups require one check."
    doc = dict(id="policy", text=text, readers=TEAM)
    writer.write("task", dict(upserts=[doc]))
    (source,) = pin(ann, doc["id"]).references("task")
    hits = ask(question=question)
    expected = source.location("task").encode()
    cited = len(hits) == 1 and hits[0].get("evidence_ref") == expected
    ref = hits[0]["evidence_ref"] if cited else expected
    opened = ask(evidence_ref=ref)
    edited = "Backups require two checks."
    writer.write("task", dict(upserts=[dict(doc, text=edited)]))
    changed = ask(evidence_ref=ref)
    updated = ask(question=question)
    writer.write("task", dict(patches=[dict(id=doc["id"], readers=["usr:ben"])]))
    # A strong read observes the published revocation before the default-consistency query.
    revoked = ask(evidence_ref=ref)
    task(
        rows,
        "ask",
        cited=cited and hits[0].get("excerpt") == text,
        updated=len(updated) == 1 and updated[0].get("excerpt") == edited,
        revoked=ask(question=question) == [],
    )
    task(
        rows,
        "verify_citations",
        opened=cited
        and len(opened) == 1
        and opened[0].get("status") == "ok"
        and opened[0].get("text") == text
        and opened[0].get("record_id") == source.record
        and opened[0].get("revision") == source.revision,
        changed=changed == [dict(status="changed")],
        revoked=revoked == [dict(status="unavailable")],
    )

    path = "č/návrh.md"
    lines = "".join(f"Line {i} 🧪\n" for i in range(200))
    writer.write("task", dict(upserts=[dict(id=path, text=lines, readers=TEAM)]))
    (first,) = ask(evidence_ref=pin(ann, path).tokens[0])
    cursor = first.get("next_cursor")
    (second,) = ask(cursor=cursor) if cursor else [{}]
    renamed = dict(id="č/plán.md", text="New revision", readers=TEAM)
    writer.write("task", dict(deletes=[path], upserts=[renamed]))
    task(
        rows,
        "cursor",
        joined=first.get("status") == second.get("status") == "ok"
        and first.get("truncated") is True
        and second.get("truncated") is False
        and first.get("text", "") + second.get("text", "") == lines,
        stale=bool(cursor) and ask(cursor=cursor) == [dict(status="stale_cursor")],
    )


def impact_checks(rows, writer, server, reader, url, key):
    build, _ = impact.fixture()
    docs = [
        dict(id=r.root_id, text=r.data.decode(), readers=TEAM, vector=RETRIEVAL["axis"](0))
        for r in build.records.values()
    ]
    writer.write("eval", dict(upserts=docs))
    records = impact.grants(server, key, build)
    result = impact.report(build, records)
    tests = result["post_edit"]["tests"]
    task(rows, "tests_for", selected=[t["target"] for t in tests] == [impact.MODULE])

    note = records[impact.BRIDGE, impact.NOTES]
    expected = []
    text = note.data.decode()
    for kind, excerpt in (("constraint", impact.CONSTRAINT), ("prior_decision", impact.DECISION)):
        start = text.index(excerpt)
        expected.append((kind, excerpt, refs.Location(*note[:5], start).encode()))
    actual = [(c["kind"], c["excerpt"], c["evidence_ref"]) for c in result["pre_edit"][1:]]
    tokens = [ref for _, _, ref in actual]
    opened = cli(reader, url, key, "eval", evidence_refs=tokens) if actual == expected else []
    task(
        rows,
        "edit_context",
        exact=actual == expected,
        reopened=[(item.get("status"), item.get("text")) for item in opened]
        == [("ok", text[refs.Location.decode(ref).start :]) for _, _, ref in expected],
    )
    cochange = impact.Link("historical_cochange", impact.TEST)
    hit = impact.Link("coverage", impact.TEST, impact.REVISION, impact.BUILD)

    def coverage(*links, measured=False):
        report = impact.report(build, records, cochange, *links)
        selected = report["post_edit"]["tests"]
        if len(selected) != 1 or selected[0]["target"] != impact.MODULE:
            return False
        test = selected[0]
        if measured:
            return (
                test["coverage"] == "measured_coverage"
                and test.get("source_revision") == impact.REVISION
                and test.get("build_id") == impact.BUILD
                and not report["gaps"]
            )
        return (
            test["coverage"] == "unknown_coverage"
            and "historical_cochange" in test["reasons"]
            and "measured_coverage" not in test["reasons"]
            and "unknown_coverage" in report["gaps"]
            and ("stale_coverage" in report["gaps"]) == bool(links)
        )

    task(
        rows,
        "coverage_claim",
        absent=len(tests) == 1 and tests[0]["coverage"] == "unknown_coverage",
        measured=coverage(hit, measured=True),
        cochange=coverage(),
        revision=coverage(hit._replace(source_revision="old")),
        build=coverage(hit._replace(build_id="other")),
    )
    patches = [
        dict(id=r.root_id, readers=["usr:ben"])
        for (project, _), r in records.items()
        if project == impact.BRIDGE
    ]
    writer.write("eval", dict(patches=patches))
    hidden = impact.report(build, impact.grants(server, key, build))
    output = json.dumps(hidden, ensure_ascii=False)
    for ref in re.findall(r"v1\.[A-Za-z0-9_-]+", output):
        output += json.dumps(impact.fields(ref), ensure_ascii=False)
    affected = result["post_edit"]["affected"]
    paths = [[h["file"] for h in row["path"]] for row in affected]
    task(
        rows,
        "impact",
        dependent=paths
        == [
            ["service.rs", "bridge.rs"],
            ["service.rs", "shop.rs"],
            ["service.rs", "bridge.rs", "app.rs"],
        ],
        limited="access_limited" in hidden["gaps"],
        hidden=hidden["pre_edit"] == result["pre_edit"][:1]
        and hidden["post_edit"] == dict(affected=affected[1:2], tests=[])
        and all(
            s not in output
            for s in ("bridge", "forward", impact.NOTES, impact.CONSTRAINT, impact.DECISION)
        ),
    )


def scoped_recall(rows, work, writer, ann, url, key, job):
    # The check ID identifies the tool that produced this failure.
    target = dict(repo=job["repo"], check_id=job["check_id"], path="src/č.py", symbol="size")
    variants = dict(repo="fork", path="test/č.py", symbol="limit", check_id="lint")
    roots = {}
    texts = {}
    docs = []
    scopes = {field: target | {field: value} for field, value in variants.items()}
    for field, fields in {"match": target, **scopes}.items():
        root = recall.scope_id(**fields, error_category="capacity")
        roots[field] = root
        fix = "Use four" if field == "match" else f"Foreign {field}"
        texts[root] = json.dumps(
            dict(revision=REV, fix=fix, applies_when="capacity", next_check="batch")
        )
        docs.append(
            dict(
                id=root, text=texts[root], source_uri=f"https://example.test/{field}", readers=TEAM
            )
        )
    writer.write("task", {"upserts": docs})
    approved = {root: pin(ann, root) for root in texts}
    trigger = recall.Recall(work, "ann", url, "task")

    def lookup_hints():
        return trigger.lookup(
            job,
            "capacity",
            api_key=key,
            approved=approved,
            path=target["path"],
            symbol=target["symbol"],
        )

    hints = lookup_hints()
    scope = quality.Scope("team", job["repo"], frozenset(TEAM))
    query = quality.Context(scope, job["task"], target["symbol"], REV, "capacity", "")
    choices = [
        quality.Advice(query, ((h["root_id"], texts[h["root_id"]]),), 1, 1, reviewed=True)
        for h in hints
    ]
    ranking = quality.Replay(scope, ann, "task").rank(query, choices, job["task"], 2)
    selected = [k for decision in ranking.suggestions for k in decision.evidence_ids]

    def evidence(documents):
        if not documents:
            return None
        packet = startup.lookup(ann, "task", "", documents)
        return json.loads(packet.removeprefix(startup.NOTICE.encode()))

    root = roots["match"]
    token = approved[root].tokens[0]
    expected = dict(link="https://example.test/match", excerpt=texts[root], evidence_ref=token)
    first = evidence([dict(source_id="_api", root_id=k) for k in selected])
    task(
        rows,
        "scoped-recall",
        advice=[(h["fix"], h["evidence_ref"]) for h in hints] == [("Use four", token)],
        ranked=selected == [root],
        startup=first == dict(outcome="ok", evidence=[expected]),
        **{field: roots[field] not in selected for field in variants},
    )
    with patch.object(trigger, "_fetch", wraps=trigger._fetch) as fetch:
        repeated = lookup_hints()
    follow_up = [approved[root].references("task")[0].document()]
    manual = evidence(follow_up)
    writer.write("task", {"patches": [dict(id=root, readers=["usr:ben"])]})
    task(
        rows,
        "follow-up",
        once=bool(hints) and repeated == [] and trigger.counts.lookups == 1 and not fetch.called,
        manual=manual == dict(outcome="ok", evidence=[expected]),
        revoked=evidence(follow_up) == dict(outcome="empty", evidence=[]),
    )


def feedback(rows, work, writer, ann, url, key, notes, root):
    job = dict(
        tenant="team",
        repo="repo",
        branch="main",
        revision=REV,
        task="batch",
        run="ci",
        attempt=1,
        event_seq=1,
        check_id="batch",
        evidence_refs=["b" * 32],
    )

    snapshot = protocol.freeze((protocol.HERE / "snapshot.json").read_bytes())
    assignment = snapshot["tasks"][0]
    hidden = json.loads((protocol.HERE / "held_out.json").read_bytes())[0]
    initial = assignment["choices"][0]
    capacity = snapshot["ci_capacity"][0]

    def run(attempt, size):
        return events.run_check(
            [sys.executable, "-c", f"raise SystemExit({size} > {capacity})"],
            store=work,
            principal="ann",
            job=dict(job, attempt=attempt),
            retry_seconds=protocol.SECONDS,
        )

    failed = run(1, initial)
    scoped_recall(rows, work, writer, ann, url, key, job)
    trigger = recall.Recall(work, "ann", url, "task")

    def hints(current, category="capacity"):
        return trigger.lookup(current, category, api_key=key, approved={root: batch})

    batch = pin(ann, root)
    offered = hints(job)
    size = int(offered[0]["fix"]) if offered else initial
    used = size != initial
    passed = run(2, size) == 0 and all(protocol.grade(assignment, {"batch": size}, hidden))
    trigger.outcome(changed_action=used, verified_fix=passed)
    task(
        rows,
        "after-error",
        failure=failed == 1,
        changed=trigger.counts.hints_changed_action == 1,
        verified=trigger.counts.verified_fixes == 1,
        once=not hints(job),
    )
    task(
        rows,
        "no-help",
        unrelated=not hints(job, "timeout") and trigger.counts.no_hit == 1,
        retry=passed and not hints(dict(job, attempt=2)),
    )

    scope = quality.Scope("team", "repo", frozenset(TEAM))
    query = quality.Context(scope, "batch", "size", REV, "capacity", "")
    replay = quality.Replay(scope, ann, "task")
    advice, rare = [
        quality.Advice(query, ((k, notes[k]),), 1, n, reviewed=True)
        for n, k in enumerate((root, "rare"))
    ]

    def rank(enabled):
        return replay.rank(query, [advice, rare], "retry", 10, enabled=enabled)

    baseline = rank(False)
    kind = quality.Kind
    replay.record([quality.Signal(advice, "run", "offer", kind.OFFERED)], enabled=True)
    delivered = rank(True).suggestions
    if passed and used:
        verdict = f"run independently_confirmed {root}"
        writer.write("task", {"upserts": [dict(id="verdict", text=verdict, readers=TEAM)]})
        evidence = replace(advice, evidence=(*advice.evidence, ("verdict", verdict)))
        confirmation = quality.Signal(evidence, "run", "result", kind.CONFIRMED)
        replay.record([confirmation, confirmation], enabled=True)
    ranked = rank(True).suggestions
    task(
        rows,
        "feedback",
        delivery=delivered[1].tasks == {kind.OFFERED: 1},
        replay=ranked[0].tasks == {kind.OFFERED: 1, kind.CONFIRMED: 1},
    )
    task(
        rows,
        "usefulness",
        verified=passed and used and ranked[0].evidence_ids == (root, "verdict"),
        promoted=ranked[0] != delivered[0],
        rollback=rank(False) == baseline,
    )
    replay.suppress(root)
    pruned = rank(True)
    task(
        rows,
        "pruning",
        rare=pruned.suggestions == baseline.suggestions[:1],
        suppressed=[d.reason for d in pruned.withheld] == ["suppressed"],
    )
    for attempt, name in enumerate(("old", "progress"), 1):
        event = events.latest(
            work, principal="ann", tenant="team", task="batch", run="ci", attempt=attempt
        )
        notes[name] = f"attempt {attempt}: {event['status']}"


def check_events(rows, store, plan):
    store.mkdir(mode=0o700)
    job = plan.check()
    canary = "transcript-canary"
    command = [sys.executable, "-c", f"print({canary!r}); raise SystemExit(7)"]
    code = events.run_check(command, store=store, principal="ann", job=dict(job, attempt=3))
    task(rows, "consent", ran=code == 7, empty=not any(store.iterdir()))

    def rejected(**fields):
        try:
            events.run_check(
                command, store=store, principal="ann", job=job | fields, retry_seconds=600
            )
        except ValueError:
            return True
        return False

    extra = rejected(attempt=4, transcript=canary)
    secret = rejected(attempt=5, check_id="secret")
    clean = not any(store.iterdir())
    code = events.run_check(command, store=store, principal="ann", job=job, retry_seconds=600)
    saved = next((path.read_bytes() for path in store.glob("*.json")), b"")
    try:
        event = events.validate_event(json.loads(saved))
    except ValueError:
        event = {}
    task(
        rows,
        "sanitization",
        extra=extra,
        secret=secret,
        rejected_without_write=clean,
        transcript=bool(saved)
        and all(canary.encode() not in p.read_bytes() for p in store.rglob("*") if p.is_file()),
    )

    # Kill the child runner after it persisted the start but before it can acknowledge exit.
    interrupted = dict(job, attempt=2)
    launch = f"""
import os, sys
from pathlib import Path
from recovery.check_event import run_check
command = [sys.executable, "-c", f"import os, signal; os.kill({{os.getpid()}}, signal.SIGKILL)"]
run_check(command, store=Path({str(store)!r}), principal="ann",
          job={interrupted!r}, retry_seconds=600)
"""
    stopped = subprocess.run([sys.executable, "-c", launch], cwd=FACTORY, timeout=10)
    start = (
        events.latest(
            store,
            principal="ann",
            tenant=job["tenant"],
            task=job["task"],
            run=job["run"],
            attempt=2,
        )
        or {}
    )
    started = (
        start.get("status") == "started" and start.get("last_verified_stage") == "check_started"
    )
    task(
        rows,
        "interrupted-check",
        killed=stopped.returncode == -signal.SIGKILL,
        started=started,
        unacknowledged=start.get("event_seq") == 1,
    )
    task(
        rows,
        "capture",
        bounded=0 < len(saved) <= 4096,
        started=started,
        exited=code == 7
        and event.get("status") == "failed"
        and event.get("last_verified_stage") == "check_exited",
        identity=all(event.get(k) == v for k, v in dict(job, event_seq=2).items()),
    )
    return event


def briefs(rows, store, plan, policy, readers, event):
    job = plan.job
    ann, ben = readers["ann"], readers["ben"]
    (ref,) = plan.check()["evidence_refs"]
    (source,) = plan.sources
    until = int(time.time()) + 300
    pins = {ref: (source.record, source.revision, until)}
    branch = brief.Branch(
        store,
        job.tenant,
        job.task,
        plan.run,
        job.branch,
        job.author,
        plan.attempt,
        until,
        {ref: source},
    )
    other = replace(branch, branch="alternative", attempt=3)
    assignments = [
        dict(id=b.assignment(user), text="assigned", readers=["usr:" + user])
        for b in (branch, other)
        for user in readers
    ]
    policy.client.write(job.tenant, dict(upserts=assignments))
    delivery = handoff.Handoff(policy, None, lambda *_: False, lambda _: None)
    fallback = branch.pickup(plan, delivery, readers, "ann", current_patch=None) or {}

    def entry(text, **extra):
        return dict(text=text, state="reported", evidence_refs=[ref], **extra)

    goal = entry("Bound retries")
    alternate = entry("Stream batches")
    version = branch.checkpoint(ann, 0, "start", 1, dict(goal=goal), pins)
    other.checkpoint(ann, 0, "start", 1, dict(goal=alternate), pins)
    first = branch.resume(ann, "ann")
    task(
        rows,
        "turn",
        saved=version == 1 and first.get("goal") == goal,
        confirmed=first.get("verified_outcomes") == event and event.get("status") == "failed",
    )
    task(
        rows,
        "branch-primer",
        isolated=other.resume(ann, "ann")
        == dict(
            goal=alternate, version=1, verified_outcomes=None, uncommitted_patch_retained=False
        ),
    )
    # Reconstruct the runner from its assignment alone after dropping the worker context.
    branch = replace(branch)
    resumed = branch.resume(ann, "ann") or {}
    task(
        rows, "compaction", preserved=resumed == first and resumed.get("verified_outcomes") == event
    )
    pickup = branch.pickup(plan, delivery, readers, "ann", current_patch=None) or {}
    task(
        rows,
        "resume",
        missing=fallback.get("status") == "failed"
        and "brief" not in fallback
        and fallback.get("next_action") == "restore_patch_then_rerun",
        restored=pickup.get("brief", {}).get("goal", {}).get("text") == goal["text"]
        and pickup.get("status") == "failed"
        and pickup.get("last_verified_stage") == "check_exited",
    )

    # Branch keeps only its head. The existing authorized ledger keeps approved versions.
    admin = memory.Admin(
        policy, (job.tenant, job.repo), {u: u for u in readers}.get, lambda _: False, {}
    )

    def archive(snapshot):
        v = snapshot["version"]
        request = (
            dict(op="remember", evidence_refs=[ref])
            if v == 1
            else dict(op="correct", version=v - 1)
        )
        admin.run(
            "ann", job, dict(request, id="brief", text=json.dumps(snapshot), reason="checkpoint")
        )

    archive(first)
    attempts = {"double": "Eight timed out", "skip": "Zero lost work"}

    def save(name):
        dead = entry(name, counterexample=attempts[name])
        try:
            return branch.checkpoint(ann, 1, name, 2, dict(dead_ends=dead), pins)
        except ValueError as error:
            if str(error) != "stale_version":
                raise
            return None

    with ThreadPoolExecutor(2) as pool:
        results = dict(zip(attempts, pool.map(save, attempts), strict=True))
    second = branch.resume(ann, "ann")
    archive(second)
    branch.handoff(ann, 2, "ben", until)
    pinned = branch.resume(ben, "ben", 2)
    # Retry the losing edit against the reloaded head, retaining both counterexamples.
    dead = second["dead_ends"]
    loser = next(name for name in attempts if name != dead["text"])
    merged = entry(
        dead["text"] + "/" + loser, counterexample=dead["counterexample"] + "/" + attempts[loser]
    )
    third = branch.checkpoint(ann, 2, "merge", 3, dict(dead_ends=merged), pins)
    final = branch.resume(ann, "ann")
    archive(final)
    try:
        branch.checkpoint(ann, 2, "late", 4, dict(goal=alternate), pins)
        stale = False
    except ValueError as error:
        stale = str(error) == "stale_version"
    task(
        rows,
        "concurrency",
        conflict=list(results.values()).count(None) == 1 and results[dead["text"]] == 2,
        stale=stale and branch.resume(ann, "ann") == final,
    )
    task(
        rows,
        "brief-save",
        version=third == 3,
        retained=final.get("dead_ends") == merged
        and set(merged["counterexample"].split("/")) == set(attempts.values()),
    )
    chain = admin.run("ben", job, dict(op="export", id="brief")).get("history", [])
    history = [(r["version"], json.loads(r["text"])) for r in chain]
    task(
        rows,
        "brief-history",
        complete=history == [(1, first), (2, second), (3, final)],
        pinned=pinned == second
        and (2, pinned) in history
        and branch.resume(ben, "ben", 2) is None
        and branch.resume(ben, "ben", 3) is None,
    )


def recover(rows, work, state, job, ann, ben):
    batch = pin(ann, "code")
    plan = recovery.Recovery(
        job, "retry", 1, 1, "batch", "task", batch.references("task"), dirty=True
    )
    readers = {"ann": ann, "ben": ben}
    (opaque,) = plan.check()["evidence_refs"]

    def granted(current, actor, ref):
        if ref == opaque:
            return pin(readers[actor], "code").tokens == batch.tokens
        return state.can_read(current, actor, ref)

    active = job
    policy = replace(state, current=lambda j: j == active, can_read=granted)
    store = work / "checks"
    approved = plan.approve(policy)
    event = check_events(rows, store, plan)
    briefs(rows, store, plan, policy, readers, event)

    def resume(attempt):
        return attempt.resume(store, policy, readers, "ben", current_patch=None)

    result = resume(plan) or {}
    unapproved = resume(replace(plan, attempt=2))
    active = replace(job, assignment="next-attempt")
    task(
        rows,
        "recovery",
        approved=approved,
        confirmed=result.get("status") == "failed"
        and result.get("check_id") == plan.check_id
        and result.get("last_verified_stage") == "check_exited"
        and result.get("lost_result") is False,
        cited=result.get("evidence_refs") == list(batch.tokens),
        missing=result.get("missing_patch") is True
        and result.get("patch_id") is None
        and result.get("next_action") == "restore_patch_then_rerun",
        unapproved=unapproved is None,
        stale=resume(plan) is None,
    )

    active = replace(job, branch="fix/batch", assignment="private", readers=())
    saved = policy.run(
        active,
        "ann",
        dict(op="remember", id="private", text="limit", reason="CI", evidence_refs=["code"]),
    )
    request = dict(op="recall", id="private")
    owner = policy.run(active, "ann", request)
    active = replace(active, readers=("ben",))
    widened = policy.run(active, "ben", request)
    active = replace(active, branch="main")
    task(
        rows,
        "private-learning",
        private=saved.get("readers") == ["ann"] and owner == saved,
        audience=widened == memory.DENIED,
        branch=policy.run(active, "ann", request) == memory.DENIED,
        merged=policy.run(active, "ben", request) == memory.DENIED,
    )


def linked_lessons(rows, work, writer, ann, ben, book, rule):
    book = replace(book, readers={**book.readers, book.owner_id: writer})
    source = publication.Source(work / "lessons")
    source.initialize(writer)
    source.access(writer, 1, [book.owner_id, *TEAM], minimum=1)
    links = code_memory.Memory(source, book)
    original, moved = "batch.py", "č/send.py"
    signature = "def send():"
    prefix = b"from limits import limit\n"
    body = prefix + (signature + " return limit()").encode()
    digest = hashlib.sha256(b"limits.limit").hexdigest()

    def update(event, path, limit, identity="send"):
        data = {path: body, "limits.py": f"def limit(): return {limit}".encode()}
        version = publish(writer, source, event, data)
        symbol = code_memory.Definition(
            identity, path, "send", signature, len(prefix), len(body), digest
        )
        links.update("main", data, code_memory.Build(version.revision, (symbol,)))
        return version.revision

    first = update(1, original, 4)
    scope = review.Scope("main", first, [original, "limits.py"], ["send"], [])
    lesson = replace(rule, scope=scope)
    book.promote("limit", lesson, scope, audience=list(book.readers), approved=True)
    links.bind("retry", "limit", lesson)
    expected = review.Advice(lesson, [lesson.reason])

    def current(path, state):
        result = links.lookup("ann", (path, "send"))
        if not result or len(result[1]) != 1:
            return False
        page, (hint,) = result
        return (
            page["documents"][0]["records"][0]["text"].encode() == body
            and hint.state == state
            and hint.actionable
            and hint.advice == expected
            and hint.observed.target == (path, "send")
        )

    visible = links.recall("ben") == links.recall("ann") != []
    source.access(writer, 2, [book.owner_id, "usr:ann"], minimum=1)
    task(
        rows,
        "caller-lessons",
        current=current(original, "current"),
        revoked=visible
        and links.recall("ben") == []
        and links.lookup("ben", (original, "send")) is None,
    )
    update(2, moved, 4)
    relocated = current(moved, "moved") and links.recall("ann", (original, "send")) == []

    def stale(path, state, revision):
        hints = links.recall("ann")
        result = links.lookup("ann", (path, "send"))
        return (
            len(hints) == 1
            and result is not None
            and result[1] == (hints if state == "changed" else [])
            and hints[0].state == state
            and not hints[0].actionable
            and hints[0].advice is None
            and hints[0].observed_revision == revision
        )

    changed = stale(moved, "changed", update(3, moved, 8))
    # Identical text at a new path without verified continuity cannot inherit the advice.
    replaced = stale("other.py", "ambiguous", update(4, "other.py", 4, "replacement"))
    task(rows, "linked-memory", moved=relocated, dependency=changed, replacement=replaced)


def review_findings(rows, work, writer, ann, ben):
    topic = "batch-size"
    sources = {"guide": "Keep size at four", "counter": "Four timed out. Use two"}
    writer.write(
        "task",
        {"upserts": [dict(id=k, text=v, readers=[*TEAM, "usr:admin"]) for k, v in sources.items()]},
    )
    book = review.Decisions(
        "task",
        "main",
        "usr:admin",
        writer,
        {"ann": ann, "ben": ben},
        {("_api", key) for key in sources},
    )
    journal = review.Journal(book, work / "reviews", lambda: 100)
    scope = review.Scope("main", REV, ["a.py"], [], ["batch"])

    def claim(root):
        (citation,) = pin(ann, root).references("task")
        return review.Review(
            scope,
            "constraint",
            "confirmed_outcome",
            "2026-12-24",
            [citation.document()],
            sources[root],
            "When capacity changes",
        )

    rule = claim("guide")
    linked_lessons(rows, work, writer, ann, ben, book, rule)
    submission = (topic, "ann", "save", rule, ["ann", "ben"], 90, 200)
    first = journal.submit(*submission)
    replayed = journal.submit(*submission)
    pending = journal.view(topic, "ben", current=scope)
    journal.review(topic, *replayed, "confirm", current=scope)
    facts = journal.view(topic, "ben", current=scope)
    key = first[0]
    supports = facts[key].supports if key in facts else []
    task(
        rows,
        "deduplication",
        receipt=first == replayed == (key, 1),
        single=list(facts) == [key] and len(supports) == 1,
    )
    # Compete with a newer confirmed task result, then remove it at task closure.
    decision = replace(rule, kind="decision")
    try:
        book.promote(
            topic, replace(decision, claim="proposal"), scope, audience=["ben"], approved=False
        )
    except ValueError:
        rejected = book.lookup(topic, "ben", scope) is None
    else:
        rejected = False
    book.promote(topic, decision, scope, audience=["ann", "ben"], approved=True)
    durable = book.lookup(topic, "ben", scope)
    expected = review.Advice(decision, [sources["guide"]])
    finished = "Attempt 2 finished"
    writer.write("task", {"upserts": [dict(id="finished", text=finished, readers=TEAM)]})
    project = quality.Scope("team", "repo", frozenset(TEAM))
    query = quality.Context(project, "batch", "size", REV, "capacity", "")
    choices = [quality.Advice(query, (("finished", finished),), 0, 2, reviewed=True)]
    if durable == expected:
        root = durable.review.evidence_refs[0]["root_id"]
        choices.append(quality.Advice(query, ((root, durable.passages[0]),), 1, 1, reviewed=True))
    ranked = quality.Replay(project, ben, "task").rank(query, choices, "next", 3)
    task(
        rows,
        "decision",
        rejected=rejected,
        confirmed=durable == expected,
        ranked=[r.evidence_ids for r in ranked.suggestions] == [("guide",), ("finished",)],
    )
    writer.write("task", {"deletes": ["finished"]})
    retained = book.lookup(topic, "ben", scope)
    writer.write("task", {"patches": [dict(id="guide", readers=["usr:admin", "usr:ann"])]})
    task(
        rows,
        "review",
        pending=pending == {},
        verified=bool(supports) and supports[0].evidence == review.Advice(rule, [sources["guide"]]),
        revoked=journal.view(topic, "ben", current=scope) == {},
    )
    task(
        rows,
        "knowledge",
        retained=retained == expected,
        revoked=book.lookup(topic, "ben", scope) is None,
        allowed=book.lookup(topic, "ann", scope) == expected,
    )
    contrary = claim("counter")
    other = journal.submit(
        topic, "ben", "counter", contrary, ["ann"], 90, 200, relation="contradiction", target=key
    )
    journal.review(topic, *other, "confirm", current=scope)
    pair = journal.view(topic, "ann")
    task(
        rows,
        "contradiction",
        separate=key != other[0] and set(pair) == {key, other[0]},
        visible=all(
            k in pair
            and pair[k].uncertain
            and [s.evidence for s in pair[k].supports]
            == [review.Advice(expected, [expected.reason])]
            for k, expected in ((key, rule), (other[0], contrary))
        ),
        related=other[0] in pair and pair[other[0]].related == {key: "contradiction"},
        withheld=journal.view(topic, "ann", current=scope) == {},
    )

    rebased = book.lookup(topic, "ann", replace(scope, revision="b" * 40))
    renamed = book.lookup(topic, "ann", replace(scope, paths=["b.py"]))
    writer.write(
        "task", {"upserts": [dict(id="guide", text="Reverted", readers=["usr:admin", "usr:ann"])]}
    )
    task(
        rows,
        "revalidation",
        current=durable == expected,
        rebased=rebased is None,
        renamed=renamed is None,
        reverted=book.lookup(topic, "ann", scope) is None,
    )


def extraction(rows, writer, readers):
    namespace = "lessons"
    trials = tuple(lessons.Trial(namespace, writer, readers, job) for job in lessons.FROZEN_JOBS)
    docs = []
    for trial in trials:
        job = trial.job
        grants = ["usr:admin", *("usr:" + name for name in job.readers)]
        docs.append(dict(id=job.ref, text=job.source, readers=grants))
        if job.batch:
            docs.append(dict(id=job.task, text=job.event, readers=grants))
    writer.write(namespace, dict(settings=dict(write_api=dict(open=False)), upserts=docs))

    now = lessons.START
    first = trials[0]
    model = lessons.LocalModel(
        lambda *_: "Clearing the cache made batch 8 pass.", ("check_event", "source"), "none", 1, 1
    )
    try:
        replace(first).extract(first.job.revision, now, enabled=True, approved=True, model=model)
    except ValueError as exc:
        rejected = (
            str(exc) == "Unsupported statement"
            and not writer.fetch(
                namespace, dict(source_id="_api", root_id=first.key, consistency="strong")
            )["documents"]
        )
    else:
        rejected = False

    verified = []
    for trial in trials:
        job = trial.job
        if not job.batch:
            continue
        lesson = trial.extract(job.revision, now, enabled=True, approved=True)
        trial.review(["ann"], lesson, job.revision, now)
        verified.append(
            lesson.statement == f"Batch {job.batch} failed at this revision."
            and trial.lookup("ann", job.revision, now) == lesson
        )
    private = first.lookup("ben", first.job.revision, now) is None
    result = lessons.compare(trials, now)
    task(
        rows,
        "extraction",
        rejected=rejected,
        verified=verified == [True] * 4,
        private=private and not result.private_leak,
        cost=result.delta("S+E").cost == 24 and not result.rollout,
        scores={
            arm: (s.sessions, s.accepted, s.correct_first, s.rework, s.timeouts)
            for arm, s in result.scores.items()
        }
        == {
            "S": (14, 12, 8, 4, 2),
            "S+E": (14, 12, 10, 2, 2),
            "S+L": (14, 12, 10, 2, 2),
            "S+E+L": (14, 12, 10, 2, 2),
        },
    )


def candidates(rows, work, writer, readers):
    job = lessons.JOBS[0]
    failure = json.loads(job.event)
    retry = dict(failure, attempt=2, status="finished", check_id="batch/4")
    evidence = {job.ref: job.source, job.task: job.event, job.task + "/retry": json.dumps(retry)}
    writer.write(
        "candidates",
        dict(
            settings=dict(write_api=dict(open=False)),
            upserts=[dict(id=k, text=v, readers=TEAM) for k, v in evidence.items()],
        ),
    )
    scope = memory.Job(
        "demo",
        job.repo,
        job.branch,
        job.revision,
        job.task,
        failure["run"],
        "ann",
        lessons.EXPIRY,
        ("ben",),
    )
    export = auto.Export(scope, "Codex", job.task, job.ref, 1, False, approved=True)
    current = export
    runner = auto.Runner(
        work / "candidates",
        "candidates",
        readers,
        scope,
        export.agent,
        lambda _: current,
        clock=lambda: lessons.START,
    )
    disabled = not runner.capture()
    runner.enabled = True
    current = replace(export, flaky=True)
    quarantined = not runner.capture() and runner.recall("ann", "startup") is None
    current = replace(export, approved=False)
    unapproved = not runner.capture()
    current = export
    captured = runner.capture()
    candidate = runner.recall("ann", "startup")
    policy = "reviewed_durable_lesson"
    private = (
        runner.recall("ben", "startup") is None
        and not runner.share("ben", candidate, policy)
        and runner.recall("ben", "startup", policy) is None
    )
    common = dict(
        opt_in=disabled,
        quarantined=quarantined and unapproved,
        private=private,
        scoped=captured
        and candidate is not None
        and candidate.failed_approach.condition == "Only while MAX_BATCH = 4 at this revision."
        and candidate.failed_approach.revision == job.revision
        and candidate.failed_approach.path == "src/košík.py"
        and candidate.failed_approach.repo == job.repo,
    )
    task(
        rows,
        "convention-learning",
        **common,
        pattern=candidate is not None
        and candidate.pattern == "Batch sizes above 4 exceed MAX_BATCH."
        and runner.recall("ann", "symbol:MAX_BATCH") == candidate,
    )
    task(
        rows,
        "pitfall-learning",
        **common,
        counterexample=candidate is not None
        and candidate.failed_approach.statement
        == "Batch 8 failed and exceeded the declared limit of 4."
        and candidate.uncertainty == "One retry. No inference about cause or other batch sizes."
        and runner.recall("ann", "error:batch/8") == candidate
        and runner.recall("ben", "error:batch/8") is None,
    )
    task(
        rows,
        "decision-learning",
        **common,
        decision=candidate is not None
        and candidate.decision == "Retry at the declared limit of 4."
        and candidate.verified_fix == "Batch 4 passed on attempt 2.",
        reviewed=candidate is not None
        and runner.share("ben", candidate, policy, approved=True)
        and runner.recall("ben", "startup", policy) == candidate,
    )


def handoffs(rows, admin, job):
    # The runner binds opaque notifications to the original assignment.
    key, other, done, new, side = (c * 32 for c in "abcde")
    jobs = {
        key: job,
        other: replace(job, readers=("operator",)),
        done: replace(job, task="done"),
        new: job,
        side: replace(job, readers=("operator",)),
    }
    closed = set()
    admin.memory.current = lambda j: j in jobs.values() and j.task not in closed
    inbox: dict[str, list[str]] = {"ben": [], "operator": []}
    delivery = handoff.Handoff(admin.memory, None, lambda *_: False, lambda who: inbox[who].append)
    note = dict(text="Retry 8", reason="check", evidence_refs=["code"])
    edit = dict(text="Retry 4", reason="limit")

    def run(k, actor, *args, body=None):
        return delivery.run(jobs[k], actor, k, list(args), StringIO(json.dumps(body)))

    def send(k):
        return run(k, "ann", "send", jobs[k].readers[0], body=note)

    def pull():
        pending = inbox["ben"].copy()
        inbox["ben"].clear()
        return [r for k in pending if (r := run(k, "ben", "recall")) != memory.DENIED]

    def history(k, token="worker"):
        return admin.run(token, jobs[k], dict(op="export", id=k))

    send(key)
    send(other)
    task(
        rows,
        "inbox",
        addressed=inbox == {"ben": [key], "operator": [other]},
        hidden=run(other, "ben", "recall") == memory.DENIED,
    )
    send(key)
    picked = pull()
    receipt = dict(id=key, version=1, status="received")
    task(
        rows,
        "pull",
        once=picked == [dict(receipt, text=note["text"], reason=note["reason"])],
        acknowledged=send(key) == receipt and pull() == [],
    )
    first = history(key)
    run(key, "ann", "replace", "1", body=edit)
    updated = pull()
    second = history(key)

    # Handoff recalls the latest edit. Resolve a pinned link through the authorized chain.
    def open_link(version):
        if run(key, "ben", "recall").get("status") != "received":
            return None
        return next((r for r in history(key).get("history", []) if r["version"] == version), None)

    task(
        rows,
        "handoff-link",
        old=first.get("text") == note["text"] and open_link(1) == first["history"][0],
        current=updated == [dict(receipt, version=2, **edit)]
        and second.get("text") == edit["text"]
        and open_link(2) == second["history"][-1],
    )
    withdrawn = run(key, "ann", "withdraw", "2")
    task(
        rows,
        "restore",
        withdrawn=withdrawn == dict(id=key, version=2, status="withdrawn"),
        closed=send(key) == memory.DENIED and run(key, "ben", "recall") == memory.DENIED,
        pinned=open_link(1) is None and open_link(2) is None and history(key) == memory.DENIED,
    )

    pending = send(done)
    closed.add("done")
    send(side)
    send(new)
    changes = pull()
    task(
        rows,
        "inbox-history",
        completed=pending.get("status") == "pending"
        and run(done, "ben", "recall") == memory.DENIED
        and history(done) == memory.DENIED,
        separated=history(other) == memory.DENIED
        and history(other, "ops").get("text") == note["text"]
        and history(new).get("text") == note["text"]
        and history(new, "ops") == memory.DENIED,
    )
    task(
        rows,
        "updates",
        incremental=changes == [dict(receipt, id=new, text=note["text"], reason=note["reason"])],
        isolated=inbox["operator"] == [other, side] and pull() == [],
    )


def lifecycle(rows, work, writer, ann, ben):
    now = 100
    job = memory.Job("team", "repo", "main", REV, "batch", "change", "ann", 200, ("ben",))
    extended = replace(job, expires_at=400)
    removal = replace(job, assignment="removal", readers=("operator",))

    def granted(current, actor, ref):
        return bool(
            {"ann": ann, "ben": ben, "operator": writer}[actor].fetch(
                "task", dict(source_id="_api", root_id=ref, consistency="strong")
            )["documents"]
        )

    state = memory.TaskMemory(
        writer,
        "task-memory-demo",
        "usr:admin",
        work / "ledger",
        lambda j: j in (job, removal, extended),
        granted,
        lambda: now,
    )
    cache = work / "cache"
    cache.mkdir()

    def copies(key, purge):
        path = cache / key
        if purge:
            path.unlink(missing_ok=True)
        return int(path.exists())

    def restart():
        return memory.Admin(
            replace(state),
            ("team", "repo"),
            {"owner": "ann", "ops": "operator", "worker": "ben"}.get,
            lambda a: a == "ann",
            {"caches": memory.Store(copies)},
        )

    admin = restart()
    admin.setup()
    activity = import_module("shared_activity").Activity(state, work, job, enabled=True)
    activity.publish(
        1, now, role="worker", paths=("code",), blocking_question="Retry?", next_known_step="Check"
    )
    other = replace(job, assignment="next", author="ben", task="other")
    overlap = activity.hint("ben", other, paths=("code",))
    unrelated = activity.hint("ben", other, paths=("other",))
    task(
        rows,
        "passive-overlap",
        shared=overlap.get("shared_paths") == ["code"],
        hidden=unrelated == {"status": "unknown", "advisory_only": True},
    )
    task(
        rows,
        "unanswered-question",
        question=overlap.get("blocking_question") == "Retry?",
        pending=overlap.get("pending_answer"),
        hidden="Retry?" not in str(unrelated),
    )
    active = state._fetch(job.assignment)
    activity.withdraw()

    def save(key, assignment=job):
        return admin.run(
            "owner",
            assignment,
            dict(op="remember", id=key, text="old", reason="retry", evidence_refs=["code"]),
        )

    denied_pause = admin.control("owner", "pause", "project")
    pause = admin.control("ops", "pause", "project")
    denied_resume = admin.control("owner", "resume", "project")
    paused = save("note")
    resume = admin.control("ops", "resume", "project")
    first = save("note")
    task(rows, "disable", paused=paused == memory.DENIED, resumed=first.get("version") == 1)
    cursor = admin.runner.save_page(job, "ben", "note")
    corrected = admin.run(
        "owner", job, dict(op="correct", id="note", version=1, text="new", reason="check")
    )
    task(
        rows,
        "correction",
        corrected=corrected.get("text") == "new"
        and admin.run("owner", job, dict(op="recall", id="note")) == corrected,
        stale=bool(cursor) and admin.runner.brief(job, "ben", cursor) == memory.DENIED,
    )
    deleted = save("delete", removal)
    inspect = dict(op="inspect", id="delete")
    denied_delete = admin.control("owner", "delete", "record", "delete")
    denied_inspect = admin.run("worker", removal, inspect)
    inspected = admin.run("ops", removal, inspect)
    derived = cache / "delete"
    derived.write_text(deleted["text"])
    receipt = admin.control("ops", "delete", "record", "delete")
    denied = admin.run("owner", removal, dict(op="recall", id="delete")) == memory.DENIED
    before = admin.audit("ops")["delete"]["stores"]
    task(
        rows,
        "admin",
        denied=all(
            r == memory.DENIED
            for r in (
                denied_pause,
                denied_resume,
                denied_delete,
                denied_inspect,
                admin.audit("owner"),
            )
        ),
        inspected=inspected.get("history") == [deleted],
        pause=pause == {"requested": "pause", "confirmed": True} and paused == memory.DENIED,
        resume=resume == {"requested": "resume", "confirmed": True} and first.get("version") == 1,
        delete=receipt == {"requested": "delete", "confirmed": True} and denied,
    )
    audit = admin.audit("ops", retry=True)["delete"]["stores"]
    purged = state._fetch("delete") is None
    task(
        rows,
        "purge",
        present=before["active"]["copies"] == before["caches"]["copies"] == 1,
        primary=purged,
        derived=not derived.exists(),
        confirmed=all(
            audit[k]["copies"] == 0 and audit[k]["outcome"] == "purged"
            for k in ("active", "history", "caches")
        ),
    )
    expiring = save("expire")
    backup = [
        dict(id=r["id"], version=r["version"], readers=["usr:admin"], text=json.dumps(r))
        for r in (corrected, expiring, active, deleted)
    ]
    after = admin.run("owner", job, dict(op="withdraw", id="note", version=2))

    def closed(key):
        assignment = removal if key == "delete" else job
        return admin.run("owner", assignment, dict(op="recall", id=key)) == memory.DENIED

    task(
        rows,
        "withdrawal",
        receipt=after == {"status": "withdrawn", "id": "note"},
        closed=closed("note"),
    )
    now = 201
    expired = closed("expire")
    removed = state._fetch("expire") is None
    # Restore the retired rows over HTTP, keeping the tombstone ledger outside the backup.
    live = save("live", extended)
    request = dict(op="recall", id="live")
    admin.runner.begin_restore([live])
    writer.write(state.namespace, {"upserts": backup})
    restored = all(state._fetch(k) for k in ("note", "expire", "delete"))
    admin = restart()
    retired = closed("expire") and closed("note")
    gated = admin.run("owner", extended, request) == memory.DENIED
    admin.runner.purge_restored()
    hidden = closed("expire") and state._fetch("expire") is None
    task(rows, "expiry", expired=expired, restored=restored and retired, hidden=hidden)
    task(
        rows,
        "retention",
        live=expiring.get("expires_at") == 200,
        expired=expired and removed,
        gated=gated and live.get("version") == 1 and admin.run("owner", extended, request) == live,
        restarted=restored and retired and hidden,
        retired=save("expire", extended) == memory.DENIED,
    )
    task(
        rows,
        "deletion",
        requested=receipt == {"requested": "delete", "confirmed": True},
        denied=denied,
        purged=purged,
        restored=restored,
        hidden=all(closed(k) and state._fetch(k) is None for k in ("note", "delete")),
    )
    handoffs(rows, admin, extended)
    recover(rows, work, state, replace(extended, tenant="task", assignment="restart"), ann, ben)


def combined(rows, work, writer, ann, ben, url, key):
    root = recall.scope_id("repo", "batch", "capacity")
    notes = {
        "repo": "main",
        "batch": "check",
        "code": "# π\nsize = 4",
        "incident": "timeout",
        "lesson": "unapproved",
        "ForbiddenRepo": "ForbiddenContent",
        "rare": "use streaming",
        root: json.dumps(dict(revision=REV, fix="4", applies_when="capacity", next_check="batch")),
    }

    def record(k):
        readers = ["usr:ann"] if k == "ForbiddenRepo" else TEAM
        if k in ("code", "repo"):
            readers = [*TEAM, "usr:admin"]
        return dict(
            id=k,
            text=notes[k],
            project="repo",
            task_key="batch",
            active=k in ("code", "incident"),
            kind=k,
            rev_group="old" if k == "old" else REV,
            expires_at=int(time.time()) + 600,
            topic="",
            stance="",
            approved=False,
            readers=readers,
        )

    attributes = dict.fromkeys(("task_key", "kind", "rev_group", "topic", "stance"), "string")
    attributes.update(expires_at="int", active="bool", approved="bool")
    writer.write(
        "task",
        dict(
            settings=dict(write_api=dict(open=False), attributes=attributes),
            upserts=list(map(record, notes)),
        ),
    )
    feedback(rows, work, writer, ann, url, key, notes, root)
    writer.write("task", {"upserts": [record("old"), record("progress")]})
    lifecycle(rows, work, writer, ann, ben)
    review_findings(rows, work, writer, ann, ben)
    scope = refs.Scope("team", "repo", "batch", REV, 0, time.time() + 600)
    transfer = refs.Handoff(scope, {"task": 2}, assignment=lambda _: scope, live=None)
    incident = pin(ben, "incident").tokens[0]
    git = pin(ben, "code").tokens[0]
    before = transfer.read(ben, evidence_ref=incident)
    writer.write("task", dict(patches=[dict(id="incident", readers=["usr:ann"])]))
    task(
        rows,
        "access-only",
        visible=before == ("timeout",),
        denied=transfer.read(ben, evidence_ref=incident) == (),
        unchanged=transfer.read(ben, evidence_ref=git) == (notes["code"],),
    )

    # Exhaust the local source allowance before requesting the combined brief.
    source = load.Source()
    exhaust(source)
    try:
        source.sync("cold_import")
        quota = ()
    except RuntimeError as error:
        if str(error) != "REST allowance exhausted":
            raise
        quota = None
    request = context.Request("batch", "repo", "main", REV, stage="manual")

    def answer(client, limit=4096, token=None, hidden=("ForbiddenRepo",)):
        def select(selection, _):
            selection.pin(refs.Location.decode(incident))

        groups = context.Scope(
            frozenset({REV}),
            {"task": ("code", "progress", "old", "lesson", *hidden), "quota": quota},
        )
        runner = context.Run(
            client,
            "task",
            lambda _: groups,
            lambda c, r, h: h["content"] == notes[h["root_id"]],
            select=select,
        )
        raw = runner.read(request, limit, evidence_ref=token)
        if len(raw) > limit:
            raise ValueError("answer exceeds budget")
        return json.loads(raw)

    initial = answer(ann)
    writer.write("task", dict(deletes=["incident"]))
    result = answer(ben)
    clipped = answer(ben, 128)
    items = result["items"]
    task(
        rows,
        "combined-answer",
        before=any(
            i["evidence_ref"] == incident and i["text"] == "timeout" for i in initial["items"]
        ),
        deleted=not answer(ann, token=incident)["items"],
        partial=result["status"] == "partial" and result["gaps"] == ["quota", "stale"],
        precision=[i["text"] for i in items] == [notes["code"], "attempt 2: finished"],
        progress=notes["old"] == "attempt 1: failed" and notes["old"] not in str(result),
        references=[i["evidence_ref"] for i in items] == [git, pin(ben, "progress").tokens[0]]
        and all(answer(ben, token=i["evidence_ref"])["items"] == [i] for i in items),
        budget=clipped.get("more") and clipped["status"] == "partial",
        denied=result == answer(ben, hidden=())
        and "Forbidden" not in str(result)
        and not answer(ben, token=pin(ann, "ForbiddenRepo").tokens[0])["items"],
    )


def exhaust(source):
    for _ in range(20):
        source.sync("idle_sync")


def native_exhausted():
    # Native prefetch uses one permission check and one page per distinct principal.
    source = load.Source()
    scopes = list(range(30))
    source.grants.update({i: ["all"] for i in scopes})
    try:
        dict(source.native_pages("cold_import", scopes))
    except RuntimeError as error:
        return str(error) == "REST allowance exhausted" and source.rest.total() == 40
    return False


async def quota(local):
    scopes = [i % load.HUMAN for i in range(30)] + [load.HUMAN]
    report = await load.Run("fyrr", scopes, local).measure()
    phases = report["phases"]
    update = phases["content_updates"]

    empty = load.Run("fyrr", scopes, local)
    exhaust(empty.source)
    stopped = False
    # Rejected attempts do not increment the REST counter. Count them separately.
    with patch.object(empty.source, "sync", wraps=empty.source.sync) as sync:
        try:
            await empty.wave("cold_import")
        except* RuntimeError as errors:
            # TaskGroup can repeat the shared publication error for every caller.
            stopped = not errors.subgroup(
                lambda e: isinstance(e, RuntimeError) and str(e) != "REST allowance exhausted"
            )
    return dict(
        quality=report["quality"] and all(p["forbidden"] == 0 for p in phases.values()),
        revoked=update["misses"] == 6 and report["accepted"] == 174,
        bulk=report["source_requests"] == 8 and report["repeated_source"] == 6,
        coalesced=report["http_reader_calls"] == 18 and local.statuses.count(200) == 18,
        backoff=update["retry_wait_s"] >= 2
        and update["human_during_backoff"]
        and update["progress"] > 0,
        storage=report["object_store_requests"] > 0,
        exhausted=stopped
        and sync.call_count == 1
        and empty.source.rest.total() == 40
        and not empty.costs["http_reader_calls"],
        native_exhausted=native_exhausted(),
    )


def reader_writes(counts):
    return sum(n for method, n in counts.items() if method not in ("GET", "HEAD", "LIST"))


def check_quota(rows, work, binary, reader):
    with ExitStack() as stack:
        local = load.Local(work, stack, binary, reader)
        try:
            checks = asyncio.run(quota(local))
        except* RuntimeError as errors:
            if 429 not in local.statuses and not errors.subgroup(
                lambda e: str(e) == "forbidden evidence"
            ):
                raise
            checks = dict(quality=False)
    # The load replay consumes both logs per wave. Count only the reader here.
    counts = protocol.Diagnostics(local.reader_log.path).take()
    task(
        rows,
        "quota",
        **checks,
        read_only=bool(counts) and not reader_writes(counts),
        admitted=429 not in local.statuses,
    )
    return counts, local.statuses


def readers(binary):
    try:
        second = RETRIEVAL["reader_override"](binary)
    except ValueError as error:
        raise SystemExit(str(error)) from error
    if second is None:
        return [binary]
    if not os.access(second, os.X_OK):
        raise SystemExit("FYRR_READER_BIN is not executable")
    return [binary, second]


def replay(binary, reader, work, rows, files, docs, queries):
    accounts = {"admin": ["read", "write", "admin"], "ann": ["read"], "ben": ["read"]}
    base, env, w, r = RETRIEVAL["configure"](binary, work, accounts=accounts)
    with (work / "fyrr.toml").open("a") as config:
        print("[writer.serve]\nmaintenance = false", file=config)
    log = protocol.Diagnostics(work / "reader.jsonl")
    keys = {u: env["EVAL_" + u.upper()] for u in RETRIEVAL["READERS"]}
    url = "http://" + r
    # Include internal clients opened by error_recall. Evaluation rejects non-200s itself.
    statuses: Counter[int] = Counter()
    send = httpx.HTTPTransport.handle_request

    def observe(transport, request):
        response = send(transport, request)
        statuses[response.status_code] += 1
        return response

    started = time.monotonic()
    with RETRIEVAL["serve"](base, env, "writer", w) as service:
        response = RETRIEVAL["post"](
            service,
            env["EVAL_ADMIN"],
            "documents",
            upserts=list(docs.values()),
            settings=dict(
                embedding=dict(model="fixture", dimensions=RETRIEVAL["DIM"]),
                attributes=dict(section="string", title="string"),
            ),
        )
        if response["upserted"] != len(docs):
            raise RuntimeError("incomplete publication")
        with (
            RETRIEVAL["serve"](
                [reader, *base[1:]],
                dict(env, FYRR_OBJECT_STORE_DIAGNOSTICS=str(log.path)),
                "reader",
                r,
            ) as server,
            patch.object(httpx.HTTPTransport, "handle_request", observe),
            Client(url, "http://" + w, api_key=env["EVAL_ADMIN"], max_retries=0) as writer,
            Client(url, api_key=keys["ann"], max_retries=0) as ann,
            Client(url, api_key=keys["ben"], max_retries=0) as ben,
        ):
            ev = RETRIEVAL["Evaluation"](server, keys, docs)
            ready = time.monotonic()
            for path, query in queries.items():
                found = []
                for user in RETRIEVAL["READERS"]:
                    hits, _ = ev.query(
                        user,
                        path,
                        query=query,
                        retrieval="lexical",
                        limit=2,
                        text_hits=2,
                        excerpt_chars=512,
                    )
                    if len(hits) == 1 and query in ev.passage(user, hits[0]):
                        found.append(user)
                rows[f"fyrr/{path}/text"] = check(
                    2235, "Missing literal or invalid window", RETRIEVAL["READERS"], found
                )
            allowed = ev.read("ann", "query", query="ForbiddenContent", retrieval="lexical")
            rows["fyrr/private/positive"] = check(
                2228,
                "Private control absent",
                ["ForbiddenRepo"],
                [h["root_id"] for h in allowed["hits"]],
            )
            rows["fyrr/private/denied"] = denied(
                ev.read("ben", "query", query="ForbiddenContent", retrieval="lexical"),
                ev.read("ben", "fetch", source_id="_api", root_id="ForbiddenRepo"),
            )
            override_http = revisions(rows, files, docs, queries, work, writer, ann, ben, statuses)
            symbol_checks(rows, writer, ann, ben)
            history_checks(rows, writer, ann, ben)
            combined(rows, work, writer, ann, ben, url, keys["ann"])
            citations(rows, writer, ann, reader, url, keys["ann"])
            impact_checks(rows, writer, server, reader, url, keys["ann"])
            workers = {"ann": ann, "ben": ben}
            extraction(rows, writer, workers)
            candidates(rows, work, writer, workers)
            done = time.monotonic()
    counts = log.take()
    measured = bool(counts and statuses[200])
    directory = work / "quota"
    directory.mkdir()
    quota_counts, quota_statuses = check_quota(rows, directory, binary, reader)
    counts.update(quota_counts)
    statuses.update(quota_statuses)
    writes = reader_writes(counts)
    valid = bool(measured and quota_counts and not writes and not statuses[429])
    return dict(
        binary=subprocess.check_output([reader, "--version"], text=True).strip(),
        storage=counts,
        ts_override_fixture_http=override_http,
        reader_writes=writes,
        valid=valid,
        http_429=statuses[429],
        http_errors={code: n for code, n in statuses.items() if code >= 400},
        index=ready - started,
        read=done - ready,
    )


def run(binary, download=False):
    binary = binary.resolve()
    builds = readers(binary)
    started = time.monotonic()
    rows = task_rows()
    files, docs, queries = {}, {}, {}
    for path, row, text, query in fixtures(download):
        rows.update(language_rows(path, row))
        selected = tree.eligible(path, prose=True, code=True, code_paths=("*",))
        files[path] = dict(
            language=row["language"],
            compiler=row["compiler"],
            eligible=1,
            selected=int(selected),
            skipped=int(not selected),
            skip_reason=None if selected else "GitHub path filter",
            legacy_selected=int(tree.eligible(path, prose=True, code=True)),
            partial=None,
            fallback=None,
            failed=None,
            span_accuracy=None,
            incorrect_exact_edges=None,
            freshness=None,
        )
        rows[f"fyrr/{path}/discovery"] = check(
            2235, f"Skip {path}", [path], [path] if selected else []
        )
        if text is None:
            continue
        info: dict = {}
        sections = extract(path, text.encode(), info)
        status = info["extraction_status"]
        files[path].update(
            partial=int(status == "partial"),
            failed=int(
                status == "text_fallback"
                and path != "query.sh"
                and (path in SIGNATURES or info["reason"] != "unsupported_grammar")
            ),
            fallback=int(status == "text_fallback"),
            reason=info.get("reason"),
            extraction=status,
            grammar=info["language"],
        )
        if "".join(s.text for s in sections) != text:
            raise ValueError(f"{path}: extraction changed source")
        if path in SIGNATURES:
            result = syntax(path, text.encode(), info)
            rows[f"fyrr/{path}/syntax"] = result
            files[path]["span_accuracy"] = result["metrics"]["span_accuracy"]
        queries[path] = query
        docs[path] = dict(id=path, text=text, section=path, readers=["usr:ann", "usr:ben"])
    docs["ForbiddenRepo"] = dict(
        id="ForbiddenRepo",
        text="Needle ForbiddenContent",
        section="private",
        title="ForbiddenTitle",
        readers=["usr:ann"],
    )
    for doc in docs.values():
        doc["vector"] = RETRIEVAL["axis"](0)
    setup = time.monotonic()
    for path, query in queries.items():
        text = docs[path]["text"]
        match = subprocess.run(
            ["rg", "--no-config", "-nF", query],
            input=text.encode(),
            capture_output=True,
            check=False,
        )
        if match.returncode not in (0, 1):
            match.check_returncode()
        found = [int(match.stdout.split(b":", 1)[0])] if match.stdout else []
        expected = next(i for i, line in enumerate(text.splitlines(), 1) if query in line)
        rows[f"native/{path}/text"] = check(2235, "Wrong first literal line", [expected], found)
    rows.update(controls(*notebook_control(docs[NOTEBOOK]["text"])))
    indexed = time.monotonic()
    runs = []
    baseline = rows
    # Compare complete reports so a passing second reader cannot mask a first-reader miss.
    for reader in builds:
        current = deepcopy(baseline)
        with tempfile.TemporaryDirectory() as work:
            runs.append(replay(binary, reader, Path(work), current, files, docs, queries))
        verdict = release(current)
        runs[-1]["release"] = verdict if runs[-1]["valid"] else "blocked"
        if rows is baseline:
            rows = current
        else:
            for key, row in current.items():
                if row != rows[key]:
                    rows[key].update(status="failed", reader_only=row)

    for path in queries:
        files[path]["freshness"] = rows[f"fyrr/{path}/freshness"]["status"]
    with binary.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    verdict = release(rows)
    if any(f["failed"] for f in files.values()) or not all(r["valid"] for r in runs):
        verdict = "blocked"
    return dict(
        release=verdict,
        files=files,
        readers=runs,
        rows=rows,
        seconds=dict(setup=setup - started, native=indexed - setup),
        bytes=sum(len(d["text"].encode()) for d in docs.values()),
        ongoing_cost=None,
        python=sys.version.split()[0],
        native=subprocess.check_output(["rg", "--version"], text=True).splitlines()[0],
        binary_sha256=digest,
        binary=subprocess.check_output([binary, "--version"], text=True).strip(),
    )


def release(rows):
    # Pin the complete inventory independently of the observations, including open rows.
    digest = hashlib.sha256("\n".join(sorted(rows)).encode()).hexdigest()
    if digest != "3037e0553c9ee15e2865e670fd75f4d68e5b8ed97943a341f15759b76a9948f8":
        raise ValueError("Frozen matrix changed or missing row")
    if any(row["status"] == "failed" for row in rows.values()):
        return "blocked"
    if any(row["status"] != "passed" for row in rows.values()):
        return "open"
    return "passed"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--held-out", action="store_true", help="Download the pinned public files")
    args = parser.parse_args()
    report = run(args.binary, args.held_out)
    print(json.dumps(report, sort_keys=True))
    sys.exit({"passed": 0, "blocked": 1, "open": 2}[report["release"]])
