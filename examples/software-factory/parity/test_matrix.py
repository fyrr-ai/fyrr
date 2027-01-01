import os
from dataclasses import replace
from pathlib import Path

import pytest
import run_matrix as matrix


@pytest.fixture(scope="module")
def rows():
    binary = Path(os.environ["FYRR_BINARY"])
    report = matrix.run(binary)
    assert report["release"] == "open"
    assert len(report["rows"]) == 3448
    parsed = {p for p, f in report["files"].items() if f.get("extraction") == "parsed"}
    assert parsed == {*matrix.SIGNATURES, "templates/job.yaml"}
    expected = {"C++": "cpp", "C#": "csharp", "PythonSQL": "python", "ShellSQL": "shell"}
    expected.update(
        {
            "Terraform": "hcl",
            "Docker": "dockerfile",
            "CI": "yaml",
            "Kubernetes": "yaml",
            "Helm": "yaml",
        }
    )
    for path in parsed:
        file = report["files"][path]
        grammar = expected.get(file["language"], file["language"].lower())
        assert file["grammar"] == ("ipynb" if path == "a.ipynb" else grammar)
    for path, file in report["files"].items():
        assert file["freshness"] == ("passed" if file.get("extraction") else None), path
        if file.get("extraction") and path not in parsed:
            assert (file["extraction"], file["reason"]) == ("text_fallback", "unsupported_grammar")
    versions = [run["binary"] for run in report["readers"]]
    assert versions[0].endswith("(full build)")
    if len(matrix.readers(binary)) == 2:
        assert versions[1].endswith("(reader-only build)")
    for run in report["readers"]:
        assert run["ts_override_fixture_http"] == 12
        assert run["storage"] and run["http_429"] == run["reader_writes"] == 0
    return report["rows"]


def test_reader(rows):
    original = {"a.rs", "a.py", "a.pyi", "py-script", "a.ts", "a.tsx"}
    added = {"a.js", "a.mjs", "a.cjs", "a.jsx", "a.go", "A.java", "A.cs", "A.kt", "A.kts", "a.php"}
    added.update(
        {
            "a.pyw",
            "a.ipynb",
            "a.vue",
            "a.svelte",
            "a.astro",
            "a.sql",
            "query.py",
            "query.sh",
            "a.md",
            ".github/workflows/job.yml",
            "deploy.yaml",
            "a.tf",
            "a.tfvars",
            "a.hcl",
            "Makefile",
            "Dockerfile",
        }
    )
    resolved = {"a.rs", "a.py", "a.ts", "a.tsx", "a.js", "a.jsx", "a.c", "a.cpp", "a.go"}
    resolved.update({"A.java", "A.cs", "A.kt", "A.scala", "a.swift", "a.php", "a.lua"})
    for path, row, source, _ in matrix.fixtures(False):
        if row["language"] in {"C", "C++", "Scala", "Swift", "Ruby", "Lua", "Shell"}:
            added.add(path)
        assert rows[f"fyrr/{path}/discovery"]["status"] == "passed"
        freshness = "passed" if source is not None else "untested"
        assert rows[f"fyrr/{path}/freshness"]["status"] == freshness, path
        for arm in ("native", "Loom"):
            assert rows[f"{arm}/{path}/freshness"]["status"] == "untested"
        if "include" in row["edges"].split():
            for arm in ("native", "Loom", "fyrr"):
                status = "passed" if (arm, path) == ("fyrr", "a.c") else "untested"
                assert rows[f"{arm}/{path}/include"]["status"] == status
        if row["language"] == "C++":
            for arm in ("native", "Loom", "fyrr"):
                cpp_status = "passed" if (arm, path) == ("fyrr", "a.cpp") else "untested"
                for kind in ("inherit", "override"):
                    assert rows[f"{arm}/{path}/{kind}"]["status"] == cpp_status
        for capability, paths in (
            ("syntax", original | added),
            ("resolved", resolved),
        ):
            assert (rows[f"fyrr/{path}/{capability}"]["status"] == "passed") == (path in paths)
        if "call" in row["edges"].split():
            assert (rows[f"fyrr/{path}/call"]["status"] == "passed") == (
                path in resolved | {"a.rb", "a.sh"}
            )
        if source is not None:
            for arm in ("native", "fyrr"):
                assert rows[f"{arm}/{path}/text"]["status"] == "passed", path
    for key, source, confirmed, sites in (
        ("a.c", "meter.c", 1, 2),
        ("a.cpp", "orders.cpp", 2, 5),
        ("a.go", "client.go", 3, 4),
        ("a.js", "worker.js", 1, 2),
        ("a.jsx", "panel.jsx", 1, 2),
    ):
        metrics = rows[f"fyrr/{key}/resolved"]["metrics"]
        assert metrics["source"] == source
        assert metrics["coverage"] == (confirmed, sites)
        references = 8 if key == "a.go" else 1
        assert metrics["precision"] == metrics["recall"] == [confirmed + references] * 2
        assert metrics["incorrect_exact_edges"] == 0
    include = rows["fyrr/a.c/include"]["metrics"]
    assert include["precision"] == include["recall"] == [1, 1]
    assert include["incorrect_exact_edges"] == 0
    for capability in ("use", "impl"):
        assert rows[f"fyrr/a.rs/{capability}"]["status"] == "passed"
        for arm in ("native", "Loom"):
            assert rows[f"{arm}/a.rs/{capability}"]["status"] == "untested"
    for path in ("a.py", "a.ts", "a.tsx", "a.js", "a.jsx"):
        assert rows[f"fyrr/{path}/import"]["status"] == "passed", path
        for arm in ("native", "Loom"):
            assert rows[f"{arm}/{path}/import"]["status"] == "untested"
    for path in ("a.py", "a.pyw", "a.ipynb"):
        for arm in ("native", "Loom", "fyrr"):
            status = "passed" if (arm, path) == ("fyrr", "a.py") else "untested"
            assert rows[f"{arm}/{path}/read"]["status"] == status
    imports = rows["fyrr/a.py/import"]["metrics"]
    assert imports["precision"] == imports["recall"] == [9, 9]
    assert imports["incorrect_exact_edges"] == 0
    for path in ("a.pyw", "a.pyi", "py-script", "a.ipynb"):
        assert rows[f"fyrr/{path}/import"]["status"] == "untested"
    for path in ("a.ts", "a.mts", "a.cts", "a.tsx", "a.js", "a.jsx"):
        for arm in ("native", "Loom", "fyrr"):
            status = "passed" if (arm, path) == ("fyrr", "a.ts") else "untested"
            assert rows[f"{arm}/{path}/inherit"]["status"] == status
            assert rows[f"{arm}/{path}/read"]["status"] == status
            assert rows[f"{arm}/{path}/override"]["status"] == status
    override = rows["fyrr/a.ts/override"]["metrics"]
    assert override["precision"] == override["recall"] == [2, 2]
    assert override["unknown"] == override["incorrect_exact_edges"] == 0
    reads = rows["fyrr/a.ts/read"]["metrics"]
    assert reads["precision"] == reads["recall"] == [5, 5]
    assert reads["unknown"] == reads["incorrect_exact_edges"] == 0
    for key in (
        "fyrr/a.go/embed",
        "fyrr/a.go/implement",
        "fyrr/a.py/inherit",
        "fyrr/a.py/override",
        "fyrr/private/positive",
        "fyrr/private/denied",
        "native/a.ipynb/syntax",
        "native/a.ipynb/reference-site",
    ):
        assert rows[key]["status"] == "passed"
    expected = [
        "ask",
        "verify_citations",
        "cursor",
        "turn",
        "compaction",
        "resume",
        "branch-primer",
        "brief-save",
        "brief-history",
        "concurrency",
        "impact",
        "edit_context",
        "tests_for",
        "coverage_claim",
        "caller-lessons",
        "linked-memory",
        "repos",
        "repo.add",
        "repo.remove",
        "repo.set_access",
        "index_status",
        "refresh",
        "reindex",
        "overlay",
        "shipping",
        "scip_status",
        "callers",
        "callees",
        "scip_ingest",
        "contract",
        "history",
        "symbol_history",
        "why",
        "catch_up",
        "backport_gap",
        "pr_check",
        "symbol",
        "read",
        "outline",
        "enclosing",
        "file_selection",
        "access-only",
        "scoped-recall",
        "follow-up",
        "after-error",
        "no-help",
        "feedback",
        "usefulness",
        "pruning",
        "consent",
        "capture",
        "sanitization",
        "interrupted-check",
        "recovery",
        "private-learning",
        "review",
        "deduplication",
        "contradiction",
        "admin",
        "retention",
        "purge",
        "disable",
        "withdrawal",
        "expiry",
        "deletion",
        "correction",
        "passive-overlap",
        "unanswered-question",
        "combined-answer",
        "decision",
        "knowledge",
        "revalidation",
        "extraction",
        "decision-learning",
        "convention-learning",
        "pitfall-learning",
        "handoff-link",
        "restore",
        "inbox",
        "pull",
        "inbox-history",
        "updates",
        "quota",
    ]
    assert {k for k, r in rows.items() if "/shared/" in k and r["status"] == "passed"} == {
        "fyrr/shared/" + task for task in expected
    }
    assert rows["fyrr/shared/why"]["metrics"]["moved"] is True
    assert rows["fyrr/shared/revalidation"]["metrics"]["renamed"] is True
    assert not any(
        r["status"] == "passed"
        for k, r in rows.items()
        if k.startswith(("Engram/", "Loom/")) or k.split("/")[1] in matrix.CLIENTS
    )
    for path in ("a.graphql", "a.proto", "templates/job.yaml", "CMakeLists.txt"):
        assert rows[f"fyrr/{path}/syntax"]["status"] == "untested"
    assert rows["Engram/Codex/startup"]["status"] == "untested"
    for arm in ("native", "fyrr", "Loom"):
        assert rows[f"{arm}/a.rst/syntax"]["status"] == "unavailable"
        assert rows[f"{arm}/a.rst/resolved"]["status"] == "untested"
        assert rows[f"{arm}/shared/history"]["owner"] == 2240
        assert rows[f"{arm}/shared/inbox-history"]["owner"] == 2227


def test_duplicate_task(tmp_path, monkeypatch):
    (tmp_path / "tasks.tsv").write_text(
        "owner\tscope\tcapabilities\tfailing_example\n"
        "2240\tcode\thistory\tWrong release\n"
        "2227\thandoff\thistory\tWrong recipient\n"
    )
    monkeypatch.setattr(matrix, "HERE", tmp_path)
    with pytest.raises(ValueError, match="Duplicate task: native/shared/history"):
        matrix.task_rows()


def test_python_reads(monkeypatch):
    init = matrix.graph.View.__init__
    project = matrix.PROJECT
    key = "fyrr/a.py/read"
    phases = []

    def read(source):
        if "bravo.py" in source:
            phases.append(source)
            if len(phases) == 2:
                if fault == "interrupted":
                    raise matrix.UnverifiedSource
                if fault == "partial":
                    return {"client.py": source["client.py"], "alpha.py": source["alpha.py"]}
                if fault == "reused":
                    return phases[0]
        return source

    def damage(view, indexes, heads, allowed, **kwargs):
        if project not in heads or heads[project].revision != "bravo":
            return init(view, indexes, heads, allowed, **kwargs)
        if fault in ("revision", "config", "dependencies"):
            heads = {project: replace(heads[project], **{fault: "old"})}
        init(view, indexes, heads, lambda p, path: path != fault and allowed(p, path))
        if fault in ("bravo.py", "client.py", "revision", "config", "dependencies"):
            return
        index = indexes[project]
        _, tokens = index.documents["client.py"]
        if isinstance(fault, tuple):
            token = next(o for o in tokens if o.span == fault)
            tokens[tokens.index(token)] = replace(token, reference_roles=12)
        elif fault == "ambiguous":
            owner = next(o for o in tokens if o.span == (70, 75))
            extra = replace(owner, span=(80, 81), symbol="overlap")
            tokens.append(extra)
            view.definitions[project, "client.py", extra.span] = extra
        elif fault == "clause":
            index.syntax["client.py"]._import_values[161, 167] = (18, 26)
        elif fault in ("call", "local", "previous", "duplicate", "drop"):
            span = {"call": (364, 372), "local": (232, 240)}.get(fault, (115, 123))
            edge = next(e for e in view.edges if e.use[2] == span)
            if fault == "duplicate":
                view.edges.append(edge)
            elif fault == "drop":
                view.edges.remove(edge)
            else:
                file = "alpha.py" if fault == "previous" else "bravo.py"
                kind = "confirmed_call" if fault == "call" else "reference"
                view.edges[view.edges.index(edge)] = replace(
                    edge, target=(project, file, (34, 42)), kind=kind
                )

    monkeypatch.setattr(matrix.graph.View, "__init__", damage)
    for fault in (
        None,
        "revision",
        "config",
        "dependencies",
        "bravo.py",
        "client.py",
        "partial",
        "interrupted",
        "reused",
        "ambiguous",
        "clause",
        "call",
        "local",
        "previous",
        "duplicate",
        "drop",
        (5, 10),
        (18, 26),
        (115, 123),
        (32, 37),
        (45, 63),
        (161, 167),
    ):
        phases.clear()
        changed = {key: matrix.check(2238, "Missing read")} | matrix.task_rows()
        matrix.references(changed, {k: {} for k in matrix.CALLS}, read)
        first, second = phases
        assert first["client.py"].replace(b"from alpha", b"from bravo") == second["client.py"]
        row = changed[key]
        if fault is None:
            assert row["status"] == "passed"
            assert row["metrics"]["precision"] == row["metrics"]["recall"] == [4, 4]
            assert row["metrics"]["unknown"] == row["metrics"]["incorrect_exact_edges"] == 0
        else:
            assert row["status"] == "failed", fault
            if fault in ("partial", "interrupted", "reused"):
                assert row["metrics"] == {"source_verified": False}
            if fault == "duplicate":
                assert row["metrics"]["precision"] == [4, 5]


def test_reader_paths(monkeypatch, tmp_path):
    full = tmp_path / "full/fyrr"
    sibling = tmp_path / "reader/fyrr"
    monkeypatch.delenv("FYRR_READER_BIN", raising=False)
    assert matrix.readers(full) == [full]
    sibling.parent.mkdir()
    sibling.symlink_to(os.environ["FYRR_BINARY"])
    assert matrix.readers(full) == [full, sibling]
    monkeypatch.setenv("FYRR_READER_BIN", "")
    assert matrix.readers(full) == [full, sibling]
    explicit = Path(os.environ["FYRR_BINARY"]).resolve()
    monkeypatch.setenv("FYRR_READER_BIN", str(explicit))
    assert matrix.readers(full) == [full, explicit]
    for path in ("/tmp", str(tmp_path / "missing")):
        monkeypatch.setenv("FYRR_READER_BIN", path)
        with pytest.raises(SystemExit, match="FYRR_READER_BIN is not a file"):
            matrix.readers(full)


def test_ts_override(monkeypatch):
    project = matrix.PROJECT
    source = project, "caller.ts", (122, 125)
    target = project, "base.ts", (169, 172)
    init = matrix.graph.View.__init__

    def damage(view, indexes, heads, allowed):
        if heads[project].revision == "a":
            return init(view, indexes, heads, allowed)
        if fault == "stale":
            heads = {project: replace(heads[project], revision="a")}
        init(view, indexes, heads, lambda p, path: path != fault and allowed(p, path))
        pairs = view.typescript_overrides
        if fault == "missing":
            pairs.clear()
        elif fault == "kind":
            pairs.clear()
            view.edges.append(matrix.graph.Edge(None, source, target, "reference"))
        elif fault == "previous":
            pairs[source] = project, "base.ts", (94, 97)
        elif fault == "malformed":
            pairs[source] = project, "base.ts", (169.0, 172)
        elif fault in ("static", "overload"):
            span = (247, 250) if fault == "static" else (326, 329)
            pairs[project, "caller.ts", span] = target
        elif fault == "mixed":
            file = project, "caller.ts"
            view.coverage[file] = replace(view.coverage[file], revision="a")
        elif fault == "owner":
            owner = project, "base.ts", (141, 146)
            view.definitions[owner] = replace(view.definitions[owner], symbol="other")
        elif fault == "method":
            view.definitions[target] = replace(view.definitions[target], enclosing=(94, 125))
        elif fault == "export":
            view.edges = [e for e in view.edges if e.use[2] != (276, 284)]
        elif fault == "call":
            invocation = next(e for e in view.edges if e.use[2] == (612, 615))
            view.edges[view.edges.index(invocation)] = replace(
                invocation, kind="confirmed_call", target=source
            )

    phases = []

    def read(files):
        assert set(files) == {"base.ts", "caller.ts"}
        phases.append(files)
        if fault == "edited":
            files["caller.ts"] += b" "
        if fault == "reused":
            files["base.ts"] = first["base.ts"]
        return files

    monkeypatch.setattr(matrix.graph.View, "__init__", damage)
    fault = None
    assert matrix.ts_override(read)["status"] == "passed"
    first, second = phases
    assert first["caller.ts"] == second["caller.ts"]
    assert b"Alpha as Selected" in first["base.ts"] and b"Bravo as Selected" in second["base.ts"]
    for fault in (
        "edited",
        "reused",
        "mixed",
        "caller.ts",
        "base.ts",
        "stale",
        "missing",
        "kind",
        "previous",
        "malformed",
        "static",
        "overload",
        "owner",
        "method",
        "export",
        "call",
    ):
        result = matrix.ts_override(read)
        assert result["status"] == "failed", fault


def test_release_controls(rows, monkeypatch, tmp_path):
    # Isolate each fault against an otherwise perfect inventory, never against existing failures.
    clean = {key: {"status": "passed"} for key in rows}
    assert matrix.release(clean) == "passed"
    wave = matrix.load.Run.wave

    async def hide_exhaustion(run, phase):
        try:
            return await wave(run, phase)
        except ExceptionGroup:
            if run.source.rest.total() != 40:
                raise
            return {}

    monkeypatch.setattr(matrix.load.Run, "wave", hide_exhaustion)
    binary = Path(os.environ["FYRR_BINARY"])
    changed = matrix.task_rows()
    matrix.check_quota(changed, tmp_path, binary, binary)
    quota = "fyrr/shared/quota"
    assert rows[quota]["status"] == "passed"
    assert changed[quota]["status"] == "failed" and not changed[quota]["metrics"]["exhausted"]
    assert matrix.release(clean | {quota: changed[quota]}) == "blocked"

    source = next(text for path, _, text, _ in matrix.fixtures(False) if path == matrix.NOTEBOOK)
    definitions, references = matrix.notebook_control(source)
    syntax = "native/a.ipynb/syntax"
    site = "native/a.ipynb/reference-site"
    for key, changed in (
        (syntax, matrix.controls(*matrix.notebook_control(source, parse=None))),
        (syntax, matrix.controls([(92, 115)], references)),
        (site, matrix.controls(definitions, [])),
    ):
        assert changed[key]["status"] == "failed"
        assert rows["native/a.ipynb/text"]["status"] == "passed"
        assert matrix.release(clean | changed) == "blocked"

    walk = matrix.graph.View.walk

    def broken_walk(view, start, *, incoming=False):
        edges = walk(view, start, incoming=incoming)
        if incoming != callers or start[1] != seed:
            return edges
        if fault == "invent":
            if start[2] != (458, 467):
                return edges
            use = (matrix.PROJECT, seed, (650, 659))
            return [matrix.graph.Edge(None if incoming else start, use, start, "confirmed_call")]
        if not edges:
            return edges
        if fault == "drop":
            return [e for e in edges if e.use[1] != "panel.jsx"]
        if fault == "duplicate":
            return edges * 2
        if fault == "target":
            return [replace(edges[0], target=edges[1].target), edges[1]]
        return [replace(edges[0], use=start)]

    with monkeypatch.context() as patch:
        patch.setattr(matrix.graph.View, "walk", broken_walk)
        for callers, seed, fault, path in (
            (True, "client.go", "duplicate", "client.go"),
            (False, "client.go", "site", "client.go"),
            (True, "generated.ts", "drop", "panel.jsx"),
            (False, "form.tsx", "duplicate", "form.tsx"),
            (False, "api/m.py", "target", "api/m.py"),
            (True, "rebound.py", "site", "rebound.py"),
            (True, "rebound.py", "invent", "rebound.py"),
            (False, "rebound.py", "invent", "rebound.py"),
        ):
            changed = matrix.task_rows()
            matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
            bad, good = ("callers", "callees") if callers else ("callees", "callers")
            key = "fyrr/shared/" + bad
            assert changed[key]["status"] == "failed", (seed, fault)
            assert {k for k, ok in changed[key]["metrics"].items() if not ok} == {"exact", path}
            assert changed["fyrr/shared/" + good] == rows["fyrr/shared/" + good]
            for k in matrix.CALLS:
                assert changed[f"fyrr/{k}/call"]["status"] == "passed"
                resolved = f"fyrr/{k}/resolved"
                if k in {"a.rb", "a.sh"}:
                    assert resolved not in changed
                else:
                    assert changed[resolved]["status"] == "passed"
            assert matrix.release(clean | {key: changed[key]}) == "blocked"

    data = "// π\r\nfn Needle() {}".encode()
    name = "fyrr/a.rs/syntax"
    info: dict = {}
    matrix.code_extract.extract("a.rs", data, "", info)
    info["sections"][1]["code_symbol"]["source_span"]["start_byte"] -= 1
    assert matrix.release(clean | {name: matrix.syntax("a.rs", data, info)}) == "blocked"
    monkeypatch.delitem(matrix.code_extract._grammars(), "rust")
    fallback: dict = {}
    sections = matrix.code_extract.extract("a.rs", data, "", fallback)
    assert fallback["extraction_status"] == "text_fallback"
    assert "Needle" in "".join(s.text for s in sections)
    assert rows["fyrr/a.rs/text"]["status"] == "passed"
    assert matrix.release(clean | {name: matrix.syntax("a.rs", data, fallback)}) == "blocked"

    load = matrix.graph.load

    def damaged(stamp, sources, parse, *, artifact):
        index = load(stamp, sources, parse, artifact=artifact)
        if stamp.revision == "a":
            if fault == "indexer":
                index.documents.clear()
            else:
                _, occurrences = index.documents["src/lib.rs"]
                site_span = (21, 26) if fault == "decoy" else (125, 130)
                use = next(o for o in occurrences if o.span == site_span)
                if fault == "extra":
                    occurrences.append(replace(use, span=(14, 17)))
                    return index
                occurrences.remove(use)
                if fault == "decoy":
                    occurrences.append(
                        replace(use, symbol=use.symbol.replace("a/retry", "b/retry"))
                    )
        return index

    monkeypatch.setattr(matrix.graph, "load", damaged)
    for fault in ("indexer", "missing", "decoy", "extra"):
        changed = matrix.task_rows()
        matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
        key = "fyrr/a.rs/resolved"
        assert changed[key]["status"] == "failed"
        assert matrix.release(clean | {key: changed[key]}) == "blocked"
        assert (changed["fyrr/a.rs/call"]["status"] == "failed") == (fault == "indexer")
        if fault in ("decoy", "extra"):
            assert changed[key]["metrics"]["incorrect_exact_edges"] == 1
            expected = [11, 12] if fault == "decoy" else [12, 13]
            assert changed[key]["metrics"]["precision"] == expected

    monkeypatch.setattr(matrix.graph, "load", load)

    def change_extra(source):
        path = "src/extra.rs"
        if path in source and use in source["src/lib.rs"]:
            source[path] = source[path].replace(b"other", token)
        return source

    for use in (b"use a::", b"use b::"):
        for token in (b"rabbi", "čabc".encode()):
            changed = matrix.task_rows()
            matrix.references(changed, {k: {} for k in matrix.CALLS}, change_extra)
            key = "fyrr/shared/scip_ingest"
            assert changed[key]["metrics"] == {"partial": False, "stale": True}, (use, token)
            assert matrix.release(clean | {key: changed[key]}) == "blocked"

    view_init = matrix.graph.View.__init__

    def damage_include(view, indexes, heads, allowed, **kwargs):
        project = matrix.PROJECT
        if project not in heads or heads[project].revision != "meter.c":
            return view_init(view, indexes, heads, allowed, **kwargs)
        if damage == "stale":
            heads = {project: replace(heads[project], dependencies="changed")}
        view_init(view, indexes, heads, lambda p, path: allowed(p, path) and path != damage)
        file = project, "meter.c"
        use = *file, (10, 17)
        if isinstance(damage, dict):
            view.coverage[file] = replace(view.coverage[file], **damage)
        elif damage == "coverage":
            del view.coverage[file]
        elif damage == "missing":
            view.includes.clear()
        elif damage == "extra":
            view.includes[project, "other.c", (10, 17)] = view.includes[use]
        elif damage == "quotes":
            view.includes[*file, (9, 18)] = view.includes.pop(use)
        elif damage == "branch":
            view.includes[("demo", "other"), "meter.c", (10, 17)] = view.includes.pop(use)
        elif isinstance(damage, tuple):
            view.includes[use] = damage

    monkeypatch.setattr(matrix.graph.View, "__init__", damage_include)
    key = "fyrr/a.c/include"
    for damage in (
        "meter.c",
        "meter.h",
        "stale",
        "coverage",
        "missing",
        "extra",
        "quotes",
        "branch",
        {"revision": "old"},
        {"source_matches": False},
        {"compiler": "stale"},
        {"producer": ("clang", "old")},
        {"language": "cpp"},
        (("fork", "main"), "meter.h", (0, 18)),
        (matrix.PROJECT, "meter.c", (36, 41)),
        (matrix.PROJECT, "meter.h", (4, 9)),
        (matrix.PROJECT, "meter.h", (0, 17)),
        (matrix.PROJECT, "meter.h", (False, 18)),
        (matrix.PROJECT, "meter.h", [0, 18]),
    ):
        changed = rows | matrix.task_rows()
        matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
        assert changed[key]["status"] == "failed", damage
        assert matrix.release(clean | {key: changed[key]}) == "blocked"
        if damage not in ("meter.c", "stale", "coverage"):
            for kind in ("call", "resolved"):
                assert changed[f"fyrr/a.c/{kind}"] == rows[f"fyrr/a.c/{kind}"]

    def drop_coverage(view, *args, **kwargs):
        view_init(view, *args, **kwargs)
        file = matrix.PROJECT, path
        record = view.coverage.get(file)
        if record is not None and (record.revision, record.compiler) == stage:
            del view.coverage[file]

    monkeypatch.setattr(matrix.graph.View, "__init__", drop_coverage)
    for path, stage, task, metric in (
        ("src/extra.rs", ("a", "missing"), "scip_ingest", "partial"),
        ("src/extra.rs", ("b", "missing"), "scip_ingest", "partial"),
        ("src/lib.rs", ("a", "matched"), "scip_ingest", "partial"),
        ("src/lib.rs", ("b", "matched"), "scip_status", "partial"),
        ("src/lib.rs", ("a", "stale"), "scip_status", "stale"),
    ):
        changed = matrix.task_rows()
        matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
        key = f"fyrr/shared/{task}"
        assert changed[key]["metrics"][metric] is False, (path, stage)
        assert matrix.release(clean | {key: changed[key]}) == "blocked"
        if path == "src/lib.rs" and stage == ("a", "matched"):
            assert changed["fyrr/a.rs/call"] == rows["fyrr/a.rs/call"]
            resolved = changed["fyrr/a.rs/resolved"]
            assert resolved["metrics"]["coverage"] is None
            assert matrix.release(clean | {"fyrr/a.rs/resolved": resolved}) == "blocked"

    def damage_extra(view, *args, **kwargs):
        view_init(view, *args, **kwargs)
        file = matrix.PROJECT, "src/extra.rs"
        record = view.coverage.get(file)
        if record is None or record.revision != revision or record.compiler != "missing":
            return
        if isinstance(extra_fault, dict):
            view.coverage[file] = replace(record, **extra_fault)
            return
        i = next(i for i, e in enumerate(view.edges) if e.use[:2] == file)
        if extra_fault == "drop":
            view.edges.pop(i)
        elif extra_fault == "move":
            view.edges[i] = replace(view.edges[i], use=(*file, (12, 17)))
        else:
            target = matrix.PROJECT, "src/a.rs", (7, 12)
            view.edges.append(replace(view.edges[i], kind="reference", target=target))

    monkeypatch.setattr(matrix.graph.View, "__init__", damage_extra)
    for revision in ("a", "b"):
        for extra_fault in (
            {"compiler": "matched"},
            {"semantic_coverage": (0, 1)},
            {"syntax_coverage": None},
            "drop",
            "move",
            "extra",
        ):
            changed = matrix.task_rows()
            matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
            key = "fyrr/shared/scip_ingest"
            assert changed[key]["metrics"] == {"partial": False, "stale": True}, (
                revision,
                extra_fault,
            )
            assert matrix.release(clean | {key: changed[key]}) == "blocked"

    def damage_seeds(view, indexes, heads, allowed, **kwargs):
        def visible(p, path):
            return allowed(p, path) and (p, path) != (matrix.PROJECT, hidden)

        view_init(view, indexes, heads, visible, **kwargs)
        site = matrix.PROJECT, "alternate.py", (4, 9)
        if not hidden and site in view.definitions:
            view.definitions[*site[:2], (5, 10)] = view.definitions.pop(site)

    monkeypatch.setattr(matrix.graph.View, "__init__", damage_seeds)
    for hidden in ("caller.ts", "service.py", None):
        changed = matrix.task_rows()
        matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
        for direction in ("callers", "callees"):
            key = f"fyrr/shared/{direction}"
            expected = rows[key]["metrics"] | {"exact": False}
            expected.pop(hidden, None)
            if hidden == "service.py" and direction == "callers":
                expected["rebound.py"] = False
            assert changed[key]["metrics"] == expected
            assert matrix.release(clean | {key: changed[key]}) == "blocked"

    def damage_cpp(view, indexes, heads, allowed, **kwargs):
        file = matrix.PROJECT, "orders.cpp"

        def visible(p, path):
            return allowed(p, path) and not (cpp_fault == "hidden" and (p, path) == file)

        view_init(view, indexes, heads, visible, **kwargs)
        if file not in view.coverage:
            return
        site = *file, span
        if isinstance(cpp_fault, dict):
            view.definitions[site] = replace(view.definitions[site], **cpp_fault)
        elif cpp_fault == "missing":
            del view.definitions[site]
        elif cpp_fault == "extra":
            view.definitions[*file, (169, 174)] = view.definitions[site]
        else:
            edge = next(e for e in view.edges if e.use == site)
            view.edges.append(replace(edge, kind="confirmed_call", target=(*file, (113, 118))))

    monkeypatch.setattr(matrix.graph.View, "__init__", damage_cpp)
    for span, cpp_fault, affected in (
        ((88, 93), {"mention": (95, 102)}, "inherit"),
        ((7, 14), {"symbol": "c:@S@Client"}, "inherit"),
        ((88, 93), "missing", "inherit"),
        ((88, 93), "extra", "inherit"),
        ((113, 118), {"base": (61, 66)}, "override"),
        ((113, 118), {"base": (169, 174)}, "override"),
        ((113, 118), "missing", "override"),
        ((113, 118), "extra", "override"),
        ((311, 316), "bind", "both"),
        ((327, 332), "bind", "both"),
        ((402, 407), "bind", "both"),
        (None, "hidden", "both"),
    ):
        changed = rows | matrix.task_rows()
        matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
        for kind in ("inherit", "override"):
            key = f"fyrr/a.cpp/{kind}"
            if affected in (kind, "both"):
                assert changed[key]["status"] == "failed", (key, span, cpp_fault)
                assert matrix.release(clean | {key: changed[key]}) == "blocked"
            else:
                assert changed[key] == rows[key]
        if affected != "both":
            assert changed["fyrr/a.cpp/resolved"] == rows["fyrr/a.cpp/resolved"]
        if cpp_fault == "hidden":
            assert changed["fyrr/a.cpp/call"]["status"] == "failed"
            resolved = changed["fyrr/a.cpp/resolved"]
            assert resolved["metrics"]["coverage"] is None
            assert matrix.release(clean | {"fyrr/a.cpp/resolved": resolved}) == "blocked"

    def damage_dispatch(view, indexes, heads, allowed, **kwargs):
        project = matrix.PROJECT
        if project not in indexes or "worker.rs" not in indexes[project].documents:
            return view_init(view, indexes, heads, allowed, **kwargs)
        if fault == "stale":
            heads = {project: replace(heads[project], dependencies="other")}
        if fault == "hidden":
            return view_init(view, indexes, heads, lambda _, path: path != "worker.rs", **kwargs)
        view_init(view, indexes, heads, allowed, **kwargs)
        for i, edge in enumerate(view.edges):
            if fault == "alias" and edge.use[2] == (38, 43):
                view.edges[i] = replace(edge, target=(project, "worker.rs", (112, 117)))
            if fault == "span" and edge.use[2] == (160, 165):
                view.edges[i] = replace(edge, use=(project, "lib.rs", (159, 164)))
            if fault == "receiver" and edge.use[2] == (166, 172):
                view.edges[i] = replace(edge, target=(project, "worker.rs", (72, 78)))
            if fault == "dynamic" and edge.use[2] == (180, 185):
                view.edges[i] = replace(
                    edge, kind="confirmed_call", target=(project, "worker.rs", (44, 49))
                )
        if fault == "symbol":
            backup = project, "worker.rs", (182, 187)
            view.definitions[backup] = replace(view.definitions[backup], symbol="wrong")

    monkeypatch.setattr(matrix.graph.View, "__init__", damage_dispatch)
    for fault, failures in (
        ("alias", {"use"}),
        ("span", {"use"}),
        ("receiver", {"impl"}),
        ("symbol", {"impl"}),
        ("dynamic", {"use", "impl"}),
        ("stale", {"use", "impl"}),
        ("hidden", {"use", "impl"}),
    ):
        changed = matrix.task_rows()
        matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
        for capability in ("use", "impl"):
            key = f"fyrr/a.rs/{capability}"
            if capability in failures:
                assert changed[key]["status"] == "failed", (fault, key)
                assert matrix.release(clean | {key: changed[key]}) == "blocked"
            else:
                assert changed[key] == rows[key]
        assert changed["fyrr/a.rs/resolved"] == rows["fyrr/a.rs/resolved"]

    key = "fyrr/a.ts/read"

    def edited_palette(source):
        if "paint.ts" in source:
            return source | {"paint.ts": source["paint.ts"].replace(b"shade", b"other")}
        return source

    changed = rows | matrix.task_rows()
    matrix.references(changed, {k: {} for k in matrix.CALLS}, edited_palette)
    assert changed[key]["status"] == "failed"

    def damage_reads(view, indexes, heads, allowed, **kwargs):
        project = matrix.PROJECT
        if project not in heads or heads[project].revision != "palette":
            return view_init(view, indexes, heads, allowed, **kwargs)
        if read_fault in ("revision", "config", "dependencies"):
            heads = {project: replace(heads[project], **{read_fault: "old"})}
        view_init(view, indexes, heads, lambda p, path: allowed(p, path) and path != read_fault)
        if not view.typescript_reads:
            return
        reads = view.typescript_reads
        edge = reads[0]
        if read_fault == "missing":
            reads.pop()
        elif read_fault == "duplicate":
            reads[-1] = edge
        elif read_fault == "extra":
            reads.append(edge)
        elif isinstance(read_fault, tuple):
            reads.append(next(e for e in view.edges if e.use[2] == read_fault))
        elif read_fault == "reference":
            view.edges.remove(edge)
        elif read_fault in ("caller", "target"):
            site = getattr(edge, read_fault)
            view.definitions[site] = replace(view.definitions[site], symbol="wrong")
        elif read_fault == "coverage":
            del view.coverage[edge.caller[:2]]
        elif read_fault == "producer":
            file = edge.target[:2]
            view.coverage[file] = replace(view.coverage[file], producer=("scip-typescript", "old"))
        elif read_fault == "malformed":
            reads.append(None)
        elif read_fault == "absent":
            del view.typescript_reads
        elif isinstance(read_fault, dict):
            reads[0] = replace(edge, **read_fault)

    monkeypatch.setattr(matrix.graph.View, "__init__", damage_reads)
    for read_fault in (
        "paint.ts",
        "colors.ts",
        "revision",
        "config",
        "dependencies",
        "missing",
        "duplicate",
        "extra",
        (105, 110),  # typeof
        (215, 218),  # assignment
        (253, 258),  # compound initializer
        "reference",
        "caller",
        "target",
        "coverage",
        "producer",
        "malformed",
        "absent",
        {"caller": (matrix.PROJECT, "paint.ts", (382, 389))},
        {"use": (matrix.PROJECT, "paint.ts", (199, 204))},
        {"use": (matrix.PROJECT, "paint.ts", (202.0, 207))},
        {"target": (("demo", "other"), "colors.ts", (13, 17))},
        {"target": (matrix.PROJECT, "colors.ts", [13, 17])},
        {"kind": "confirmed_call"},
    ):
        changed = rows | matrix.task_rows()
        matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
        assert changed[key]["status"] == "failed", read_fault
        assert matrix.release(clean | {key: changed[key]}) == "blocked"
        if read_fault in ("duplicate", "extra", "malformed"):
            assert changed[key]["metrics"]["incorrect_exact_edges"] == 1

    def damage_web(view, indexes, heads, allowed, **kwargs):
        project = matrix.PROJECT
        if project not in heads or heads[project].revision != revision:
            return view_init(view, indexes, heads, allowed, **kwargs)
        if fault == "hidden":
            return view_init(
                view, indexes, heads, lambda p, f: allowed(p, f) and f != path, **kwargs
            )
        if fault == "outdated":
            return view_init(
                view, indexes, {project: replace(heads[project], config="old")}, allowed, **kwargs
            )
        view_init(view, indexes, heads, allowed, **kwargs)
        edge = next(e for e in view.edges if e.use == (project, path, span))
        if fault == "duplicate":
            view.edges.append(edge)
        elif fault == "extra":
            view.edges.append(replace(edge, use=(project, path, (280, 287))))
        elif fault == "missing":
            view.edges.remove(edge)
        elif fault == "identity":
            view.definitions[edge.target] = replace(view.definitions[edge.target], symbol="wrong")
        elif fault == "occurrence":
            _, occurrences = indexes[project].documents[path]
            occurrences.remove(next(o for o in occurrences if o.span == span))
        else:
            view.edges.remove(edge)
            if fault == "span":
                edge = replace(edge, use=(project, path, (18, 23)))
            if fault == "stale":
                edge = replace(edge, target=(project, *matrix.BINDING))
            if fault == "caller":
                edge = replace(edge, caller=None)
            if fault == "call":
                edge = replace(
                    edge, kind="confirmed_call", target=(project, "rebound.js", (16, 21))
                )
            view.edges.append(edge)

    monkeypatch.setattr(matrix.graph.View, "__init__", damage_web)
    path = "app.ts"
    key = "fyrr/a.ts/inherit"
    for revision, span, fault in (
        ("ts", (288, 292), "caller"),
        ("ts-rebound", (288, 292), "identity"),
        ("ts", (288, 292), "extra"),
        ("ts-rebound", (339, 344), "missing"),
        ("ts", (386, 391), "duplicate"),
        ("ts-rebound", (392, 397), "occurrence"),
        ("ts", (374, 379), "call"),
        ("ts-rebound", (392, 397), "call"),
        ("ts", None, "hidden"),
        ("ts-rebound", None, "outdated"),
    ):
        changed = rows | matrix.task_rows()
        matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
        assert changed[key]["status"] == "failed", (revision, span, fault)
        assert matrix.release(clean | {key: changed[key]}) == "blocked"

    imports = {"app.ts": "a.ts", "form.tsx": "a.tsx", "worker.js": "a.js", "panel.jsx": "a.jsx"}
    for revision, path, span, fault in (
        ("ts", "app.ts", (17, 22), "span"),
        ("ts", "form.tsx", (9, 13), "missing"),
        ("ts", "worker.js", (59, 63), "caller"),
        ("ts", "panel.jsx", (9, 13), "duplicate"),
        ("ts-rebound", "app.ts", (416, 421), "stale"),
        ("ts-rebound", "form.tsx", (71, 75), "call"),
        ("ts-rebound", "worker.js", (9, 13), "stale"),
        ("ts-rebound", "worker.js", (59, 63), "occurrence"),
        ("ts-rebound", "panel.jsx", (73, 74), "call"),
        ("ts", "public.ts", (18, 22), "missing"),
        ("ts-rebound", "public.ts", (9, 14), "identity"),
    ):
        changed = rows | matrix.task_rows()
        matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
        for source, dialect in imports.items():
            key = f"fyrr/{dialect}/import"
            if path in (source, "public.ts"):
                assert changed[key]["status"] == "failed", (key, revision, span, fault)
                assert matrix.release(clean | {key: changed[key]}) == "blocked"
            else:
                assert changed[key] == rows[key]

    def damage_python(view, indexes, heads, allowed, **kwargs):
        project = matrix.PROJECT
        if project not in heads or heads[project].revision != "py":
            return view_init(view, indexes, heads, allowed, **kwargs)
        if fault == "hidden":
            return view_init(view, indexes, heads, lambda _, name: name != path, **kwargs)
        view_init(view, indexes, heads, allowed, **kwargs)
        use = project, path, span
        target = project, "service.py", (4, 9)
        if fault == "invent":
            view.edges.append(matrix.graph.Edge(None, use, target, "reference"))
        elif fault == "occurrence":
            _, occurrences = indexes[project].documents[path]
            occurrences.remove(next(o for o in occurrences if o.span == span))
        elif fault == "coverage":
            del view.coverage[project, path]
        elif fault == "identity":
            view.definitions[target] = replace(view.definitions[target], symbol="wrong")
        else:
            edge = next(e for e in view.edges if e.use == use)
            view.edges.remove(edge)
            if fault == "call":
                view.edges.append(replace(edge, kind="confirmed_call", target=target))
            if fault == "retarget":
                view.edges.append(replace(edge, target=target))

    monkeypatch.setattr(matrix.graph.View, "__init__", damage_python)
    for path, span, fault in (
        ("api/m.py", (41, 46), "invent"),
        ("api/service.py", (183, 188), "invent"),
        ("compat.py", (115, 120), "invent"),
        ("rebound.py", (19, 36), "invent"),
        ("rebound.py", (320, 325), "invent"),
        ("rebound.py", (91, 106), "missing"),
        ("rebound.py", (703, 711), "call"),
        ("wildcard.py", (22, 27), "retarget"),
        ("compat.py", (115, 120), "occurrence"),
        ("service.py", None, "identity"),
        ("api/x.py", None, "coverage"),
        ("alternate.py", None, "hidden"),
    ):
        changed = rows | matrix.task_rows()
        matrix.references(changed, {k: {} for k in matrix.CALLS}, lambda source: source)
        key = "fyrr/a.py/import"
        assert changed[key]["status"] == "failed", (path, span, fault)
        assert matrix.release(clean | {key: changed[key]}) == "blocked"

    denied = matrix.check(2223, "Access denied", [1], [1], available=False)
    assert denied["status"] == "unavailable"
    assert matrix.release(clean | {"Engram/Codex/startup": denied}) == "open"
    for query in ({"hits": [1]}, {"hits": [], "metadata": {"title": "ForbiddenTitle"}}):
        leak = matrix.denied(query, {"documents": []})
        assert matrix.release(clean | {"fyrr/private/denied": leak}) == "blocked"
    del clean[site]
    with pytest.raises(ValueError, match="missing row"):
        matrix.release(clean)


@pytest.mark.parametrize("fault", ["subset", "search-refetch-restart", "combined"])
def test_replay_faults(monkeypatch, fault):
    source = matrix.publication.Source
    search = source.search
    fetch = source.fetch
    publish = source.publish
    initialize = source.__init__
    lookup_hints = matrix.recall.Recall.lookup

    def ignore_namespace(repo, user, code, version, query):
        version = replace(version, namespace=repo.status()[0].namespace)
        return search(repo, user, code, version, query)

    def wrong_move(repo, user, code, version, path):
        if repo.directory.name == "upstream" and repo.status()[0].event == 2:
            if path == "a.proto":
                version = repo.status()[0]
            if path == "a.md" and version.event == 2:
                path = "č/a.md"
            if path == "č/a.json" and version.event == 2:
                return code.fetch(
                    version.namespace,
                    dict(source_id="_api", root_id="file:" + path, consistency="strong"),
                )
        page = fetch(repo, user, code, version, path)
        if path == "paint.ts":
            # Withdraw Ben between the two files at the same content revision.
            repo.access(code, version.grant + 1, ["usr:ann"], minimum=1)
        if path == "č/a.unknown":
            page["documents"][0]["records"][0]["text"] = "Needle"
        if path == "č/a.go":
            page["documents"].clear()
        if path == "č/a.txt":
            page["metadata"]["stale_version"] = True
        return page

    def extra_record(repo, user, code, version, path):
        page = fetch(repo, user, code, version, path)
        if repo.directory.name == "fork" and path == "lib.rs":
            page["documents"][0]["records"].append({"text": "unverified-payload"})
        return page

    def accept_subset(repo, writer, event, revision, expected, files, **kwargs):
        if expected and files.keys() < expected.keys():
            expected = {path: expected[path] for path in files}
        return publish(repo, writer, event, revision, expected, files, **kwargs)

    def refetch(trigger, job, category, **kwargs):
        hints = lookup_hints(trigger, job, category, **kwargs)
        if kwargs.get("symbol") == "size" and not hints and trigger.counts.lookups == 1:
            root = matrix.recall.scope_id(
                job["repo"], job["check_id"], category, path=kwargs["path"], symbol="size"
            )
            trigger._fetch(kwargs["api_key"], root, kwargs["approved"][root], job["revision"])
        return hints

    def forget_write(repo, directory):
        initialize(repo, directory)
        if directory.name == "stable" and (directory / "_Content").exists():
            state = repo._content()
            if state.stage == "write":
                state.stage = None
                repo._save(state)

    checks: tuple[tuple[str, str], ...]
    # Accepting a subset advances the checkpoint and would mask a lost write on restart.
    if fault == "subset":
        monkeypatch.setattr(source, "publish", accept_subset)
        monkeypatch.setattr(source, "fetch", extra_record)
        checks = (("index_status", "unrendered"), ("scip_ingest", "source_verified"))
    elif fault == "search-refetch-restart":
        monkeypatch.setattr(source, "__init__", forget_write)
        monkeypatch.setattr(source, "fetch", wrong_move)
        monkeypatch.setattr(source, "search", ignore_namespace)
        monkeypatch.setattr(matrix.recall.Recall, "lookup", refetch)
        checks = (("repo.add", "isolated"), ("follow-up", "once"), ("reindex", "reopened"))
    else:
        checks = combined_faults(monkeypatch)

    report = matrix.run(Path(os.environ["FYRR_BINARY"]))
    clean = {key: {"status": "passed"} for key in report["rows"]}
    if fault == "subset":
        assert "unverified-payload" not in repr(report)
        assert report["rows"]["fyrr/a.rs/use"]["status"] == "untested"
        assert report["rows"]["fyrr/a.ts/read"]["status"] == "untested"
    if fault == "search-refetch-restart":
        key = "fyrr/a.ts/read"
        row = report["rows"][key]
        assert row["status"] == "failed" and row["metrics"]["source_verified"] is False
        assert matrix.release(clean | {key: row}) == "blocked"
        assert report["rows"]["fyrr/shared/scip_ingest"]["status"] == "passed"
        for path in ("a.unknown", "a.go", "a.proto", "a.md", "a.json", "a.txt"):
            key = f"fyrr/{path}/freshness"
            assert report["rows"][key]["status"] == "failed", path
            assert report["files"][path]["freshness"] == "failed"
            assert matrix.release(clean | {key: report["rows"][key]}) == "blocked"
        assert report["rows"]["fyrr/a.rs/freshness"]["status"] == "passed"
    if fault == "combined":
        key = "fyrr/a.ts/override"
        assert report["rows"][key]["metrics"] == {"source_verified": False}
        assert matrix.release(clean | {key: report["rows"][key]}) == "blocked"
        assert report["rows"]["fyrr/a.rs/freshness"]["status"] == "failed"
    for name, metric in checks:
        key = "fyrr/shared/" + name
        row = report["rows"][key]
        assert row["status"] == "failed" and row["metrics"][metric] is False, key
        assert matrix.release(clean | {key: row}) == "blocked"
    assert all(r["release"] == "blocked" and r["valid"] for r in report["readers"])
    assert report["release"] == "blocked"


def combined_faults(monkeypatch):
    commit = matrix.publication.Source._commit
    status = matrix.publication.Source.status
    fetch = matrix.publication.Source.fetch
    search = matrix.publication.Source.search
    lookup_hints = matrix.recall.Recall.lookup

    def premature(repo):
        version, stage = status(repo)
        if repo.directory.name in ("stable", "replica") and version.event == 1:
            return version, None
        return version, stage

    def mix_fork(repo, user, code, version, path):
        if repo.directory.name == "fork" and path == "a.rs":
            version = status(repo)[0]
        page = fetch(repo, user, code, version, path)
        if repo.directory.name == "fork" and path == "base.ts":
            # Withdraw Ben after the first file of the direct override fixture.
            repo.access(code, version.grant + 1, ["usr:ann"], minimum=1)
        return page

    def leak_edit(repo, user, code, version, query):
        if query == "draftonly":
            query = "stable"
        return search(repo, user, code, version, query)

    def leak_hints(trigger, job, category, **kwargs):
        hints = lookup_hints(trigger, job, category, **kwargs)
        if kwargs.get("symbol") == "size":
            # Return every approved document, including all four near misses, on both calls.
            return [
                hint
                for root, batch in kwargs["approved"].items()
                for hint in trigger._fetch(kwargs["api_key"], root, batch, job["revision"])
            ]
        return hints

    def leave_files(repo, writer, namespace, state, request=None):
        if request and state.event == 3 and "file:č/a.rs" in request.get("deletes", []):
            request = dict(request, deletes=["zzz"])
            commit(repo, writer, namespace, state, request)
            page = writer.fetch(
                namespace, dict(source_id="_api", root_id="file:č/a.rs", consistency="strong")
            )
            assert "fn Moved()" in page["documents"][0]["records"][0]["text"]
        else:
            commit(repo, writer, namespace, state, request)

    latest = matrix.events.latest
    run = matrix.memory.TaskMemory.run
    view = matrix.review.Journal.view
    audit = matrix.memory.Admin.audit

    def infer_finish(*args, **kwargs):
        event = latest(*args, **kwargs)
        if event and event["status"] == "started":
            return dict(event, status="finished", last_verified_stage="check_exited")
        return event

    def leak_after_merge(state, job, actor, request, **kwargs):
        if request["id"] == "private" and job.branch == "main":
            return state._fetch("private")
        return run(state, job, actor, request, **kwargs)

    def merge_claims(*args, **kwargs):
        facts = view(*args, **kwargs)
        if len(facts) == 2:
            _, contrary = facts.popitem()
            next(iter(facts.values())).supports.extend(contrary.supports)
        return facts

    def leave_cache(admin, token, *, retry=False):
        if retry:
            admin.stores.pop("caches", None)
        return audit(admin, token, retry=retry)

    run_check = matrix.events.run_check
    proof = matrix.memory.Runner.run
    promote = matrix.review.Decisions.promote
    lookup = matrix.review.Decisions.lookup
    extract = matrix.lessons.Trial.extract
    approved = matrix.auto.Runner._approved
    recall = matrix.auto.Runner.recall
    deliver = matrix.handoff.Handoff.run
    export = matrix.memory.Admin.run

    def leave_log(*args, **kwargs):
        code = run_check(*args, **kwargs)
        if code == 7 and kwargs.get("retry_seconds"):
            directory = kwargs["store"] / "logs"
            directory.mkdir()
            (directory / "check.log").write_text("transcript-canary")
        return code

    def bypass_gate(runner, job, actor, request):
        if request == dict(op="recall", id="live"):
            return runner.memory.run(job, actor, request)
        return proof(runner, job, actor, request)

    def accept_proposal(*args, **kwargs):
        return promote(*args, **dict(kwargs, approved=True))

    def stale_advice(book, topic, reader, scope):
        advice = lookup(book, topic, reader, scope)
        if topic == "batch-size":
            if advice:
                book.cached = advice
            return getattr(book, "cached", None)
        return advice

    def ignore_claim(trial, *args, **kwargs):
        kwargs.pop("model", None)
        return extract(trial, *args, **kwargs)

    def allow_flaky(runner, actor):
        return approved(runner, actor) or runner.current(actor)

    def lose_context(*args, **kwargs):
        candidate = recall(*args, **kwargs)
        if candidate:
            return replace(candidate, decision="", pattern="", uncertainty="")
        return None

    def latest_only(admin, token, job, request):
        result = export(admin, token, job, request)
        if request["op"] == "export" and len(result.get("history", [])) >= 2:
            result["history"].pop(0)
        return result

    def misdeliver(delivery, job, actor, key, argv, stdin):
        result = deliver(delivery, job, actor, key, argv, stdin)
        if argv == ["send", "ben"] and result.get("status") == "received":
            delivery.inbox("ben")(key)
        if argv == ["recall"] and actor == "ben":
            if job.task == "done":
                return dict(id=key, status="received", version=1, text="closed")
            if "operator" in job.readers:
                return dict(result, count=1)
            if result == matrix.memory.DENIED:
                return dict(id=key, status="received", version=2, text="withdrawn")
        return result

    cli = matrix.cli
    resume = matrix.brief.Branch.resume
    checkpoint = matrix.brief.Branch.checkpoint
    impact = matrix.impact.impact
    hints = matrix.code_memory.Memory.recall

    def cached_answer(*args, **body):
        items = cli(*args, **body)
        if not items or items[0].get("status") in ("changed", "stale_cursor"):
            return [dict(status="ok", text="cached")]
        return items

    def wrong_note(branch, client, principal, version=None):
        result = resume(branch, client, principal, version)
        if principal == "ben" and version == 2:
            return None
        if result and branch.branch == "alternative":
            result["goal"]["text"] = "Bound retries"
        elif result and result["version"] == 1:
            result["verified_outcomes"] = None
        return result

    def overwrite(branch, client, version, name, seq, changes, pins):
        if name == "late":
            return version + 1
        if name == "merge":
            changes = {}
        return checkpoint(branch, client, version, name, seq, changes, pins)

    def wrong_impact(*args, **kwargs):
        result = impact(*args, **kwargs)
        tests = result["post_edit"]["tests"]
        if "access_limited" in result["gaps"]:
            ref = matrix.refs.Location("eval", "_api", "bridge.rs", "hop", "revision", 0).encode()
            result["gaps"].append("access_limited: " + ref)
        elif tests and "historical_cochange" in tests[0]["reasons"]:
            tests[0]["coverage"] = "measured_coverage"
        elif tests:
            tests.append(dict(target=matrix.impact.CONTROL))
            result["pre_edit"][1]["evidence_ref"] = result["pre_edit"][2]["evidence_ref"]
        return result

    def stale_lesson(store, reader, target=None):
        result = hints(store, reader, target)
        if reader == "ben" and not result:
            return hints(store, "ann", target)
        if target == ("batch.py", "send") and not result:
            return hints(store, reader)
        return [
            replace(hint, actionable=True) if hint.state in ("changed", "ambiguous") else hint
            for hint in result
        ]

    load = matrix.graph.load
    view_init = matrix.graph.View.__init__
    walk = matrix.graph.View.walk
    trace = matrix.history.trace
    symbols = matrix.lookup.lookup

    def stale_index(stamp, sources, parse, *, artifact):
        if stamp.revision == "a" and b"use b" in sources["src/lib.rs"]:
            sources = dict(sources)
            sources["src/lib.rs"] = sources["src/lib.rs"].replace(b"use b", b"use a")
        return load(stamp, sources, parse, artifact=artifact)

    def name_only(view, indexes, heads, allowed, *, contract=None):
        if contract:
            client, (service, _), *rest, data = contract
            contract = (client, (service, heads[service]), *rest, data.rstrip(b" "))
        view_init(view, indexes, heads, allowed, contract=contract)

    def miss_alias(view, *args, **kwargs):
        return [e for e in walk(view, *args, **kwargs) if e.use[2] != (85, 90)]

    def leak_history(*args, **kwargs):
        kwargs.pop("expected_publication", None)
        result = trace(*args, **kwargs)
        result["incident"] = "INC-782"
        for event in result["timeline"]:
            if event["root_id"] == "move":
                event["applicability"] = "release"
            if event["root_id"] == "related":
                event["possible_duplicate"] = True
            if event["root_id"] == "stable":
                event["status"] = "fix"
        return result

    def wrong_symbols(*args, **kwargs):
        page = symbols(*args, **kwargs)
        if kwargs.get("name") == "run" and page.get("items"):
            page["items"].pop()
        if kwargs.get("name") == "inner":
            page["items"][0]["qualified_name"] = "outer"
        if kwargs.get("qualified") == "outer.inner" and page.get("items"):
            page["items"][0]["text"] += "č"
        if kwargs.get("path") == "nested.py" and "name" not in kwargs:
            page["items"].reverse()
        return page

    files = matrix.tree.Tree.files

    def include_generated(tree, repo, scope, commit):
        return files(tree, repo, replace(scope, code_exclude=()), commit)

    monkeypatch.setattr(matrix.tree.Tree, "files", include_generated)
    monkeypatch.setattr(matrix.graph, "load", stale_index)
    monkeypatch.setattr(matrix.graph.View, "__init__", name_only)
    monkeypatch.setattr(matrix.graph.View, "walk", miss_alias)
    monkeypatch.setattr(matrix.history, "trace", leak_history)
    monkeypatch.setattr(matrix.lookup, "lookup", wrong_symbols)
    monkeypatch.setattr(matrix, "cli", cached_answer)
    monkeypatch.setattr(matrix.brief.Branch, "resume", wrong_note)
    monkeypatch.setattr(matrix.brief.Branch, "checkpoint", overwrite)
    monkeypatch.setattr(matrix.impact, "impact", wrong_impact)
    monkeypatch.setattr(matrix.code_memory.Memory, "recall", stale_lesson)
    monkeypatch.setattr(matrix.events, "run_check", leave_log)
    monkeypatch.setattr(matrix.memory.Runner, "run", bypass_gate)
    monkeypatch.setattr(matrix.review.Decisions, "promote", accept_proposal)
    monkeypatch.setattr(matrix.review.Decisions, "lookup", stale_advice)
    monkeypatch.setattr(matrix.lessons.Trial, "extract", ignore_claim)
    monkeypatch.setattr(matrix.auto.Runner, "_approved", allow_flaky)
    monkeypatch.setattr(matrix.auto.Runner, "recall", lose_context)
    monkeypatch.setattr(matrix.memory.Admin, "run", latest_only)
    monkeypatch.setattr(matrix.handoff.Handoff, "run", misdeliver)
    monkeypatch.setattr(matrix.events, "latest", infer_finish)
    monkeypatch.setattr(matrix.memory.TaskMemory, "run", leak_after_merge)
    monkeypatch.setattr(matrix.review.Journal, "view", merge_claims)
    monkeypatch.setattr(matrix.memory.Admin, "audit", leave_cache)
    monkeypatch.setattr(matrix.publication.Source, "_commit", leave_files)
    monkeypatch.setattr(matrix.publication.Source, "status", premature)
    monkeypatch.setattr(matrix.publication.Source, "fetch", mix_fork)
    monkeypatch.setattr(matrix.publication.Source, "search", leak_edit)
    monkeypatch.setattr(matrix.recall.Recall, "lookup", leak_hints)
    return (
        ("ask", "revoked"),
        ("verify_citations", "changed"),
        ("cursor", "stale"),
        ("turn", "confirmed"),
        ("compaction", "preserved"),
        ("resume", "restored"),
        ("branch-primer", "isolated"),
        ("brief-save", "retained"),
        ("brief-history", "complete"),
        ("brief-history", "pinned"),
        ("concurrency", "stale"),
        ("impact", "hidden"),
        ("callers", "exact"),
        ("callees", "exact"),
        ("scip_ingest", "stale"),
        ("contract", "schema"),
        ("contract", "build"),
        ("history", "hidden"),
        ("history", "cutoff"),
        ("symbol_history", "hidden"),
        ("catch_up", "cutoff"),
        ("why", "moved"),
        ("why", "hidden"),
        ("pr_check", "related"),
        ("backport_gap", "unfixed"),
        ("symbol", "overloads"),
        ("outline", "spans"),
        ("enclosing", "inner"),
        ("read", "bounded"),
        ("file_selection", "globs"),
        ("edit_context", "exact"),
        ("tests_for", "selected"),
        ("coverage_claim", "cochange"),
        ("caller-lessons", "revoked"),
        ("linked-memory", "moved"),
        ("linked-memory", "dependency"),
        ("linked-memory", "replacement"),
        ("repo.remove", "deleted"),
        ("repo.add", "isolated"),
        ("index_status", "scan"),
        ("index_status", "pending"),
        ("refresh", "stale"),
        ("reindex", "blocked"),
        ("overlay", "private"),
        ("shipping", "refused"),
        ("scoped-recall", "repo"),
        ("scoped-recall", "path"),
        ("scoped-recall", "symbol"),
        ("scoped-recall", "check_id"),
        ("follow-up", "once"),
        ("interrupted-check", "started"),
        ("private-learning", "merged"),
        ("contradiction", "separate"),
        ("purge", "derived"),
        ("private-learning", "branch"),
        ("sanitization", "transcript"),
        ("retention", "gated"),
        ("decision", "rejected"),
        ("knowledge", "revoked"),
        ("revalidation", "rebased"),
        ("revalidation", "renamed"),
        ("extraction", "rejected"),
        ("decision-learning", "decision"),
        ("convention-learning", "pattern"),
        ("pitfall-learning", "counterexample"),
        ("handoff-link", "old"),
        ("restore", "closed"),
        ("inbox", "hidden"),
        ("pull", "acknowledged"),
        ("inbox-history", "completed"),
        ("updates", "incremental"),
        ("decision-learning", "quarantined"),
        ("convention-learning", "quarantined"),
        ("pitfall-learning", "quarantined"),
    )
