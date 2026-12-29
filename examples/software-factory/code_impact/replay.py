"""Reopen both impact views before and after a live dependency revocation."""

import json
import os
import re
import runpy
import subprocess
import sys
import tempfile
from dataclasses import replace
from pathlib import Path
from typing import Any

from code_scip.graph import Site, Syntax

from . import File, Link, Record, Report, impact
from .test_impact import BRIDGE, HELPER, STAMP, TEST, Build, fields, paths

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
ev = runpy.run_path(str(ROOT / "scripts/eval-retrieval"))
from benchlib import Diagnostics  # noqa: E402

REVISION = "8bbb24b4f5506479a1165d44fce9da381ce18b68"
BUILD = "52589724297"
MODULE = "tests/test_factory_code_impact.py"
CONTROL = "tests/test_factory_code_publication.py"
NOTES = "návrh změny.md"
CONSTRAINT = "Limit retries to three attempts."
DECISION = "Use jitter after HTTP 503 🧪."


def fixture() -> tuple[Build, Site]:
    build = Build(replace(STAMP, revision=REVISION))
    first = build.add("first", "second", "second", is_import=True)
    build.add("second", "first", "first", is_import=True)
    data = f"# Případy\n{CONSTRAINT}\n{DECISION}".encode()
    build.records[BRIDGE, NOTES] = Record("eval", "_api", NOTES, NOTES, "r", data)
    build.indexes[BRIDGE].syntax[NOTES] = Syntax({}, {})
    build.indexes[BRIDGE].documents[NOTES] = "markdown", []

    def note(text: str) -> Site:
        start = data.index(text.encode())
        return BRIDGE, NOTES, (start, start + len(text.encode()))

    build.links = [
        Link("constraint", note(CONSTRAINT)),
        Link("prior_decision", note(DECISION)),
    ]
    return build, first


def grants(reader: Any, key: str, build: Build) -> dict[File, Record]:
    visible = {}
    for file, record in build.records.items():
        reply = ev["post"](
            reader, key, "fetch", consistency="strong", source_id="_api", root_id=record.root_id
        )
        if reply["documents"]:
            (doc,) = reply["documents"]
            (row,) = doc["records"]
            assert row["text"].encode() == record.data
            visible[file] = record._replace(
                namespace="eval", record_id=row["record_id"], revision=row["revision"]
            )
    return visible


def report(build: Build, records: dict[File, Record], *hits: Link, change: Site = HELPER) -> Report:
    return impact(
        build.indexes,
        dict.fromkeys(build.indexes, build.stamp),
        lambda project, path: (project, path) in records,
        records,
        change,
        build_id=BUILD,
        tests={TEST: MODULE, build.unrelated: CONTROL},
        links={HELPER: [*build.links, *hits]},
        imports=build.imports,
    )


def selection(build: Build, records: dict[File, Record], result: Report) -> Link:
    # Hosted pytest output identifies modules. Only the fixture supplies span hits.
    passed = {}
    for line in (HERE / "python-client.txt").read_text().splitlines():
        module, outcomes, _ = line.split(maxsplit=2)
        if set(outcomes) == {"."}:
            passed[module] = len(outcomes)
    (test,) = result["post_edit"]["tests"]
    assert passed == {test["target"]: 4, CONTROL: 1}
    assert test["coverage"] == "unknown_coverage" and result["gaps"] == ["unknown_coverage"]
    hit = Link("coverage", TEST, REVISION, BUILD)
    for stale in (hit._replace(source_revision="old"), hit._replace(build_id="other")):
        stale_result = report(build, records, stale)
        (unknown,) = stale_result["post_edit"]["tests"]
        assert unknown == test
        assert stale_result["gaps"] == ["stale_coverage", "unknown_coverage"]
    current = report(build, records, hit)
    (measured,) = current["post_edit"]["tests"]
    assert measured["coverage"] == "measured_coverage" and not current["gaps"]
    assert (measured["source_revision"], measured["build_id"]) == (REVISION, BUILD)
    return hit


def citations(result: Report) -> dict[str, str]:
    assert paths(result) == [
        ["service.rs", "bridge.rs"],
        ["service.rs", "shop.rs"],
        ["service.rs", "bridge.rs", "app.rs"],
        ["service.rs", "bridge.rs", "app.rs"],
    ]
    definition, constraint, decision = result["pre_edit"]
    assert [(c["kind"], c["excerpt"]) for c in result["pre_edit"]] == [
        ("definition", "retry"),
        ("constraint", CONSTRAINT),
        ("prior_decision", DECISION),
    ]
    bridge, shop, alias = [row["path"][-1] for row in result["post_edit"]["affected"]]
    assert bridge["excerpt"] == shop["excerpt"] == "retry"
    assert alias["kind"] == "import" and alias["excerpt"] == "forward"
    (test,) = result["post_edit"]["tests"]
    assert test["path"][:-1] == result["post_edit"]["affected"][0]["path"]
    assert test["path"][-1]["excerpt"] == "rerun"
    assert test["excerpt"] == "pub fn start() { rerun(); }"
    return {
        definition["evidence_ref"]: "retry() {}\n",
        constraint["evidence_ref"]: f"{CONSTRAINT}\n{DECISION}",
        decision["evidence_ref"]: DECISION,
        bridge["evidence_ref"]: "retry(); }\n",
        shop["evidence_ref"]: "retry(); }",
        alias["evidence_ref"]: "forward as rerun;\npub fn start() { rerun(); }\n",
        test["path"][-1]["evidence_ref"]: "rerun(); }\n",
        test["evidence_ref"]: "pub fn start() { rerun(); }\n",
    }


def evaluate(full: Path, binary: Path, work: Path) -> None:
    build, first = fixture()
    base, env, writer, reader = ev["configure"](full, work)
    log = Diagnostics(work / "reader.jsonl")  # type: ignore[no-untyped-call]
    reader_env = dict(env, FYRR_OBJECT_STORE_DIAGNOSTICS=str(log.path))
    rows: dict[File, dict[str, object]] = {
        file: {"id": r.root_id, "text": r.data.decode(), "readers": ["usr:ann", "usr:ben"]}
        for file, r in build.records.items()
    }

    def publish(upserts: list[dict[str, object]]) -> None:
        reply = ev["post"](w, env["EVAL_WRITER"], "documents", upserts=upserts)
        assert reply["upserted"] == len(upserts)

    def read(key: str, ref: str) -> dict[str, Any]:
        result = subprocess.run(
            [binary, "context", "read"],
            env=dict(
                os.environ, FYRR_READER=f"http://{reader}", FYRR_NAMESPACE="eval", FYRR_API_KEY=key
            ),
            input=json.dumps({"evidence_ref": ref}),
            text=True,
            capture_output=True,
            check=True,
        )
        assert not result.stderr
        reply = json.loads(result.stdout)
        (item,) = reply["items"]
        assert reply == {"items": [item]}
        return dict(item)

    ann, ben = env["EVAL_ANN"], env["EVAL_BEN"]
    with ev["serve"](base, env, "writer", writer) as w:
        publish(list(rows.values()))
        with ev["serve"]([binary, *base[1:]], reader_env, "reader", reader) as r:
            log.take()  # type: ignore[no-untyped-call]
            records = grants(r, ann, build)
            assert records.keys() == rows.keys()
            cycle = report(build, records, change=first)
            assert paths(cycle) == [["first.rs", "second.rs"]] and "cycle" in cycle["gaps"]
            result = report(build, records)
            hit = selection(build, records, result)
            expected = citations(result)
            assert len(expected) == 8
            for ref, text in expected.items():
                item = read(ann, ref)
                assert item["status"] == "ok" and item["text"] == text

            publish([dict(row, readers=["usr:ben"]) for (p, _), row in rows.items() if p == BRIDGE])
            hidden = report(build, grants(r, ann, build), hit)
            assert paths(hidden) == [["service.rs", "shop.rs"]]
            assert hidden["pre_edit"] == result["pre_edit"][:1]
            assert "access_limited" in hidden["gaps"] and not hidden["post_edit"]["tests"]
            output = json.dumps(hidden, ensure_ascii=False)
            for ref in re.findall(r'"(v1\.[A-Za-z0-9_-]+)"', output):
                output += json.dumps(fields(ref), ensure_ascii=False)
            for private in ("bridge", "forward", NOTES, CONSTRAINT, DECISION):
                assert private not in output
            bridge, shop, _ = result["post_edit"]["affected"]
            for citation in [*result["pre_edit"][1:], bridge["path"][-1]]:
                ref = citation["evidence_ref"]
                assert ref not in output
                assert read(ann, ref) == {"status": "unavailable"}
                assert read(ben, ref)["text"] == expected[ref]
            assert read(ann, shop["path"][-1]["evidence_ref"])["text"] == "retry(); }"
            counts = log.take()  # type: ignore[no-untyped-call]
            assert counts and counts.keys() <= {"GET", "HEAD", "LIST"}
            print("impact", binary.parent.name, dict(counts), file=sys.stderr)


if __name__ == "__main__":
    full = Path(os.environ["FYRR_EVAL_BINARY"])
    sibling = full.parent.parent / "reader/fyrr"
    binaries = [full]
    if override := ev["reader_override"]():
        binaries.append(override)
    elif sibling.is_file():
        binaries.append(sibling)
    (ROOT / "target").mkdir(exist_ok=True)
    for binary in binaries:
        with tempfile.TemporaryDirectory(dir=ROOT / "target") as tmp:
            evaluate(full, binary, Path(tmp))
