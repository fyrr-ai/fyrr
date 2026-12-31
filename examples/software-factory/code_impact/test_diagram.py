"""Show the runner's two views and reopen each numbered site on a local reader."""

import json
import os
import shutil
import subprocess
from dataclasses import replace
from pathlib import Path

from . import File, Link, Symbol, impact
from .diagram import Diagram, diagram
from .replay import BUILD, CONTROL, MODULE, ev, fixture, grants
from .test_impact import BRIDGE, HELPER, SERVICE, SYMBOL, TEST, fields


def test_diagram(tmp_path: Path) -> None:
    executable = shutil.which("fyrr")
    assert executable, "put a full build of fyrr on PATH"
    full = Path(executable)
    binary = ev["reader_override"](full) or full
    build, _ = fixture()
    base, env, writer, reader = ev["configure"](full, tmp_path)
    rows = {
        file: {"id": r.root_id, "text": r.data.decode(), "readers": ["usr:ann", "usr:ben"]}
        for file, r in build.records.items()
    }

    def draw(user: str, change: Symbol | set[File]) -> Diagram:
        records = grants(server, env[user], build)
        report = impact(
            build.indexes,
            dict.fromkeys(build.indexes, build.stamp),
            lambda project, path: (project, path) in records,
            records,
            change,
            build_id=BUILD,
            tests={TEST: MODULE, build.unrelated: CONTROL},
            links={HELPER: build.links},
            imports=build.imports,
            depth=2,
        )
        return diagram(report, direct=isinstance(change, Symbol))

    def reopen(user: str, ref: str) -> dict[str, str]:
        result = subprocess.run(
            [binary, "context", "read"],
            env=dict(
                os.environ,
                FYRR_READER=f"http://{reader}",
                FYRR_NAMESPACE="eval",
                FYRR_API_KEY=env[user],
            ),
            input=json.dumps({"evidence_ref": ref}),
            text=True,
            capture_output=True,
            check=True,
        )
        (item,) = json.loads(result.stdout)["items"]
        return dict(item)

    symbol, files = Symbol(SERVICE, SYMBOL), {HELPER[:2]}
    with ev["serve"](base, env, "writer", writer) as w:
        ev["post"](w, env["EVAL_WRITER"], "documents", upserts=list(rows.values()))
        with ev["serve"]([binary, *base[1:]], env, "reader", reader) as server:
            direct = draw("EVAL_ANN", symbol)
            changed = draw("EVAL_ANN", files)
            print("Direct callers", direct.text, "Changed file", changed.text, sep="\n")
            assert direct.text.splitlines() == [
                '[1] service.rs "retry"',
                '  <- confirmed_call [2] bridge.rs "retry" in [3] '
                '"rust-analyzer cargo bridge . forward()."',
                '  <- confirmed_call [4] shop.rs "retry" in [5] "shop"',
                "gaps unknown_coverage",
            ]
            assert draw("EVAL_ANN", Symbol(SERVICE, "retry")) == Diagram(
                "gaps unavailable, unknown_coverage", ()
            )
            assert '    <- import [4] app.rs "forward"' in changed.text
            assert '    <- confirmed_call [6] app.rs "rerun" in [7]' in changed.text
            assert '  <- reference [11] bridge.rs "service"' in changed.text
            assert "unrelated" not in changed.text and "unknown_coverage" in changed.text
            assert set(direct.evidence) <= set(changed.evidence)
            assert [reopen("EVAL_ANN", r)["text"].split("(")[0] for r in changed.evidence] == [
                "retry",
                "retry",
                "forward",
                "forward as rerun;\npub fn start",
                "use bridge::forward as rerun;\npub fn start",
                "rerun",
                "start",
                "retry",
                "shop",
                "pub fn retry",
                "service::retry",
            ]

            ev["post"](
                w,
                env["EVAL_WRITER"],
                "documents",
                upserts=[
                    dict(row, readers=["usr:ben"]) for (p, _), row in rows.items() if p == BRIDGE
                ],
            )
            for change in (symbol, files):
                limited = draw("EVAL_ANN", change)
                print("After revocation", limited.text, sep="\n")
                assert "access_limited" in limited.text and "shop.rs" in limited.text
                assert not any(s in limited.text for s in ("bridge", "forward", "app.rs", "rerun"))
                assert {fields(r)[2] for r in limited.evidence} == {"service.rs", "shop.rs"}
            assert draw("EVAL_BEN", files).text == changed.text
            for ref in changed.evidence:
                if fields(ref)[2] == "bridge.rs":
                    assert reopen("EVAL_ANN", ref) == {"status": "unavailable"}
                    assert reopen("EVAL_BEN", ref)["status"] == "ok"


def test_limits_and_links() -> None:
    build, _ = fixture()
    build.links.append(Link("name_match", TEST))
    build.indexes[BRIDGE].stamp = replace(build.stamp, revision="stale")
    stale = diagram(build.run(), direct=False)
    assert "omitted_link" in stale.text and "incomplete_index" in stale.text
    assert {fields(r)[2] for r in stale.evidence} == {"service.rs", "shop.rs"}
    assert "app.rs" not in stale.text and "bridge.rs" not in stale.text

    build, _ = fixture()
    bridge = (BRIDGE, "bridge.rs")
    build.records[bridge] = build.records[bridge]._replace(record_id="x" * 1024)
    omitted = diagram(build.run(), direct=False)
    assert "truncated" in omitted.text and "app.rs" not in omitted.text
    assert {fields(r)[2] for r in omitted.evidence} == {"service.rs", "shop.rs"}

    build, _ = fixture()
    build.add('čaj 🧪"\n<- [9]\x1b<script>' + "x" * 100, "service", SYMBOL)
    for i in range(20):
        build.add(f"other{i}", "service", SYMBOL)
    tree = diagram(build.run(fanout=30), direct=False)
    assert "%C4%8Daj %F0%9F%A7%AA%22%0A%3C- %5B9%5D%1B%3Cscript%3E" in tree.text
    assert "truncated" in tree.text and len(tree.text.splitlines()) == 21
    assert tree.text.count("<-") == 19 and len(tree.evidence) == 39
    assert not any(s in tree.text for s in ("<script>", "\x1b", "other19"))
