"""Compare the same visible files and reopen an impact hop on the real reader."""

import importlib
import json
import shutil
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from fyrr_client import Client
from fyrr_client.models import FetchOutput, FetchRequest

from .conftest import ROOT, WRITE_TIMEOUT, Deployment
from .test_factory_refs import context

sys.path.insert(0, str(ROOT / "examples/software-factory"))
replay = importlib.import_module("code_memory.replay")
sys.path.pop(0)
FULL = Path(shutil.which("fyrr") or "fyrr")


@pytest.fixture
def deployment(reader: Path, tmp_path: Path) -> Iterator[Deployment]:
    with replay.deployment(FULL, reader, tmp_path, "code_impact") as instance:
        yield instance


@pytest.mark.parametrize("case", ["test_change", "test_reports", "test_limits"])
def test_offline_impact(case: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    getattr(importlib.import_module("code_impact.test_impact"), case)()


@pytest.mark.parametrize("reader", replay.readers(FULL))
def test_impact(
    deployment: Deployment, reader: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    fixture = importlib.import_module("code_impact.test_impact")
    runner = importlib.import_module("code_impact.selection")
    ci = importlib.import_module("code_impact.replay")
    graph = importlib.import_module("code_scip.graph")
    packages = next((ROOT / "connectors/.venv/lib").glob("python*/site-packages"), None)
    if packages is None:
        pytest.fail("Missing connectors/.venv. Run: cd connectors && uv sync --locked --all-extras")
    monkeypatch.syspath_prepend(packages)
    syntax = importlib.import_module("code_scip.syntax")
    build = fixture.Build(replace(fixture.STAMP, revision=ci.REVISION))
    for (project, path), record in build.records.items():
        build.indexes[project].syntax[path] = syntax.syntax(path, syntax.parse(path, record.data))
    namespace = "impact-" + uuid4().hex[:12]
    files = {r.root_id: r.data.decode() for r in build.records.values()}
    assert sha256(json.dumps(files, sort_keys=True).encode()).hexdigest() == (
        "0fd2ba86a0fbb9e1a44d32b1bb3c9e8f50c9fc226f5d4faab5ccd8088ef2d186"
    )
    job = runner.ApprovedChange(
        namespace=namespace,
        indexes=build.indexes,
        heads=dict.fromkeys(build.indexes, build.stamp),
        files={file: (r.root_id, r.data) for file, r in build.records.items()},
        change=fixture.Symbol(fixture.SERVICE, fixture.SYMBOL),
        build_id=ci.BUILD,
        tests={fixture.TEST: ci.MODULE, build.unrelated: ci.CONTROL},
        links={},
        imports=build.imports,
    )
    request = runner.Request("payment-retry", change="retry-policy", stage="manual")
    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as writer,
        Client(deployment.reader_url, api_key=deployment.read_key, max_retries=0) as client,
        Client(deployment.reader_url, api_key=deployment.bob_key, max_retries=0) as bob,
    ):

        def assigned(worker: Client, req: Any) -> Any:
            return job if worker in (client, bob) and req == request else None

        def select(worker: Client, budget: int = 6144) -> Any:
            raw = runner.tests_for(worker, request, assigned, budget_bytes=budget)
            assert len(raw) <= budget
            answer = json.loads(raw)
            assert answer["advisory_only"] is True
            return answer

        writer.write(
            namespace,
            {
                "settings": {"write_api": {"open": False}},
                "upserts": [
                    {"id": k, "text": v, "readers": ["usr:ann", "usr:bob"]}
                    for k, v in files.items()
                ],
            },
        )
        page = client.fetch(
            namespace,
            {
                "documents": [{"source_id": "_api", "root_id": root} for root in files],
                "consistency": "strong",
            },
        )
        visible = {d["root_id"]: d["records"][0] for d in page["documents"]}
        assert {k: row["text"] for k, row in visible.items()} == files
        for key, record in build.records.items():
            row = visible[record.root_id]
            build.records[key] = record._replace(
                namespace=namespace, record_id=row["record_id"], revision=row["revision"]
            )
        view = graph.View(job.indexes, job.heads, lambda p, path: path in visible)
        outgoing = view.walk(fixture.TEST, depth=2)
        incoming = view.walk(fixture.HELPER, incoming=True, depth=2)
        assert [e.use[1:] for e in outgoing] == [("app.rs", (47, 52)), ("bridge.rs", (28, 33))]
        bridge, shop, app = incoming
        assert [app, bridge] == outgoing and shop.use[1:] == ("shop.rs", (34, 39))
        result = build.run()
        hop = result["post_edit"]["affected"][1]["path"][-1]
        ns, source, root, rid, rev, start = fixture.fields(hop["evidence_ref"])
        page = client.fetch(
            ns,
            {
                "source_id": source,
                "root_id": root,
                "consistency": "strong",
                "window": {"record_id": rid, "revision": rev, "start": start, "end": start + 5},
            },
        )
        assert page["documents"][0]["records"][0]["text"] == "retry"
        hits = client.query(
            namespace,
            {
                "query": "retry",
                "retrieval": "lexical",
                "consistency": "strong",
                "exclude": [{"source_id": "_api", "root_id": "service.rs"}],
            },
        )["hits"]

        answer = select(client)
        assert answer["gaps"] == ["unknown_coverage"]
        assert list(answer["tests"]) == [ci.MODULE]
        (proof,) = answer["tests"][ci.MODULE]
        assert proof["reasons"] == ["static_association"]
        assert proof["coverage"] == "unknown_coverage"
        assert proof["path"] == result["post_edit"]["tests"][0]["path"]
        assert [h["excerpt"] for h in proof["path"]] == ["retry", "retry", "rerun"]
        assert [h["caller"] for h in proof["path"][1:]] == [
            view.definitions[e.caller].symbol for e in reversed(outgoing)
        ]
        refs = [h["evidence_ref"] for h in proof["path"]] + [proof["evidence_ref"]]
        reopened = context(
            reader, deployment.reader_url, namespace, deployment.read_key, evidence_refs=refs
        )
        assert [item["text"] for item in reopened] == [
            "retry() {}\n",
            "retry(); }\n",
            "rerun(); }\n",
            "pub fn start() { rerun(); }\n",
        ]
        assert select(client, 256) == {
            "advisory_only": True,
            "gaps": ["truncated", "unknown_coverage"],
            "tests": {},
        }
        denied = {"advisory_only": True, "gaps": ["unavailable", "unknown_coverage"], "tests": {}}
        assert (
            json.loads(runner.tests_for(client, replace(request, change="other"), assigned))
            == denied
        )
        approvals = iter([job, None])
        assert json.loads(runner.tests_for(client, request, lambda *_: next(approvals))) == denied
        with (
            Client(deployment.reader_url, api_key=deployment.read_key) as retrying,
            pytest.raises(ValueError, match="max_retries=0"),
        ):
            select(retrying)

        fetch = client.fetch

        def stale_page(name: str, lookup: FetchRequest) -> FetchOutput:
            page = fetch(name, lookup)
            page["metadata"]["stale_version"] = True
            return page

        with monkeypatch.context() as patch:
            patch.setattr(client, "fetch", stale_page)
            assert select(client) == denied

        # Same bytes, changed dependency pin. Syntax alone cannot select the alias.
        original = job
        empty = replace(build.stamp, revision="")
        job = replace(original, heads={**original.heads, fixture.BRIDGE: empty})
        assert select(client) == denied
        heads = dict(job.heads)
        heads[fixture.BRIDGE] = replace(build.stamp, dependencies="new")
        job = replace(job, heads=heads)
        stale_index = select(client)
        assert not stale_index["tests"]
        assert {"incomplete_index", "unknown_coverage"} <= set(stale_index["gaps"])
        job = original

        # Only the fixture supplies span hits. The hosted check has module outcomes.
        hit = fixture.Link("coverage", fixture.TEST, ci.REVISION, ci.BUILD)
        for stale in (hit._replace(source_revision="old"), hit._replace(build_id="other")):
            job = replace(job, links={fixture.HELPER: [stale]})
            assert select(client) == dict(answer, gaps=["stale_coverage", "unknown_coverage"])
        job = replace(job, links={fixture.HELPER: [hit]})
        measured = select(client)
        (current,) = measured["tests"][ci.MODULE]
        assert current["coverage"] == "measured_coverage" and not measured["gaps"]
        assert (current["source_revision"], current["build_id"]) == (ci.REVISION, ci.BUILD)

        # A measured app path cannot account for another visible but unindexed caller.
        app_job = job
        job = replace(
            job,
            tests={**job.tests, shop.caller: "suite_shop"},
            links={fixture.HELPER: [hit, hit._replace(site=shop.caller)]},
        )
        both = select(client)
        assert not both["gaps"] and set(both["tests"]) == {ci.MODULE, "suite_shop"}
        (shop_proof,) = both["tests"]["suite_shop"]
        assert shop_proof["coverage"] == "measured_coverage"
        indexes = dict(job.indexes)
        index = indexes.pop(shop.use[0])
        for missing in (
            indexes,
            {**indexes, shop.use[0]: replace(index, syntax={}, documents={})},
            {**indexes, shop.use[0]: replace(index, syntax={"shop.rs": None})},
        ):
            job = replace(job, indexes=missing)
            assert select(client) == dict(measured, gaps=["incomplete_index", "unknown_coverage"])

        # An unreadable root gives the same answer with or without its index.
        limited = dict(measured, gaps=["access_limited", "unknown_coverage"])
        writer.write(namespace, {"patches": [{"id": "shop.rs", "readers": ["usr:bob"]}]})
        job = replace(job, indexes=app_job.indexes)
        assert select(client) == limited
        assert select(bob) == both
        job = replace(job, indexes=indexes)
        revoked = select(client)
        writer.write(namespace, {"deletes": ["shop.rs"]})
        deleted = select(bob)
        assert (revoked, deleted) == (limited, limited)
        writer.write(
            namespace,
            {
                "upserts": [
                    {"id": "shop.rs", "text": files["shop.rs"], "readers": ["usr:ann", "usr:bob"]}
                ]
            },
        )

        job = replace(app_job, change={fixture.HELPER[:2]})
        partial = select(client)
        assert list(partial["tests"]) == [ci.MODULE]
        assert [p["coverage"] for p in partial["tests"][ci.MODULE]] == [
            "measured_coverage",
            "unknown_coverage",
        ]
        assert partial["gaps"] == ["unknown_coverage"]
        job = replace(job, change={fixture.HELPER[:2], (fixture.SERVICE, "removed.rs")})
        assert select(client) == dict(partial, gaps=["unavailable", "unknown_coverage"])
        job = replace(job, change={fixture.HELPER[:2]})

        writer.write(namespace, {"patches": [{"id": "bridge.rs", "readers": ["usr:bob"]}]})
        hidden = select(client)
        assert hidden == dict(
            denied,
            gaps=["access_limited", "incomplete_index", "unknown_coverage", "unresolved_calls"],
        )
        assert select(bob) == partial
        assert context(
            reader, deployment.reader_url, namespace, deployment.read_key, evidence_ref=refs[1]
        ) == [{"status": "unavailable"}]
        writer.write(
            namespace, {"upserts": [{"id": "bridge.rs", "text": "changed", "readers": ["usr:bob"]}]}
        )
        assert select(bob) == dict(denied, gaps=["stale_source", "unknown_coverage"])

    def score(rank: list[str], excerpts: list[str]) -> tuple[float, list[str], list[str], int]:
        relevant = {"bridge.rs", "shop.rs", "app.rs"}
        precision = [
            len(set(rank[:i]) & relevant) / i for i, f in enumerate(rank, 1) if f in relevant
        ]
        return (
            round(sum(precision) / len(relevant), 3),
            sorted(relevant.difference(rank)),
            sorted(set(rank) - relevant),
            sum(len(text.encode()) for text in excerpts),
        )

    for name, text in files.items():
        (tmp_path / name).write_text(text)
    lines = subprocess.check_output(
        ["grep", "-HF", "service::retry", *files], cwd=tmp_path, text=True
    )
    grep = [line.split(":", 1) for line in lines.splitlines()]
    excerpts = [item["excerpt"] for item in result["pre_edit"]]
    for rows in result["post_edit"].values():
        for item in rows:
            excerpts.extend(hop["excerpt"] for hop in item["path"])
            if "excerpt" in item:
                excerpts.append(item["excerpt"])
    scores = {
        "impact": score(list(dict.fromkeys(p[-1] for p in fixture.paths(result))), excerpts),
        "search": score(
            [h["root_id"] for h in hits], [h["excerpt"]["text"] for h in hits if h["excerpt"]]
        ),
        "grep": score([f for f, _ in grep], [line for _, line in grep]),
    }
    suites = {site[1]: module for site, module in job.tests.items()}
    selected = {
        "impact": list(answer["tests"]),
        "search": [suites[h["root_id"]] for h in hits if h["root_id"] in suites],
        "grep": [suites[f] for f, _ in grep if f in suites],
    }
    print(scores, selected)
    assert selected == {"impact": [ci.MODULE], "search": [ci.CONTROL], "grep": []}
    assert scores["impact"][:3] == (1, [], [])
    assert scores["search"][1:3] == (["app.rs"], ["unrelated.rs"])
    assert scores["grep"][1:3] == (["app.rs"], [])
