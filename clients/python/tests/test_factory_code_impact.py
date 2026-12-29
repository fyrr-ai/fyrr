"""Compare the same visible files and reopen an impact hop on the real reader."""

import importlib
import subprocess
from pathlib import Path
from uuid import uuid4

import pytest

from fyrr_client import Client

from .conftest import ROOT, WRITE_TIMEOUT, Deployment


@pytest.mark.parametrize("case", ["test_change", "test_reports", "test_limits"])
def test_offline_impact(case: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    getattr(importlib.import_module("code_impact.test_impact"), case)()


def test_impact(deployment: Deployment, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    fixture = importlib.import_module("code_impact.test_impact")
    build = fixture.Build()
    namespace = "impact-" + uuid4().hex[:12]
    files = {r.root_id: r.data.decode() for r in build.records.values()}
    with Client(
        deployment.reader_url,
        deployment.writer_url,
        api_key=deployment.admin_key,
        timeout=WRITE_TIMEOUT,
    ) as client:
        client.write(namespace, {"upserts": [{"id": k, "text": v} for k, v in files.items()]})
        for key, record in build.records.items():
            doc = client.fetch(
                namespace, {"source_id": "_api", "root_id": record.root_id, "consistency": "strong"}
            )["documents"][0]
            (row,) = doc["records"]
            build.records[key] = record._replace(
                namespace=namespace, record_id=row["record_id"], revision=row["revision"]
            )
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
    print(scores)
    assert scores["impact"][:3] == (1, [], [])
    assert scores["search"][1:3] == (["app.rs"], ["unrelated.rs"])
    assert scores["grep"][1:3] == (["app.rs"], [])
