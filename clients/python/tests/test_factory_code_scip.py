"""Resolve only the frozen source bytes a caller can fetch in one publication."""

import shutil
import sys
from collections.abc import Iterator
from importlib import import_module
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from fyrr_client import Client
from fyrr_client.models import FetchDocument, WriteRow

from .conftest import ROOT, WRITE_TIMEOUT, Deployment

sys.path.insert(0, str(ROOT / "examples/software-factory"))
from code_memory import replay  # type: ignore[import-not-found]

sys.path.pop(0)

FULL = Path(shutil.which("fyrr") or "fyrr")


@pytest.fixture(params=replay.readers(FULL))
def deployment(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Deployment]:
    # Only explicit writes may advance the publication between fetch pages.
    with replay.deployment(FULL, request.param, tmp_path, "code_scip") as instance:
        yield instance


def test_scip(deployment: Deployment, monkeypatch: pytest.MonkeyPatch) -> None:
    # Use the pinned optional grammars without adding them to the HTTP client.
    monkeypatch.syspath_prepend(ROOT / "examples/software-factory")
    packages = next((ROOT / "connectors/.venv/lib").glob("python*/site-packages"), None)
    if packages is None:
        pytest.fail("Missing connectors/.venv. Run: cd connectors && uv sync --locked --all-extras")
    monkeypatch.syspath_prepend(packages)
    scip = import_module("code_scip.test_graph")
    namespace = "scip-" + uuid4().hex
    files = {
        p.relative_to(folder).as_posix(): p.read_bytes()
        for folder in (scip.MATRIX, scip.FIX / "chain")
        for p in folder.rglob("*")
        if p.suffix in scip.GRAMMARS
    }
    files.update({path: data for path, data, _, _ in scip.probes()})
    files["openapi.json"] = scip.SCHEMA
    private = {"bridge.rs", *(path for path in files if path.endswith(".py"))}
    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as writer,
        Client(deployment.reader_url, api_key=deployment.read_key) as ann,
        Client(deployment.reader_url, api_key=deployment.bob_key) as bob,
    ):
        rows: list[WriteRow] = [
            {
                "id": path,
                "text": data.decode(),
                "readers": ["usr:ann"] if path in private else ["usr:ann", "usr:bob"],
            }
            for path, data in files.items()
        ]
        writer.write(namespace, {"settings": {"write_api": {"open": False}}, "upserts": rows})
        indexes = scip.matrix() | scip.chain()

        def query(user: Client, denied: set[str]) -> Any:
            lookups: list[FetchDocument] = [
                {"source_id": "_api", "root_id": path} for path in files
            ]
            pages = [
                user.fetch(
                    namespace,
                    {"documents": lookups[start : start + 5], "consistency": "strong"},
                )
                for start in range(0, len(lookups), 5)
            ]
            assert len({page["metadata"]["publication_id"] for page in pages}) == 1
            assert all(page["next_cursor"] is None for page in pages)
            visible = {
                doc["root_id"]: doc["records"][0]["text"].encode()
                for page in pages
                for doc in page["documents"]
            }
            assert visible == {path: data for path, data in files.items() if path not in denied}
            return scip.View(
                indexes,
                dict.fromkeys(indexes, scip.A),
                lambda p, path: visible.get(path) == files[path],
                contract=scip.CONTRACT,
            )

        graph = query(ann, set())
        start = scip.site(graph, " start().")
        end = scip.site(graph, " retry().")
        assert [e.target for e in graph.walk(start, depth=2)] == [
            scip.site(graph, " forward()."),
            end,
        ]
        assert graph.coverage[scip.SYNTAX, "calls.rs"].syntax_coverage == (2, 4)
        assert graph.coverage[scip.WEB, "app.ts"].semantic_coverage == (2, 5)
        assert graph.coverage[scip.API, "service.py"].semantic_coverage == (1, 3)
        assert graph.coverage[scip.API, "api/m.py"].semantic_coverage == (2, 3)
        for path, _, _, spans in scip.probes():
            uses = [e for e in graph.edges if e.use[:2] == (scip.SYNTAX, path)]
            assert [e.use[2] for e in uses] == spans
            assert all(e.target is None and e.kind == "possible_invocation" for e in uses)
        run = scip.site(graph, "c:@F@run#&$@S@Service#")
        assert [graph.definitions[e.target].symbol for e in graph.walk(run)] == [
            "c:@S@Client@F@retry#I#S",
            "c:@S@Client@F@retry#d#S",
        ]
        binding = scip.site(graph, "`generated.ts`/retry().")
        handler = scip.site(graph, "service/retry().")
        (contract,) = [e for e in graph.edges if e.kind == "service_contract"]
        assert (contract.caller, contract.target) == (binding, handler)
        assert contract in graph.walk(handler, incoming=True, references=True)

        # Remove each grant separately, keeping the other two available.
        writer.write(namespace, {"patches": [{"id": "openapi.json", "readers": []}]})
        no_schema = query(ann, {"openapi.json"})
        baseline = scip.View(indexes, dict.fromkeys(indexes, scip.A), lambda p, path: True)
        assert vars(no_schema) == vars(baseline)
        writer.write(
            namespace,
            {
                "patches": [
                    {"id": "openapi.json", "readers": ["usr:ann", "usr:bob"]},
                    {"id": "generated.ts", "readers": []},
                ]
            },
        )
        no_client = query(ann, {"generated.ts"})
        assert "generated.ts" not in repr(vars(no_client))
        assert not any(e.kind == "service_contract" for e in no_client.edges)
        writer.write(
            namespace,
            {
                "patches": [
                    {"id": "generated.ts", "readers": ["usr:ann", "usr:bob"]},
                ]
            },
        )
        assert vars(query(ann, set())) == vars(graph)
        hidden = query(bob, private)
        assert not any(e.kind == "service_contract" for e in hidden.edges)
        assert not hidden.walk(start, depth=2, references=True)
        assert not hidden.walk(end, depth=2, incoming=True, references=True)
        assert all(
            word not in repr(vars(hidden)) for word in ("bridge", "service.py", "scip-python")
        )
        writer.write(namespace, {"patches": [{"id": path, "readers": []} for path in private]})
        assert vars(query(ann, private)) == vars(hidden)
