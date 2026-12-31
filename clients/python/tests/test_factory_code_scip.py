"""Resolve only the frozen source bytes a caller can fetch in one publication."""

import json
import shutil
import sys
from collections.abc import Iterable, Iterator
from dataclasses import replace
from importlib import import_module
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client
from fyrr_client.models import FetchDocument, WriteRequest, WriteRow

from .conftest import ROOT, WRITE_TIMEOUT, Deployment

sys.path.insert(0, str(ROOT / "examples/software-factory"))
from code_memory import replay  # type: ignore[import-not-found]
from code_publication import File, Generation, Source, Unavailable  # type: ignore[import-not-found]
from code_symbols.lookup import blob_sha  # type: ignore[import-not-found]

sys.path.pop(0)

FULL = Path(shutil.which("fyrr") or "fyrr")


@pytest.fixture(params=replay.readers(FULL))
def deployment(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[Deployment]:
    # Only explicit writes may advance the publication between fetch pages.
    with replay.deployment(FULL, request.param, tmp_path, "code_scip") as instance:
        yield instance


def test_scip(deployment: Deployment, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    # Use the pinned optional grammars without adding them to the HTTP client.
    monkeypatch.syspath_prepend(ROOT / "examples/software-factory")
    packages = next((ROOT / "connectors/.venv/lib").glob("python*/site-packages"), None)
    if packages is None:
        pytest.fail("Missing connectors/.venv. Run: cd connectors && uv sync --locked --all-extras")
    monkeypatch.syspath_prepend(packages)
    monkeypatch.syspath_prepend(ROOT / "connectors/src")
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
        heads = dict.fromkeys(indexes, scip.A)

        def fetch(user: Client, paths: Iterable[str]) -> tuple[str, dict[str, bytes]]:
            lookups: list[FetchDocument] = [
                {"source_id": "_api", "root_id": path} for path in paths
            ]
            pages = [
                user.fetch(
                    namespace,
                    {"documents": lookups[start : start + 5], "consistency": "strong"},
                )
                for start in range(0, len(lookups), 5)
            ]
            (publication,) = {page["metadata"]["publication_id"] for page in pages}
            assert all(page["next_cursor"] is None for page in pages)
            return publication, {
                doc["root_id"]: doc["records"][0]["text"].encode()
                for page in pages
                for doc in page["documents"]
            }

        def query(user: Client, denied: set[str], contract: Any = scip.CONTRACT) -> Any:
            _, visible = fetch(user, files)
            assert visible == {path: data for path, data in files.items() if path not in denied}
            return scip.View(
                indexes,
                heads,
                lambda p, path: visible.get(path) == files[path],
                contract=contract,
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
        baseline = scip.View(indexes, heads, lambda p, path: True)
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

        # Change only the re-export. All five calls keep their original byte ranges.
        web = scip.WEB
        old = indexes[web]
        before, original = fetch(ann, old.syntax)
        assert original == {path: files[path] for path in old.syntax}
        calls = hidden.walk(binding, incoming=True)
        assert len({call.use for call in calls}) == 5
        refs = [e for e in hidden.edges if e.target == binding and e.kind == "reference"]
        assert len({ref.use for ref in refs}) == 7
        edited = original["public.ts"].replace(b"./generated", b"./rebound")
        row: WriteRow = {
            "id": "public.ts",
            "text": edited.decode(),
            "readers": ["usr:ann", "usr:bob"],
        }
        writer.write(namespace, {"upserts": [row]})
        after, sources = fetch(bob, old.syntax)
        assert after != before and sources == {**original, "public.ts": edited}
        assert fetch(ann, old.syntax) == (after, sources)

        # Publish the extractor's sections under one repository grant. Keep the
        # symbol map with the producer, keyed by path and immutable Git blob.
        extract = import_module("fyrr_connectors.github.code_extract").extract
        tree = {}
        symbols = {}
        for path, data in sources.items():
            meta: dict[str, Any] = {}
            sections = extract(path, data, "", meta)
            assert meta["extraction_status"] == "parsed"
            blob = blob_sha(data)
            tree[path] = File(blob, tuple(section.text for section in sections))
            symbols[path, blob] = [s["code_symbol"] for s in meta["sections"] if "code_symbol" in s]
        source = Source(tmp_path / "web")
        source.initialize(writer)
        source.access(writer, 1, ["usr:ann", "usr:bob"], minimum=1)
        source.publish(writer, 1, "b", {p: f.blob_sha for p, f in tree.items()}, tree)
        version, stage = source.status()
        assert stage is None and version.revision == "b"
        head = replace(scip.A, revision=version.revision)
        stale = scip.View({web: old}, {web: head}, lambda _, path: sources[path] == original[path])
        assert not stale.edges and not stale.definitions
        syntax = scip.load(head, sources, scip.parse)
        fallback = scip.View({web: syntax}, {web: head}, lambda _, path: path in sources)
        pins = json.loads((scip.MATRIX / "ts-rebound.json").read_bytes())
        raw = (scip.MATRIX / "ts-rebound.scip").read_bytes()
        build = head, pins, pins["ts-rebound.scip"], raw
        index = scip.load(head, sources, scip.parse, artifact=build)
        assert index.documents.keys() == sources.keys() == pins.keys() - {"ts-rebound.scip"}
        heads[web] = head
        indexes[web] = index
        files["public.ts"] = edited
        outdated = query(ann, set())
        assert not any(e.kind == "service_contract" for e in outdated.edges)
        renewed = ((web, head), *scip.CONTRACT[1:])
        current = query(ann, set(), renewed)
        assert [e for e in current.edges if e.kind == "service_contract"] == [contract]
        rebound = scip.site(current, "`rebound.js`/retry().")
        assert scip.site(current, "`generated.ts`/retry().") == binding
        assert not current.walk(binding, incoming=True, references=True)
        assert not current.walk(rebound, incoming=True)
        for ref in refs:
            assert [e for e in current.edges if e.use == ref.use] == [replace(ref, target=rebound)]
        for call in calls:
            _, path, span = call.use
            possible = replace(call, kind="possible_invocation", target=None)
            assert [e for e in fallback.edges if e.use == call.use] == [
                replace(possible, caller=None)
            ]
            # SCIP identifies the declaration, but retry = other makes dispatch uncertain.
            assert [o.symbol for o in index.documents[path][1] if o.span == span] == [
                current.definitions[rebound].symbol
            ]
            assert [e for e in current.edges if e.use == call.use] == [possible]
            assert not current.walk(call.caller)
        for key in {call.use[:2] for call in calls}:
            assert stale.coverage[key].compiler == "stale"
            assert current.coverage[key].compiler == "matched"
            assert current.coverage[key].semantic_coverage == (0, hidden.coverage[key].syntax_calls)

        def published(user: Client, generation: Generation) -> tuple[Any, dict[str, bytes]]:
            visible: dict[str, bytes] = {}
            for path in sources:
                page = source.fetch(user, writer, generation, path)
                assert page["next_cursor"] is None
                for doc in page["documents"]:
                    assert doc["root_id"] == "file:" + path
                    visible[path] = b"".join(r["text"].encode() for r in doc["records"])
            stamp = replace(head, revision=generation.revision)
            view = scip.View(
                {web: index}, {web: stamp}, lambda _, path: visible.get(path) == sources[path]
            )
            return view, visible

        live, fetched = published(bob, version)
        assert fetched == sources
        # The extractor can omit the export prefix. Join by name-token containment.
        for site in [binding, rebound, *(call.caller for call in calls)]:
            assert site in live.definitions
            _, path, (lo, hi) = site
            data = fetched[path]
            (symbol,) = [
                s
                for s in symbols[path, blob_sha(data)]
                if s["kind"] in ("function", "method")
                and s["source_span"]["start_byte"] <= lo < hi <= s["source_span"]["end_byte"]
            ]
            assert symbol["qualified_name"].split(".")[-1] == data[lo:hi].decode()
        assert [e for e in live.edges if e.target == rebound] == [
            e for e in current.edges if e.target == rebound
        ]
        source.access(writer, 2, ["usr:ann"], minimum=1)
        restricted, stage = source.status()
        assert stage is None
        with pytest.raises(Unavailable):
            published(ann, version)
        with pytest.raises(Unavailable):
            published(bob, restricted)
        retained, _ = published(ann, restricted)
        assert vars(retained) == vars(live)

        shared = query(bob, private, renewed)
        assert scip.site(shared, "`rebound.js`/retry().") == rebound
        writer.write(namespace, {"patches": [{"id": "rebound.js", "readers": ["usr:ann"]}]})
        denied = query(bob, private | {"rebound.js"}, renewed)
        assert "rebound.js" not in repr(vars(denied))
        assert not any(e.kind == "service_contract" for e in denied.edges)
        assert vars(query(ann, set(), renewed)) == vars(current)
        for call in calls:
            assert [e for e in denied.edges if e.use == call.use] == [
                replace(call, kind="possible_invocation", target=None)
            ]
        writer.write(namespace, {"patches": [{"id": path, "readers": []} for path in private]})
        assert vars(query(ann, private, renewed)) == vars(shared)

        # Lose the first acknowledgement while removing both the export and its target.
        remaining = {p: f for p, f in tree.items() if p not in ("public.ts", "rebound.js")}
        expected = {p: f.blob_sha for p, f in remaining.items()}
        write = writer.write

        def interrupt(namespace: str, request: WriteRequest) -> None:
            assert write(namespace, request)["deleted"] == 1
            raise httpx.ReadError("lost reply")

        with patch.object(writer, "write", interrupt), pytest.raises(httpx.ReadError):
            source.publish(writer, 2, "c", expected, remaining, limit=1)
        assert source.status() == (restricted, "write")
        with pytest.raises(Unavailable):
            published(ann, restricted)
        source.publish(writer, 2, "c", expected, remaining, limit=1)
        with pytest.raises(Unavailable):
            published(ann, restricted)
        repaired, stage = source.status()
        assert stage is None and repaired.revision == "c"
        obsolete, fetched = published(ann, repaired)
        assert fetched == {path: sources[path] for path in remaining}
        assert not obsolete.edges and not obsolete.definitions
        assert obsolete.coverage[web, "app.ts"].compiler == "stale"
