"""Replay a task against two local source files and their published copies."""

import inspect
import json
import shutil
import subprocess
import sys
from collections import Counter
from collections.abc import Iterator
from dataclasses import replace
from importlib import import_module
from pathlib import Path
from time import perf_counter, time
from typing import Protocol
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client
from fyrr_client.models import WriteRow

from . import conftest
from .conftest import ROOT, WRITE_TIMEOUT, Deployment

sys.path.insert(0, str(ROOT / "examples/software-factory/refs"))
try:
    refs = import_module("factory_refs")
finally:
    sys.path.pop(0)


class Ref(Protocol):
    @property
    def root(self) -> str: ...


@pytest.fixture
def deployment() -> Iterator[Deployment]:
    # Keep the CLI and worker requests off the shared deployment's quota.
    yield from inspect.unwrap(conftest.deployment)()


def context(binary: Path, url: str, ns: str, key: str, **body: object) -> list[dict[str, str]]:
    search = "question" in body
    result = subprocess.run(
        [binary, "context", *([] if search else ["read"])],
        env={"FYRR_READER": url, "FYRR_NAMESPACE": ns, "FYRR_API_KEY": key},
        input=json.dumps(body).encode(),
        capture_output=True,
        timeout=20,
        check=True,
    )
    entries: list[dict[str, str]] = json.loads(result.stdout)["hits" if search else "items"]
    return entries


class CountRequests(httpx.HTTPTransport):
    def __init__(self, published: dict[str, str]) -> None:
        super().__init__()
        self.calls: Counter[tuple[str, str]] = Counter()
        self.initial = published
        self.published: dict[str, str] = {}
        self.changed: Counter[str] = Counter()
        self.sizes: list[int] = []
        self.edits = 0

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        namespace, operation = request.url.path.split("/")[-2:]
        self.calls[namespace, operation] += 1
        if operation == "fetch":
            self.sizes.append(len(json.loads(request.content)["documents"]))
        response = super().handle_request(request)
        body = json.loads(response.read())
        self.edits += int(body.get("document_changed", False))
        publication: str = body["metadata"]["publication_id"]
        initial = self.initial.setdefault(namespace, publication)
        if operation == "fetch" and self.published.get(namespace, initial) != publication:
            self.changed[namespace] += 1
        self.published[namespace] = publication
        return response


def test_factory_refs(deployment: Deployment, tmp_path: Path) -> None:
    scope = refs.Scope("tenant", "org/repo", "task-1", "v1", time() - 60, time() + 3600)
    decisions, reviews = ("refs-" + uuid4().hex[:12] for _ in range(2))
    limits = {decisions: 3, reviews: 2}
    calls: Counter[str] = Counter()
    seconds: dict[str, float] = {"fyrr": 0.0, "direct": 0.0}
    published: dict[str, str] = {}
    ann_http, bob_http = CountRequests(published), CountRequests(published)
    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as writer,
        Client(
            deployment.reader_url, api_key=deployment.read_key, transport=ann_http, max_retries=0
        ) as ann,
        Client(
            deployment.reader_url, api_key=deployment.bob_key, transport=bob_http, max_retries=0
        ) as bob,
    ):
        users = {ann: "usr:ann", bob: "usr:bob"}
        assignments = dict.fromkeys(users, scope)
        sources = {ns: tmp_path / f"Čtení {ns}.json" for ns in limits}

        def row(index: int, text: str) -> WriteRow:
            return {
                "id": f"entry-{index}",
                "text": text,
                "readers": list(users.values()),
                "task_key": scope.task,
                "project": scope.repo,
                "active": True,
                "updated_at": f"2026-01-{index:02}T00:00:00Z",
            }

        def publish(ns: str, rows: list[WriteRow]) -> None:
            sources[ns].write_text(json.dumps(rows))
            writer.write(ns, {"upserts": rows})

        items = [row(4, "📦 Čaj"), row(3, "Private"), row(2, "Old decision"), row(1, "Extra")]
        items[0]["id"] = "účtenka 📦"
        notes = [row(2, "Test evidence"), row(1, "📦 " * 600 + "faktura " + "A" * 13000)]
        for ns in limits:
            writer.write(
                ns,
                {
                    "settings": {
                        "write_api": {"open": False},
                        "attributes": {"task_key": "string", "active": "bool"},
                    }
                },
            )
        publish(decisions, items)
        publish(reviews, notes)

        def source(worker: Client, ns: str, mode: str) -> list[WriteRow]:
            calls[mode] += 1
            rows: list[WriteRow] = json.loads(sources[ns].read_text())
            return [
                r
                for r in rows
                if (mode == "live" or r["active"])
                and users[worker] in r["readers"]
                and r["task_key"] == scope.task
                and r["project"] == scope.repo
            ]

        def grants(worker: Client, ns: str, batch: tuple[Ref, ...]) -> set[Ref] | None:
            try:
                allowed = {r["id"] for r in source(worker, ns, "live")}
            except FileNotFoundError:
                if worker is ann:
                    return None
                raise
            return {r for r in batch if r.root in allowed}

        runner = refs.Handoff(scope, limits, assignment=assignments.get, live=grants)
        with pytest.raises(ValueError):
            refs.Handoff(scope, dict.fromkeys(limits, 3), assignment=assignments.get, live=grants)

        def compare(worker: Client) -> tuple[str, ...]:
            # Time and count the paired runs separately from the CLI compatibility probes.
            http = ann_http.calls.total() + bob_http.calls.total()
            live = calls["live"]
            start = perf_counter()
            actual: tuple[str, ...] = runner.read(worker)
            seconds["fyrr"] += perf_counter() - start
            calls["paired_http"] += ann_http.calls.total() + bob_http.calls.total() - http
            calls["paired_live"] += calls["live"] - live
            start = perf_counter()
            direct: list[str] = []
            for ns, limit in limits.items():
                try:
                    direct.extend(r["text"][:320] for r in source(worker, ns, "direct")[:limit])
                except FileNotFoundError:
                    calls["failed_direct"] += 1
            seconds["direct"] += perf_counter() - start
            assert actual == tuple(direct)
            return actual

        for worker in (ann, bob, ann, bob, ann):
            assert len(compare(worker)) == 5
        # Maintenance may publish a new version even on a frozen task.
        for ns in limits:
            assert ann_http.calls[ns, "query"] == 1 + ann_http.changed[ns]
            assert bob_http.calls[ns, "query"] == bob_http.changed[ns]
            assert ann_http.calls[ns, "fetch"] == bob_http.calls[ns, "fetch"] == 2
        assert ann_http.sizes == bob_http.sizes == [3, 2, 3, 2]
        assert runner.counts["original_search"] == 2
        assert runner.counts["revalidation"] == 8
        assert runner.counts["reuse"] == 8 - ann_http.changed.total() - bob_http.changed.total()
        assert sum(len(batch.tokens) for batch in runner._saved.values()) == 5
        for batch in runner._saved.values():
            for token in batch.tokens:
                assert "Private" not in repr(refs.Location.decode(token))

        full = shutil.which("fyrr")
        assert full
        binaries = [Path(full)]
        reader = Path(full).parent.parent / "reader/fyrr"
        if Path(full).parent.name == "full" and reader.is_file():
            binaries.append(reader)
        tokens = runner._saved[decisions].tokens
        for binary in binaries:
            hit = context(
                binary, deployment.reader_url, decisions, deployment.read_key, question="Čaj"
            )[0]
            token = hit["evidence_ref"]
            assert token == tokens[0]
            assert runner.read(bob, evidence_ref=token) == ("📦 Čaj",)
            opened = context(
                binary, deployment.reader_url, decisions, deployment.bob_key, evidence_refs=tokens
            )
            assert [item["text"] for item in opened] == [r["text"] for r in items[:3]]

        assert bob_http.calls[decisions, "fetch"] == 2 + len(binaries)
        assert bob_http.calls[reviews, "fetch"] == 2
        # A match later in the same record cannot extend the approved excerpt.
        later = context(
            Path(full), deployment.reader_url, reviews, deployment.read_key, question="faktura"
        )[0]
        offset = refs.Location.decode(later["evidence_ref"]).start
        assert offset > 320 and notes[1]["text"][offset:].startswith(later["excerpt"])
        assert runner.read(bob, evidence_ref=later["evidence_ref"]) == ()
        with pytest.raises(ValueError, match="namespace"):
            runner._saved[decisions].references(reviews)
        location = refs.Location.decode(tokens[0])
        assert runner.read(bob, evidence_ref=location._replace(namespace="other").encode()) == ()
        for invalid in ("", tokens[0][3:], tokens[0] + "="):
            with pytest.raises(ValueError):
                runner.read(bob, evidence_ref=invalid)

        before = bob_http.calls.copy()
        for field in ("tenant", "repo", "task", "input_version", "expires", "valid_from"):
            assignments[bob] = replace(scope, **{field: "different"})
            assert runner.read(bob) == ()
        del assignments[bob]
        assert runner.read(bob, evidence_ref=tokens[0]) == ()
        assert bob_http.calls == before
        expired = replace(scope, expires=time() - 1)
        assignments[bob] = expired
        assert refs.Handoff(expired, limits, assignment=assignments.get, live=None).read(bob) == ()
        assignments[bob] = scope

        items[1]["readers"] = ["usr:ann"]
        publish(decisions, items)
        assert "Private" not in compare(bob)
        assert bob_http.calls[decisions, "query"] == before[decisions, "query"] + 1
        assert "Private" in compare(ann)

        items[2]["text"] = "Amended"
        publish(decisions, items)
        assert "Amended" in compare(bob)
        assert bob_http.edits == 1
        assert bob_http.calls[decisions, "query"] == before[decisions, "query"] + 2
        assert "Private" in compare(ann)
        for binary in binaries:
            opened = context(
                binary, deployment.reader_url, decisions, deployment.bob_key, evidence_refs=tokens
            )
            assert opened[0]["text"] == "📦 Čaj"
            assert opened[1:] == [{"status": "unavailable"}, {"status": "changed"}]
        assert runner.read(bob, evidence_ref=tokens[1]) == ()
        assert runner.read(bob, evidence_ref=tokens[2]) == ()

        # A separate correction leaves the old quotation's record revision intact.
        items[2]["active"] = False
        items.insert(0, row(5, "Correction"))
        publish(decisions, items)
        assert compare(bob)[0] == "Correction"
        assert bob_http.calls[decisions, "query"] == bob_http.changed[decisions]

        # A newer, restricted correction leaves the shared decision active.
        items.insert(0, {**row(6, "Restricted correction"), "readers": ["usr:ann"]})
        publish(decisions, items)
        assert compare(bob)[0] == "Correction"
        assert compare(ann)[0] == "Restricted correction"
        restricted = runner._refreshed[ann][decisions].tokens[0]
        for binary in binaries:
            assert context(
                binary,
                deployment.reader_url,
                decisions,
                deployment.bob_key,
                evidence_ref=restricted,
            ) == [{"status": "unavailable"}]
        assert runner.read(bob, evidence_ref=restricted) == ()

        assert bob_http.calls[reviews, "query"] == bob_http.changed[reviews]
        queries = bob_http.calls[reviews, "query"]

        # Live withdrawal precedes its publication. The reader can still see this record.
        notes[0]["readers"] = ["usr:ann"]
        sources[reviews].write_text(json.dumps(notes))
        assert "Test evidence" not in compare(bob)
        assert bob_http.calls[reviews, "query"] == queries + 1

        sources[reviews].unlink()
        assert len(compare(bob)) == 3
        assert len(compare(ann)) == 3
        assert calls["failed_direct"] == 2
        # Each worker reuses their own refreshed batch until the next publication.
        assert bob_http.calls[decisions, "query"] == bob_http.changed[decisions]
        assert ann_http.calls[decisions, "query"] == 1 + ann_http.changed[decisions]
        assert set(runner.counts) == {
            "original_search",
            "reuse",
            "revalidation",
            "rejection",
            "fallback",
            "refresh",
        }
        assert runner.counts["refresh"] == runner.counts["fallback"] >= 4
        assert calls["direct"] == 30
        print(
            f"fyrr {calls['paired_http']} HTTP + {calls['paired_live']} live "
            f"in {seconds['fyrr']:.6f}s, "
            f"direct {calls['direct']} in {seconds['direct']:.6f}s"
        )
