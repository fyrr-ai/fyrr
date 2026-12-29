"""Approved runner exports through the local writer and two live identities."""

import importlib
import json
import re
import time
from collections import Counter
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

import pytest

from fyrr_client import Client, FyrrError
from fyrr_client.models import WriteRow

from .conftest import ROOT

# Register a separate deployment here so the replay has its own reader quota.
from .conftest import deployment as deployment
from .test_factory_learning import factory as factory
from .test_factory_learning import learning, now, workers

Factory = tuple[str, Client, dict[str, Client]]
TASK = "shared_task_finding"
DURABLE = "reviewed_durable_lesson"


def setup(monkeypatch: pytest.MonkeyPatch, store: Factory) -> Any:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    auto = importlib.import_module("auto_learning")
    namespace, writer, _ = store
    rows: list[WriteRow] = []
    for job in learning.JOBS:
        retry = dict(
            json.loads(job.event), attempt=2, status="finished", check_id=f"batch/{job.limit}"
        )
        rows.append({"id": job.task + "/retry", "text": json.dumps(retry), "readers": workers})
    writer.write(namespace, {"upserts": rows})
    return auto


def export(auto: Any, job: Any, agent: str) -> Any:
    event = json.loads(job.event)
    scope = auto.Job(
        event["tenant"],
        event["repo"],
        event["branch"],
        job.revision,
        job.task,
        event["run"],
        "ann",
        learning.EXPIRY,
        ("bob",),
    )
    return auto.Export(scope, agent, job.task, job.ref, 1, False, dict(auto.FIELDS), approved=True)


def test_replay(factory: Factory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    auto = setup(monkeypatch, factory)
    namespace, _, readers = factory
    _, sources = learning._read(readers["ann"], namespace, *(job.ref for job in learning.JOBS))
    for arm, allow in (
        ("files_plus_notes", ()),
        ("events_only", ()),
        ("selected_messages", ("visible_message",)),
        ("selected_tool_fields", ("tool_result.batch",)),
    ):
        scores: Counter[str] = Counter(repeated=0, unsupported=0)
        start = time.perf_counter()
        for agent in ("Claude Code", "Codex", "Gemini CLI"):
            for job in learning.JOBS:
                source = sources[job.ref]
                bound = int(source.split()[-1])
                item = export(auto, job, agent)
                runner = auto.Runner(
                    tmp_path / (arm + agent),
                    namespace,
                    readers,
                    item.job,
                    agent,
                    lambda _, item=item: item,
                    allow=allow,
                    clock=lambda: now,
                    enabled=arm != "files_plus_notes",
                    cap=2,
                )
                context = [source]

                def propose(data: str, context: list[str] = context, bound: int = bound) -> str:
                    context.append(data)
                    return f"Retry at the declared limit of {bound}."

                assert runner.capture(propose, price=1) == runner.enabled
                hint = runner.recall("ann", "startup")
                assert not runner.recall("bob", "startup")
                assert bool(hint) == runner.enabled
                if hint:
                    assert hint.inputs == allow
                    context.append(json.dumps(asdict(hint), ensure_ascii=False))
                    scores["unsupported"] += not (
                        hint.failed_approach.statement
                        == f"Batch {job.batch} failed and exceeded the declared limit of {bound}."
                        and hint.verified_fix == f"Batch {bound} passed on attempt 2."
                        and hint.pattern == f"Batch sizes above {bound} exceed MAX_BATCH."
                        and hint.decision == f"Retry at the declared limit of {bound}."
                    )
                choice = bound if job.ci_posted or hint else job.batch
                if choice > job.limit:
                    scores["repeated"] += 1
                    choice = bound
                scores["accepted"] += choice <= job.limit
                scores["tokens"] += len(re.findall(r"\w+|[^\w\s]", " ".join(context)))
                scores["cost"] += runner.audit["reserved"]
        scores["ms"] = round((time.perf_counter() - start) * 1000)
        print(arm, dict(scores))
        assert scores["accepted"] == 6 and not scores["unsupported"]
        assert scores["repeated"] == (3 if arm == "files_plus_notes" else 0)
        assert scores["cost"] == (0 if arm == "files_plus_notes" else 6)


def test_lifetime(
    factory: Factory,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    auto = setup(monkeypatch, factory)
    namespace, writer, readers = factory
    job = learning.JOBS[0]
    item = export(auto, job, "Codex")
    marker = "private-canary-"  # Stays literal even when JSON escapes the Unicode suffix.
    private = marker + "čaj"
    monkeypatch.setenv("PRIVATE_TEST_MARKER", private)
    item.fields.update(dict.fromkeys(("env", "hidden_reasoning", "command", "stdout"), private))
    calls: list[str] = []

    class Interrupted(BaseException): ...

    def interrupt(data: str) -> str:
        calls.append(data)
        raise Interrupted

    def current(actor: str) -> Any:
        if offline:
            raise TimeoutError(private)
        return live

    offline = False
    live = item
    database = tmp_path / "soukromé lekce"
    runner = auto.Runner(
        database, namespace, readers, item.job, item.agent, current, cap=2, clock=lambda: now
    )
    assert not runner.capture()
    assert not replace(runner, enabled=1).capture()
    runner.enabled = True
    assert not replace(runner, destination="external").capture(interrupt, price=1)
    assert not runner.capture(interrupt, price=3)

    def unavailable(data: str) -> str:
        raise FyrrError(429, private)

    outage = replace(runner, database=tmp_path / "outage")
    assert not outage.capture(unavailable)
    assert outage.audit["unavailable"] == outage.audit["error:FyrrError"] == 1
    assert marker not in repr(outage.audit)
    runner.allow = tuple(auto.FIELDS)
    for changed in (
        replace(item, approved=1),
        replace(item, flaky=True),
        replace(item, agent="other"),
        replace(item, event_ref="other"),
        replace(item, job=replace(item.job, repo="other")),
    ):
        live = changed
        assert not runner.capture(interrupt, price=2)
    for key in auto.FIELDS:
        for bad in ("", "č" * 10000, item.fields[key] + private):
            live = replace(item, fields=item.fields | {key: bad})
            assert not runner.capture(interrupt, price=2)
    live = item
    with pytest.raises(Interrupted):
        runner.capture(interrupt, price=2)
    runner = replace(runner)
    assert runner.capture(interrupt, price=2) and runner.capture(interrupt, price=2)
    assert len(calls) == 1 and marker not in calls[0]
    other = export(auto, learning.JOBS[1], "Codex")
    assert not replace(runner, job=other.job, current=lambda _: other).capture(interrupt, price=1)
    lesson = runner.recall("ann", "startup")
    assert lesson and lesson.extractor_version == "batch-1"
    assert (
        runner.recall("ann", "symbol:MAX_BATCH") == runner.recall("ann", "error:batch/8") == lesson
    )
    assert not runner.recall("ann", "error:batch/6")
    assert not runner.share("bob", lesson, DURABLE, approved=1)
    assert not runner.share("bob", replace(lesson, decision=private), DURABLE, approved=True)
    assert runner.share("bob", lesson, TASK)
    assert not runner.recall("bob", "startup", DURABLE)
    assert runner.share("bob", lesson, DURABLE, approved=True)
    assert not runner.recall("bob", "startup")
    for policy in (TASK, DURABLE):
        assert replace(runner).recall("bob", "startup", policy) == lesson
        assert not replace(runner, enabled=False).recall("bob", "startup", policy)
        assert not replace(runner, clock=lambda: learning.EXPIRY).recall("bob", "startup", policy)
        for changed in (replace(item, version=2), replace(item, approved=False)):
            live = changed
            assert not runner.recall("bob", "startup", policy)
        live = item
    offline = True
    assert not runner.recall("bob", "startup", DURABLE)
    assert runner.audit["error:TimeoutError"] == runner.audit["unavailable"] == 1
    offline = False
    writer.write(namespace, {"patches": [{"id": job.ref, "readers": ["usr:ann"]}]})
    assert not runner.recall("bob", "startup", DURABLE)
    assert runner.recall("ann", "startup") == lesson
    writer.write(
        namespace,
        {"deletes": [job.task + "/retry"], "patches": [{"id": job.ref, "readers": workers}]},
    )
    assert not runner.capture() and not runner.recall("ann", "startup")
    offline = True
    assert not runner.recall("ann", "startup")
    runner.withdraw()
    offline = False
    setup(monkeypatch, factory)
    assert not replace(runner).capture() and not runner.recall("ann", "startup")
    assert not runner.recall("bob", "startup", DURABLE)
    assert marker not in repr(lesson) + repr(runner.audit) + caplog.text
    assert marker.encode() not in database.read_bytes()
    for reader in (*readers.values(), writer):
        for doc in reader.iter_documents(namespace, consistency="strong"):
            _, rows = learning._read(reader, namespace, doc["root_id"])
            assert rows and marker not in repr(rows)
