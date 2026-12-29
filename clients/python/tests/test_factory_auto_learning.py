"""Approved runner exports through the local writer and two live identities."""

import importlib
import inspect
import json
import re
import sys
import time
from collections import Counter
from collections.abc import Iterator
from dataclasses import asdict, replace
from hashlib import sha256
from io import StringIO
from pathlib import Path
from shlex import quote
from typing import Any
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client, FyrrError
from fyrr_client.models import WriteRow

from . import conftest
from .conftest import ROOT, Deployment
from .test_factory_learning import factory as factory
from .test_factory_learning import learning, now, workers
from .test_factory_memory_review import cite, reader_binaries

Factory = tuple[str, Client, dict[str, Client]]
TASK = "shared_task_finding"
DURABLE = "reviewed_durable_lesson"


@pytest.fixture(params=reader_binaries(), ids=lambda binary: "reader" if binary else "full")
def deployment(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[Deployment]:
    # Keep one publication across the owner and recipient reads. Only this
    # deployment's temporary config changes, before the writer starts.
    start = tmp_path / "start"
    log = tmp_path / "reader.jsonl"
    binary = quote(str(request.param or "fyrr"))
    guide = (ROOT / "examples/guides/start").read_text()
    settings = """cat >>"$FYRR_CONFIG" <<'EOF'
[writer.serve]
maintenance = false
EOF
"""
    reader = f"FYRR_OBJECT_STORE_DIAGNOSTICS={quote(str(log))} {binary} reader serve"
    assert "fyrr config check" in guide and "fyrr reader serve" in guide
    start.write_text(
        guide.replace("fyrr config check", settings + "fyrr config check").replace(
            "fyrr reader serve", reader
        )
    )
    monkeypatch.setattr(
        conftest, "START", conftest.START.replace("examples/guides/start", quote(str(start)))
    )
    statuses: Counter[int] = Counter()
    send = httpx.HTTPTransport.handle_request

    def count(transport: httpx.HTTPTransport, request: httpx.Request) -> httpx.Response:
        response = send(transport, request)
        statuses[response.status_code] += 1
        return response

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", count)
    yield from inspect.unwrap(conftest.deployment)()
    methods = Counter(json.loads(line)["method"] for line in log.read_bytes().splitlines())
    print("HTTP", dict(statuses), "reader storage", dict(methods))
    assert statuses and not statuses[429]
    assert methods and methods.keys() <= {"GET", "HEAD", "LIST", "LIST_OFFSET", "LIST_DELIMITER"}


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


def test_reviewed_pickup(factory: Factory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    auto = importlib.import_module("auto_learning")
    code = importlib.import_module("code_memory")
    publication = importlib.import_module("code_publication")
    decisions = importlib.import_module("decisions.reviewed")
    brief = importlib.import_module("working_brief")
    ns, writer, readers = factory
    batch = learning.JOBS[0]
    item = export(auto, batch, "Codex")
    start = int(time.time())
    job = replace(item.job, tenant=ns, expires_at=start + 3600)
    window = cite(readers["ann"], ns, batch.ref)["window"]
    assert window
    evidence = importlib.import_module("refs.factory_refs").EvidenceRef(
        "_api", batch.ref, window["record_id"], window["revision"], 0, len(batch.source)
    )
    plan = importlib.import_module("cross_client_recovery").Recovery(
        job, job.assignment, 2, 1, f"batch/{batch.limit}", ns, (evidence,)
    )
    (ref,) = plan.check()["evidence_refs"]
    item = replace(item, job=job, source_ref=ref)
    branch = brief.Branch(
        tmp_path, ns, job.task, plan.run, job.branch, job.author, 2, job.expires_at, {ref: evidence}
    )
    policy = importlib.import_module("task_memory").TaskMemory(
        writer,
        "task-memory-" + ns,
        "usr:admin",
        tmp_path / "policy",
        lambda current: current == job,
        lambda _, actor, key: actor in readers and key in (job.repo, ref),
    )
    policy.setup()
    team = ["usr:admin", *workers]
    rows: list[WriteRow] = [
        {"id": branch.assignment(user), "text": "assigned", "readers": ["usr:" + user]}
        for user in readers
    ]
    rows.append({"id": ref, "text": batch.source, "readers": team})
    for attempt, size in enumerate((batch.batch, batch.limit), 1):
        check = replace(plan, attempt=attempt, check_id=f"batch/{size}")
        assert check.approve(policy)
        result = brief.check_event.run_check(
            [sys.executable, "-c", f"raise SystemExit({size} > {batch.limit})"],
            store=tmp_path,
            principal=job.author,
            job=check.check(),
            retry_seconds=600,
        )
        assert result == (1 if attempt == 1 else 0)
        event = brief.check_event.latest(
            tmp_path, principal=job.author, tenant=ns, task=job.task, run=plan.run, attempt=attempt
        )
        assert event
        root = job.task if attempt == 1 else job.task + "/retry"
        rows.append({"id": root, "text": json.dumps(event), "readers": workers})
    writer.write(ns, {"upserts": rows})

    runner = auto.Runner(tmp_path / "runner", ns, readers, job, item.agent, lambda _: item)
    assert not runner.capture()
    runner.enabled = True
    assert runner.capture()
    candidate = runner.recall("ann", "startup")
    assert candidate
    lesson = candidate.failed_approach
    topic = candidate.fingerprint
    book = decisions.Decisions(
        ns, job.branch, "usr:admin", writer, {"usr:admin": writer, **readers}, {("_api", ref)}
    )
    journal = importlib.import_module("memory_review").Journal(book, tmp_path / "reviews")
    scope = decisions.Scope(job.branch, job.revision, [lesson.path], ["MAX_BATCH"], [])
    review = decisions.Review(
        scope,
        "decision",
        "confirmed_outcome",
        "2026-12-29",
        [cite(writer, ns, ref)],
        candidate.decision,
        lesson.condition,
    )
    audience = [book.owner_id, "bob"]
    key, version = journal.submit(
        topic, job.author, topic, review, audience, start, lesson.expires_at
    )
    source = publication.Source(tmp_path / "code")
    source.initialize(writer)
    source.access(writer, 1, team, minimum=1)
    memory = code.Memory(source, book)

    def publish(seq: int, path: str, limit: int | None) -> None:
        revision = job.revision if seq == 1 else f"{seq:040x}"
        data = {} if limit is None else {path: f"MAX_BATCH = {limit}".encode()}
        blobs = {name: code.blob_sha(raw) for name, raw in data.items()}
        files = {name: publication.File(blobs[name], (raw.decode(),)) for name, raw in data.items()}
        source.publish(writer, seq, revision, blobs, files)
        definitions = tuple(
            code.Definition(
                "limit", name, "MAX_BATCH", "MAX_BATCH", 0, len(raw), sha256(b"").hexdigest()
            )
            for name, raw in data.items()
        )
        memory.update(job.branch, data, code.Build(revision, definitions))

    publish(1, lesson.path, batch.limit)
    goal = {"text": "Check the cart", "state": "reported", "evidence_refs": [ref]}
    pins = {ref: (evidence.record, evidence.revision, job.expires_at)}
    assert branch.checkpoint(readers["ann"], 0, "start", 1, {"goal": goal}, pins) == 1
    branch.handoff(readers["ann"], 1, "bob", job.expires_at)
    inbox: list[str] = []
    delivery = importlib.import_module("handoff").Handoff(
        policy, None, lambda *_: False, {"bob": inbox.append}.__getitem__
    )
    address = {"text": f"{branch.key}/1", "reason": "pickup", "evidence_refs": [ref]}
    receipt = delivery.run(job, "ann", uuid4().hex, ["send", "bob"], StringIO(json.dumps(address)))
    assert receipt["status"] == "pending"
    message = (inbox.pop(), receipt["version"], 1)

    def pickup() -> str | None:
        result = branch.pickup(plan, delivery, readers, "bob", current_patch=None, message=message)
        assert result and result["brief"] == {
            "goal": dict(goal, evidence_refs=[evidence.location(ns).encode()]),
            "uncommitted_patch_retained": False,
            "version": 1,
        }
        advice: str | None = runner.reviewed("bob", journal, memory)
        return advice

    assert journal.inspect(topic, key, book.owner_id).pending
    assert pickup() is None
    version = journal.review(topic, key, version, "confirm", current=scope)

    def bind(approved: Any) -> None:
        # Use the owner's published topic, without reconstructing the journal's private IDs.
        topics = (
            doc["root_id"].removeprefix("review/")
            for doc in writer.iter_documents(ns, consistency="strong")
            if doc["root_id"].startswith("review/memory/")
        )
        (name,) = (
            name for name in topics if book.lookup(name, book.owner_id, scope).review == approved
        )
        memory.bind(topic, name, approved)

    bind(review)
    assert pickup() is None
    assert runner.share("bob", candidate, DURABLE, approved=True)
    assert pickup() == candidate.decision
    replacement = replace(review, reason=candidate.verified_fix)
    new, edit = journal.submit(
        topic,
        job.author,
        topic + "-fix",
        replacement,
        audience,
        start,
        lesson.expires_at,
        relation="replacement",
        target=key,
    )
    assert pickup() == candidate.decision  # Pending replacements cannot influence pickup.
    edit = journal.review(topic, new, edit, "confirm", current=scope)
    assert pickup() is None
    journal.review(topic, key, version, "supersede")
    assert pickup() is None
    bind(replacement)
    assert pickup() == candidate.verified_fix
    runner.enabled = False
    assert pickup() is None
    runner.enabled = True
    with monkeypatch.context() as expired:
        # The candidate can expire while the journal and code are being read.
        ticks = iter((lesson.expires_at - 1, lesson.expires_at))
        expired.setattr(runner, "clock", lambda: next(ticks, lesson.expires_at))
        assert pickup() is None
        assert pickup() is None
    writer.write(ns, {"patches": [{"id": candidate.retry_ref, "readers": ["usr:ann"]}]})
    assert pickup() is None
    writer.write(ns, {"patches": [{"id": candidate.retry_ref, "readers": workers}]})
    assert pickup() == candidate.verified_fix

    moved = "src/limit.py"
    for seq, (path, limit, state) in enumerate(
        [
            (moved, batch.limit, "moved"),
            (moved, 2, "changed"),
            (moved, None, "removed"),
            (lesson.path, batch.limit, "current"),
        ],
        2,
    ):
        publish(seq, path, limit)
        (hint,) = memory.recall("bob")
        assert hint.state == state
        actionable = state in ("current", "moved")
        assert hint.actionable == actionable and bool(hint.advice) == actionable
        assert pickup() == (candidate.verified_fix if actionable else None)
    source.access(writer, 2, ["usr:admin", "usr:ann"], minimum=5)
    assert not memory.recall("bob") and pickup() is None
    source.access(writer, 3, team, minimum=5)
    assert pickup() == candidate.verified_fix
    journal.review(topic, new, edit, "withdraw")
    assert memory.recall("bob")[0].actionable and pickup() is None
    runner.withdraw()
    assert pickup() is None
