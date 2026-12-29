"""One payment retry task, two workers and an independent reviewer."""

import inspect
import json
import os
import shutil
import sys
from base64 import urlsafe_b64decode
from collections import Counter
from collections.abc import Iterator
from dataclasses import replace
from hashlib import sha256
from importlib import import_module
from pathlib import Path
from time import time
from typing import Any
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client
from fyrr_client.models import SearchHit, WriteRow

from . import conftest
from .conftest import ROOT, WRITE_TIMEOUT, Deployment
from .test_factory_refs import context as reopen

FACTORY = ROOT / "examples/software-factory"
CHAIN = FACTORY / "code_scip/fixtures/chain"
REV = "a" * 40
PATH = "service.rs"
NOTE = "b" * 32


@pytest.fixture(scope="module")
def binaries() -> tuple[Path, Path]:
    full = shutil.which("fyrr")
    assert full
    configured = os.environ.get("FYRR_READER_BIN")
    if configured and not Path(configured).is_file():
        raise ValueError("FYRR_READER_BIN must point to a file")
    return Path(full), Path(configured or Path(full).resolve().parents[1] / "reader/fyrr")


@pytest.fixture
def deployment(monkeypatch: pytest.MonkeyPatch) -> Iterator[Deployment]:
    # Only this deployment needs stable publications across independent reads.
    guide = (ROOT / "examples/guides/start").read_text().rstrip()
    settings = r"""printf '\n[writer.serve]\nmaintenance = false\n' >>"$FYRR_CONFIG"
"""
    start = guide.replace("fyrr config check", settings + "fyrr config check")
    monkeypatch.setattr(
        conftest, "START", conftest.START.replace("source examples/guides/start", start)
    )
    yield from inspect.unwrap(conftest.deployment)()


def test_payment_retry(
    binaries: tuple[Path, Path],
    deployment: Deployment,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.syspath_prepend(str(FACTORY))
    context = import_module("task_context")
    refs = import_module("refs.factory_refs")
    recall = import_module("error_recall")
    events = import_module("recovery.check_event")
    impact = import_module("code_impact")
    graph = import_module("code_scip.graph")
    linked = import_module("code_memory")
    publication = import_module("code_publication")
    decisions = import_module("decisions.reviewed")
    activity = import_module("shared_activity")
    memory = import_module("task_memory")
    brief = import_module("working_brief")
    auto = import_module("auto_learning")
    namespace = "ctx-" + uuid4().hex[:8]
    task = context.Request("payment-retry", repo="payments", ref="main", revision=REV)
    budget = 6144
    counts: Counter[str] = Counter()
    offline = False

    # Include internal clients (in particular Recall.lookup) and owner-side source checks.
    send = httpx.HTTPTransport.handle_request
    measuring = False

    def observe(transport: httpx.HTTPTransport, request: httpx.Request) -> httpx.Response:
        counts["requests"] += 1
        if offline:
            raise httpx.ReadTimeout("offline")
        response = send(transport, request)
        assert response.status_code != 429
        if measuring:
            counts["input"] += (len(request.content) + 3) // 4
            op = request.url.path.split("/")[-1]
            counts["writes"] += int(op not in ("query", "fetch"))
            counts[op] += 1
            counts["429"] += int(response.status_code == 429)
            counts["reader"] += int(op in ("query", "fetch"))
            counts["storage"] += json.loads(response.read())["metadata"]["telemetry"]["s3_requests"]
        return response

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", observe)

    def reader(key: str) -> Client:
        return Client(deployment.reader_url, api_key=key, max_retries=0)

    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as writer,
        reader(deployment.read_key) as first,
        reader(deployment.bob_key) as second,
        reader(deployment.admin_key) as reviewer,
    ):
        users = {first: "usr:ann", second: "usr:bob", reviewer: "usr:admin"}

        keys = dict(
            zip(users, (deployment.read_key, deployment.bob_key, deployment.admin_key), strict=True)
        )
        readers = {name: client for client, name in users.items()}
        team = list(readers)
        now = int(time())
        end = now + 3600
        check = dict(
            tenant=namespace,
            task=task.task,
            run="payments",
            attempt=1,
            event_seq=1,
            repo=task.repo,
            branch=task.ref,
            revision=REV,
            check_id="batch/8",
            evidence_refs=[NOTE],
        )

        def run_batch(attempt: int, size: int) -> Any:
            result = events.run_check(
                [sys.executable, "-c", f"raise SystemExit({size} > 4)"],
                store=tmp_path,
                principal="ann",
                job=dict(check, attempt=attempt, check_id=f"batch/{size}"),
                retry_seconds=3600,
            )
            assert result == int(size > 4)
            return events.latest(
                tmp_path,
                principal="ann",
                tenant=namespace,
                task=task.task,
                run="payments",
                attempt=attempt,
            )

        failure_event = run_batch(1, 8)
        retry = run_batch(2, 4)
        error_id = recall.scope_id(task.repo, check["check_id"], "capacity", path=PATH)
        job = memory.Job(
            namespace, task.repo, task.ref, REV, task.task, "payments", "ann", end, ("bob", "admin")
        )
        branches = {
            actor: brief.Branch(
                tmp_path, namespace, task.task, "resume-" + actor, task.ref, actor, 1, end
            )
            for actor in ("ann", "bob", "admin")
        }

        def row(kind: str, text: str, **fields: Any) -> WriteRow:
            return (
                dict(
                    id=kind,
                    kind=kind,
                    project=task.repo,
                    source_uri=f"https://example.test/{kind}",
                    active=False,
                    task_key=task.task,
                    text=text,
                    rev_group=REV,
                    expires_at=int(time()) + 3600,
                    readers=list(users.values()),
                    approved=False,
                    topic="",
                    stance="",
                )
                | fields
            )

        def snapshot(text: str) -> str:
            return json.dumps(
                dict(path=PATH, branch=task.ref, commit=REV, status="closed", text=text)
            )

        code = row("code", 'src/platby retry.py\nMAX_RETRIES = 2  # "účtenka" 💳', active=True)
        review = row(
            "review",
            snapshot("Cap at two to limit charges."),
            source_type="review",
            topic="attempts",
            stance="two",
        )
        incident = row(
            "incident",
            snapshot("Stop after one on timeout."),
            source_type="incident",
            topic="attempts",
            stance="one",
        )
        question = "Is a timeout safe to replay?"
        question_row = row("question", question)
        goal = "Retry payments without charging twice."
        constraint = "Reuse the payment key."
        files = {path.name: path.read_bytes() for path in CHAIN.glob("*.rs")}
        rows = [
            code,
            review,
            incident,
            *(
                row("test" if name == "app.rs" else "impact", data.decode(), id=name)
                for name, data in files.items()
            ),
            row("constraint", constraint),
            row(
                "check",
                json.dumps(
                    dict(
                        revision=REV,
                        fix="Retry batches of four.",
                        applies_when="capacity exceeded",
                        next_check="batch/4",
                    )
                ),
                id=error_id,
            ),
            question_row,
            row("goal", goal, id=NOTE),
            row("private", "restricted/path.py", readers=[users[first]]),
            row("audit", "Review only", readers=[users[reviewer]]),
            row("expired", "Old note", expires_at=1),
            row("other", "Other revision", rev_group="def"),
            row("lesson", "Draft lesson", id="draft"),
        ]
        lesson_ns = "lessons-" + namespace
        writer.write(
            lesson_ns,
            {
                "settings": {"write_api": {"open": False}},
                "upserts": [
                    {"id": key, "text": text, "readers": team}
                    for key, text in [
                        (task.task, json.dumps(failure_event)),
                        (task.task + "/retry", json.dumps(retry)),
                        (NOTE, f"{REV} src/košík.py MAX_BATCH = 4"),
                    ]
                ],
            },
        )
        export = auto.Export(job, "Codex", task.task, NOTE, 1, False, approved=True)
        lessons = auto.Runner(
            tmp_path / "lessons",
            lesson_ns,
            {name[4:]: client for name, client in readers.items()},
            job,
            "Codex",
            lambda actor: export,
            enabled=True,
        )
        assert lessons.capture()
        candidate = lessons.recall("ann", "startup")
        assert candidate
        lesson = row("lesson", candidate.decision, approved=True)
        rows.append(lesson)
        for actor in branches:
            assert lessons.share(actor, candidate, "reviewed_durable_lesson", approved=True)

        writer.write(
            namespace,
            {
                "settings": {
                    "write_api": {"open": False},
                    "attributes": {
                        "task_key": "string",
                        "active": "bool",
                        "rev_group": "string",
                        "kind": "string",
                        "expires_at": "int",
                        "approved": "bool",
                        "topic": "string",
                        "stance": "string",
                    },
                },
                "upserts": [
                    *rows,
                    *(
                        {"id": b.assignment(a), "readers": ["usr:" + a], "text": "assigned"}
                        for a, b in branches.items()
                    ),
                ],
            },
        )

        def pin(root: str) -> Any:
            page = writer.fetch(
                namespace, {"source_id": "_api", "root_id": root, "consistency": "strong"}
            )
            (record,) = page["documents"][0]["records"]
            return refs.EvidenceRef(
                "_api", root, record["record_id"], record["revision"], 0, len(record["text"])
            )

        book = decisions.Decisions(
            namespace, task.ref, users[reviewer], writer, readers, {("_api", "constraint")}
        )
        decision = decisions.Review(
            decisions.Scope(task.ref, REV, [PATH], [], []),
            "constraint",
            "confirmed_outcome",
            "2026-01-01",
            [pin("constraint").document()],
            constraint,
            "The payment API changes.",
        )
        book.promote("key", decision, decision.scope, audience=team, approved=True)
        source = publication.Source(tmp_path / "code")
        source.initialize(writer)
        source.access(writer, 1, team, minimum=1)
        blob = linked.blob_sha(files[PATH])
        source.publish(
            writer, 1, REV, {PATH: blob}, {PATH: publication.File(blob, (files[PATH].decode(),))}
        )
        links = linked.Memory(source, book)
        definition = linked.Definition(
            "file", PATH, "", "", 0, len(files[PATH]), sha256(b"").hexdigest()
        )
        links.update(task.ref, {PATH: files[PATH]}, linked.Build(REV, (definition,)))
        links.bind("retry", "key", decision)
        note = pin(NOTE)
        for actor, branch in branches.items():
            assert (
                branch.checkpoint(
                    readers["usr:" + actor],
                    0,
                    "start",
                    1,
                    {"goal": dict(text=goal, state="reported", evidence_refs=[NOTE])},
                    {NOTE: (note.record, note.revision, end)},
                )
                == 1
            )

        def can_read(current: Any, actor: str, ref: str) -> bool:
            counts["grants"] += 1
            return (
                current == job and actor in branches and ref in {task.repo, task.task, NOTE, *files}
            )

        state = memory.TaskMemory(
            writer,
            "task-memory-" + namespace,
            "usr:admin",
            tmp_path / "activity",
            lambda current: current == job,
            can_read,
        )
        state.setup()
        shared = activity.Activity(state, tmp_path, job, enabled=True)
        assert shared.publish(
            1,
            now,
            role="worker",
            paths=(PATH,),
            blocking_question=question,
            next_known_step="Check timeouts",
        )
        error = pin(error_id)
        publication_id = writer.fetch(
            namespace, {"source_id": "_api", "root_id": error_id, "consistency": "strong"}
        )["metadata"]["publication_id"]
        approved = {
            error_id: refs.Batch(
                publication_id, (error.location(namespace).encode(),), (error.end,)
            )
        }
        stamp = graph.Stamp(REV, "debug", "lock")
        indexes, records = {}, {}
        for name, dependency, calls in (
            ("service", None, {}),
            ("bridge", "service", {(28, 33): True}),
            ("app", "bridge", {(47, 52): True}),
        ):
            project = (name, task.ref)
            path = name + ".rs"
            data = files[path]
            raw = (CHAIN / (path + ".scip")).read_bytes()
            producer, docs = graph.decode(
                raw, {path: data}, {path: sha256(data).hexdigest()}, sha256(raw).hexdigest()
            )
            indexes[project] = graph.Index(
                stamp,
                {(dependency, task.ref): stamp} if dependency else {},
                {path: graph.Syntax({}, calls)},
                producer,
                docs,
            )
            records[project, path] = impact.Record(*pin(path).location(namespace)[:5], data)

        groups: list[dict[str, tuple[str, ...] | None]] = [
            {"current": ("private", "other", "audit")},
            {"history": ("draft",)},
            {"active": ("expired",)},
        ]
        sources = {key: value for group in groups for key, value in group.items()}
        revoked: set[str] = set()
        unavailable: set[str] = set()
        checked: list[str] = []

        def live(client: Client, request: Any, hit: SearchHit) -> bool:
            counts["checks"] += 1
            root = hit["root_id"]
            checked.append(root)
            if root in unavailable:
                raise TimeoutError
            source = next(row for row in rows if row["id"] == root)
            return (
                root not in revoked
                and users[client] in source["readers"]
                and source["text"] == hit["content"]
                and source["rev_group"] == hit["attributes"]["rev_group"] == request.revision
            )

        scope = refs.Scope(namespace, task.repo, task.task, REV, now, end)

        def handoff() -> Any:
            return refs.Handoff(
                scope,
                {namespace: 1},
                assignment=lambda worker: scope if worker in users else None,
                live=None,
            )

        transfer = handoff()

        def run(client: Client, enabled: dict[str, tuple[str, ...] | None], **opts: Any) -> Any:
            def assignment(request: Any) -> Any:
                counts["assignments"] += 1
                if (request.task, request.repo, request.ref, request.revision) == (
                    task.task,
                    task.repo,
                    task.ref,
                    REV,
                ):
                    return context.Scope(frozenset({REV}), enabled)
                return None

            trigger = recall.Recall(tmp_path, "ann", deployment.reader_url, namespace)

            def select(selected: Any, request: Any) -> None:
                actor = users[client][4:]
                if "current" in enabled or "active" in enabled:
                    selected.startup([{"source_id": "_api", "root_id": "code"}], transfer)
                if "current" in enabled:
                    report = impact.impact(
                        indexes,
                        dict.fromkeys(indexes, stamp),
                        lambda project, path: can_read(job, actor, path),
                        records,
                        (("service", task.ref), PATH, (7, 12)),
                        build_id="payments",
                        tests={(("app", task.ref), "app.rs", (37, 42)): "app::start"},
                        links={},
                        imports=set(),
                    )
                    selected.impact(report)
                if "history" in enabled:
                    selected.history(
                        task.repo, PATH, task.ref, {"pull_requests": True, "incidents": True}
                    )
                    selected.linked(links, users[client], (PATH, ""))
                    selected.lesson(lessons, actor, "lesson")
                if "active" in enabled:
                    work = replace(job, assignment="resume-" + actor, author=actor)
                    selected.activity(shared, work, PATH, "question")
                    selected.brief(branches[actor], actor, NOTE)
                    if request.error:
                        selected.failure(
                            trigger,
                            check,
                            request.error,
                            api_key=keys[client],
                            approved=approved,
                            path=PATH,
                        )

            return context.Run(client, namespace, assignment, live, select=select, **opts)

        def read(runner: Any, request: Any = task, limit: int = budget, **opts: Any) -> Any:
            raw = runner.read(request, limit, **opts)
            assert len(raw) <= limit
            counts["output"] += (len(raw) + 3) // 4
            return json.loads(raw.decode("utf-8"))

        failed = replace(task, stage="first_failure", error="capacity")
        for client in users:
            read(run(client, sources), failed)
        results = []
        combined = {}
        for parts in ([sources], groups):
            transfer = handoff()
            counts.clear()
            measuring = True
            for client in users:
                delivered = []
                for part in parts:
                    answer = read(run(client, part), failed, limit=budget // len(parts))
                    assert not answer.get("more")
                    expected = set()
                    if "current" in part:
                        expected.add("unknown_coverage")
                    if "history" in part:
                        expected.update(("commits", "code", "issues", "checks"))
                        assert answer["disagreements"] == ["attempts"]
                    if "active" in part:
                        expected.add("stale")
                    assert answer["status"] == "partial"
                    assert set(answer["gaps"]) == expected
                    delivered.extend(answer["items"])
                ids = [item["root_id"] for item in delivered]
                assert ids.count("code") == (1 if len(parts) == 1 else 2)
                assert set(ids) == {
                    "code",
                    *files,
                    "review",
                    "incident",
                    "lesson",
                    "constraint",
                    error_id,
                    "question",
                    NOTE,
                } | ({"private"} if client is first else {"audit"} if client is reviewer else set())
                assert {item["stance"] for item in delivered if item["topic"]} == {"one", "two"}
                by_id = {i["root_id"]: i for i in delivered}
                if len(parts) == 1:
                    combined[client] = by_id
                else:
                    assert by_id == combined[client]
            measuring = False
            assert counts["writes"] == counts["429"] == 0
            assert counts["requests"] == counts["reader"]
            assert transfer.counts["reuse"] == (2 if len(parts) == 1 else 5)
            results.append(counts.copy())
        print("combined, separate", results)
        assert [r["requests"] for r in results] == [44, 56]
        assert results[0]["input"] < results[1]["input"]
        assert results[0]["output"] < results[1]["output"]
        assert results[0]["storage"] <= results[1]["storage"]
        assert results[0]["checks"] + 3 == results[1]["checks"]

        for binary in binaries:
            for client in users:
                items = list(combined[client].values())
                for start in range(0, len(items), 5):
                    batch = items[start : start + 5]
                    opened = reopen(
                        binary,
                        deployment.reader_url,
                        namespace,
                        keys[client],
                        evidence_refs=[i["evidence_ref"] for i in batch],
                    )
                    assert [i["text"] for i in opened] == [i["text"] for i in batch]
            assert reopen(
                binary,
                deployment.reader_url,
                namespace,
                keys[second],
                evidence_refs=[combined[first]["private"]["evidence_ref"]],
            ) == [{"status": "unavailable"}]

        app = indexes["app", task.ref]
        indexes["app", task.ref] = replace(app, documents={}, producer=None)
        missing = read(run(first, sources))
        assert "compiler" in missing["gaps"] and missing["status"] == "partial"
        assert not any(i["kind"] == "test" for i in missing["items"])
        indexes["app", task.ref] = app

        changed_definition = replace(
            definition, references_digest=sha256(files["bridge.rs"]).hexdigest()
        )
        for build in (linked.Build(REV, (changed_definition,)), None):
            links.update(task.ref, {PATH: files[PATH]}, build)
            unverified = read(run(first, groups[1]))
            assert "linked_memory" in unverified["gaps"]
            assert constraint not in json.dumps(unverified)
        links.update(task.ref, {PATH: files[PATH]}, linked.Build(REV, (definition,)))

        # A published summary alone cannot replace a live approval or an exact pin.
        for original, change in (
            (lesson, {"approved": False}),
            (review, {"task_key": "prior-task"}),
        ):
            writer.write(namespace, {"upserts": [original | change]})
            missing = read(run(first, groups[1]))
            assert "stale" in missing["gaps"], original["id"]
            assert original["id"] not in {i["root_id"] for i in missing["items"]}
            writer.write(namespace, {"upserts": [original]})
        lessons.withdraw()
        withdrawn = read(run(first, sources))
        assert "approved_lessons" in withdrawn["gaps"]
        assert not any(i["kind"] == "lesson" for i in withdrawn["items"])
        assert "error_recall" in read(run(first, sources), replace(failed, error="timeout"))["gaps"]
        on_failure = run(first, groups[2])
        active = read(on_failure, failed)
        assert {i["root_id"] for i in active["items"]} == {"code", NOTE, "question", error_id}

        assert read(on_failure, replace(failed, question="Which batch size?")) == active
        assert read(on_failure, failed, evidence_ref=combined[first][error_id]["evidence_ref"])[
            "items"
        ] == [combined[first][error_id]]

        with pytest.raises(ValueError, match="max_retries"):
            run(writer, sources)
        runner = run(first, sources)
        initial = read(runner)
        token = initial["items"][0]["evidence_ref"]
        assert token.startswith("v1.")
        fields = json.loads(urlsafe_b64decode(token[3:] + "==="))
        assert fields[:3] == [namespace, "_api", "code"] and fields[5] == 0
        assert initial["items"][0]["text"] == code["text"]
        for stage in ("first_failure", "relevant_change", "compaction", "handoff", "review"):
            assert not read(runner, replace(task, stage=stage))["items"]
        assert read(runner, replace(task, question="How many retries?")) == initial
        assert read(run(second, sources)) == read(
            run(second, dict(sources, current=("other", "audit")))
        )
        clipped = read(runner, replace(task, question="How many retries?"), limit=512)
        assert clipped["more"] and clipped["status"] == "partial"
        assert read(runner, evidence_ref=clipped["items"][0]["evidence_ref"])["items"] == [
            initial["items"][0]
        ]
        revoked.add("review")
        withheld = read(run(first, sources))
        assert not any(i["root_id"] == "review" for i in withheld["items"])
        assert not withheld["disagreements"] and "Cap at two" not in json.dumps(withheld)
        revoked.clear()
        incident.update(stance="two", text=snapshot("Allow two."))
        writer.write(namespace, {"upserts": [incident]})
        changed = read(runner, replace(task, stage="relevant_change", change="retry"))
        assert not changed["disagreements"]
        assert {item["root_id"] for item in changed["items"]} == {"incident", "review"}
        revoked.add("code")
        assert not read(runner, evidence_ref=token)["items"]
        revoked.clear()
        private = next(i for i in initial["items"] if i["root_id"] == "private")
        assert not read(run(second, sources), evidence_ref=private["evidence_ref"])["items"]
        hidden = json.dumps(read(run(second, sources)))
        for marker in ("restricted/path.py", "private", private["evidence_ref"], "Old note"):
            assert marker not in hidden
        writer.write(namespace, {"patches": [{"id": "private", "readers": [users[second]]}]})
        assert not read(runner, evidence_ref=private["evidence_ref"])["items"]
        assert read(run(first, {"note": ("expired",)})) == {"status": "stale", "items": []}
        assert read(run(first, {"note": ("missing",)}))["status"] == "empty"
        assert read(runner, replace(task, task=""))["status"] == "empty"
        assert read(runner, replace(task, revision="def"))["status"] == "unavailable"
        quiet = run(first, {"local": ("code",)}, proactive=False)
        counts.clear()
        assert not read(quiet, replace(task, stage="first_failure", error="timeout"))["items"]
        assert "requests" not in counts
        manual = replace(task, stage="manual", question="How many retries?", role="human")
        checked.clear()
        assert read(quiet, manual)["status"] == "ok" and checked == ["code"]
        unavailable.add("code")
        assert read(quiet, manual)["status"] == "unavailable"
        partial = read(run(first, {"local": ("code", "app.rs")}))
        assert partial["status"] == "partial" and partial["gaps"] == ["unavailable"]
        assert [item["kind"] for item in partial["items"]] == ["test"]
        unavailable.clear()
        offline = True
        counts.clear()
        assert read(quiet, manual)["status"] == "unavailable" and counts["requests"] == 1
        assert read(run(first, sources)) == {
            "status": "unavailable",
            "items": [],
            "gaps": ["sources"],
        }
        offline = False
        for row_data in rows:
            if row_data["id"] in {"question", "bridge.rs"}:
                row_data["text"] = "Unverified replacement"
                writer.write(namespace, {"upserts": [row_data]})
        stale = read(run(first, dict(sources, active=())))
        assert "stale" in stale["gaps"] and "Unverified replacement" not in json.dumps(stale)
        question_row["text"] = question
        writer.write(namespace, {"upserts": [question_row]})
        assert shared.answer("bob", NOTE, "Use the same key.", version=1, event_seq=2, event_ts=now)
        answered = read(run(first, {"active": ()}))
        assert answered["status"] == "ok" and question not in json.dumps(answered)
        shared.withdraw()
        branches["ann"] = replace(branches["ann"], deadline=now)
        scope = replace(scope, expires=now)
        blocked = read(run(first, {"active": ()}))
        assert blocked["gaps"] == ["briefs", "related_work", "revalidation"]
        assert not blocked["items"]
        review["topic"] = incident["topic"] = "ž" * 250
        incident.update(stance="one", text="Stop after one.")
        writer.write(namespace, {"upserts": [review, incident]})
        disputed = run(first, {"local": ("review", "incident", "code"), "compiler": None})
        for limit in (616, 512):
            packed = read(disputed, manual, limit)
            assert packed["items"] == [initial["items"][0]]
            assert packed["gaps"] == ["compiler"] and packed["disagreements"] == ["omitted"]
            assert packed["more"] and packed["status"] == "partial"
        large = '💳"\nč' * 1500
        code["text"] = large
        writer.write(namespace, {"upserts": [code]})
        assert "startup" in read(run(first, {"active": ()}))["gaps"]
        assert not read(quiet, evidence_ref=token)["items"]
        for limit in (128, 512, 513, 514, 515):
            clipped = read(quiet, manual, limit)
            assert clipped["more"] and clipped["status"] == "partial"
            if limit > 128:
                item = clipped["items"][0]
                assert item["text"] and large.startswith(item["text"])
                detail = read(quiet, limit=20000, evidence_ref=item["evidence_ref"])
                assert detail["items"][0]["text"] == large
