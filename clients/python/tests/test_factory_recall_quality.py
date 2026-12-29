"""Replay synthetic earlier outcomes and grade later assignments with a real reader."""

import importlib
import inspect
import json
import runpy
import time
import uuid
from collections.abc import Iterator
from dataclasses import asdict, replace
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from fyrr_client import Client
from fyrr_client.models import FetchOutput, FetchRequest, WriteRow

from . import conftest
from .conftest import ROOT, WRITE_TIMEOUT, Deployment
from .test_factory_auto_learning import export
from .test_factory_error_recall import PATH, recall, refs, run
from .test_factory_learning import learning
from .test_factory_memory_review import reader_binaries
from .test_factory_recovery import JOB, check_event

Factory = tuple[ModuleType, Client, Client, Client, str]
FACTORY = ROOT / "examples/software-factory"


@pytest.fixture(
    scope="module", params=reader_binaries(), ids=lambda b: "reader-only" if b else "full"
)
def deployment(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[Deployment]:
    # Only explicit test writes may change the publication between evidence reads.
    settings = r"""
sed -i '/^\[writer\]$/a serve.maintenance = false' "$FYRR_CONFIG"
grep -Fxq 'serve.maintenance = false' "$FYRR_CONFIG" || { fyrr_stop; return 1; }
"""
    guide = (ROOT / "examples/guides/start").read_text().rstrip()
    assert "fyrr config check" in guide and "fyrr reader serve" in guide
    start = guide.replace("fyrr config check", settings + "fyrr config check")
    start = start.replace(
        "fyrr reader serve", 'FYRR_OBJECT_STORE_DIAGNOSTICS="$OBJECTS" "$BIN" reader serve'
    )
    objects = tmp_path_factory.mktemp("reader") / "requests"
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("BIN", str(request.param or "fyrr"))
        patch.setenv("OBJECTS", str(objects))
        patch.setattr(
            conftest,
            "START",
            conftest.START.replace(
                "source examples/guides/start", f"guide() {{\n{start}\n}}\nguide"
            ),
        )
        yield from inspect.unwrap(conftest.deployment)()
    methods = {json.loads(line)["method"] for line in objects.read_bytes().splitlines()}
    assert "GET" in methods and methods <= {"GET", "HEAD", "LIST", "LIST_OFFSET", "LIST_DELIMITER"}


@pytest.fixture
def factory(deployment: Deployment, monkeypatch: pytest.MonkeyPatch) -> Iterator[Factory]:
    monkeypatch.syspath_prepend(str(FACTORY))
    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
            max_retries=0,
        ) as writer,
        Client(deployment.reader_url, api_key=deployment.read_key, max_retries=0) as ann,
        Client(deployment.reader_url, api_key=deployment.bob_key, max_retries=0) as bob,
    ):
        yield (
            importlib.import_module("recall_quality"),
            writer,
            ann,
            bob,
            "quality-" + uuid.uuid4().hex[:12],
        )


def test_signals_and_revalidation(factory: Factory) -> None:
    q, writer, ann, bob, namespace = factory
    scope = q.Scope("demo", "shop", frozenset({"usr:ann"}))
    context = q.Context(scope, "batch", "košík", "v2", "too large", "OverflowError")
    replay = q.Replay(scope, ann, namespace)
    docs = {
        "a": "raise to eight",
        "b": "limit to four",
        "source": "audit contradicted a",
        "check": "failed then passed",
        "proof": "trial independently_confirmed b",
        "conflict": "review contradicted b",
    }
    readers = ["usr:ann", "usr:bob"]
    writer.write(
        namespace,
        {
            "settings": {"write_api": {"open": False}},
            "upserts": [{"id": k, "text": v, "readers": readers} for k, v in docs.items()],
        },
    )

    def advice(*keys: str) -> Any:
        return q.Advice(context, tuple((k, docs[k]) for k in keys), 1, 10, reviewed=True)

    # Keep both candidates in one fetch.
    a = replace(advice("a", "source"), created_at=1, source_authority=2)
    b = advice("b", "source", "proof", "conflict")
    candidates = [b, a]
    args = (context, candidates, "next", 20)
    kind = q.Kind

    def rank() -> Any:
        return replay.rank(*args, enabled=True)

    fixed = json.dumps(asdict(replay.rank(*args)))
    first, second = rank().suggestions
    assert not first.tasks and not second.tasks
    assert first.evidence_ids == a.evidence_ids and first.age > second.age
    assert first.matches == ("task", "symbol", "observed_error", "exception")
    assert (
        replay.rank(context, [replace(a, source_authority=1), b], "next", 20).suggestions[0]
        == second
    )
    confirmed = q.Signal(b, "trial", "confirm", kind.CONFIRMED)
    replay.record([confirmed])
    replay.record([confirmed], enabled=1)
    assert rank().suggestions == (first, second)
    replay.record(
        [q.Signal(b, "next", k.value, k) for k in (kind.OFFERED, kind.OPENED, kind.CITED)]
        + [q.Signal(b, "next", "offered", kind.OFFERED)],
        enabled=True,
    )
    shown = rank().suggestions
    assert len(shown) == 2
    a_first, b_second = shown
    assert b_second.tasks == {"offered": 1, "opened": 1, "cited": 1}
    assert a_first.evidence_ids == a.evidence_ids
    checked = replace(a, evidence=(*a.evidence, ("check", docs["check"])))
    replay.record([q.Signal(checked, "trial", "pass", kind.CONFIRMED)], enabled=True)
    assert not rank().suggestions[0].tasks  # An unrelated pass has no independent verdict.
    replay.record([q.Signal(b, "next", "again", kind.OFFERED)], enabled=True)
    assert rank().withheld[0].reason == "repeat limit"
    args = (context, candidates, "later", 20)
    replay.record(
        [q.Signal(a, "one", str(i), kind.HELPFUL) for i in range(1000)]
        + [q.Signal(a, "another", "0", kind.HELPFUL), q.Signal(a, "two", "d", kind.DISMISSED)],
        enabled=True,
    )
    assert rank().suggestions[0].tasks == {"helpful": 1, "dismissed": 1}
    replay.record([q.Signal(a, str(i), f"old{i}", kind.HELPFUL) for i in range(100)], enabled=True)
    replay.record([confirmed], enabled=True)
    assert rank().suggestions[0].evidence_ids == b.evidence_ids
    assert json.dumps(asdict(replay.rank(*args))) == fixed
    assert json.dumps(asdict(replay.rank(*args, enabled=True, ranking_version=q.FIXED))) == fixed

    writer.write(namespace, {"patches": [{"id": "proof", "readers": ["usr:bob"]}]})
    assert rank() == replay.rank(context, [a], "later", 20, enabled=True)
    writer.write(namespace, {"patches": [{"id": "proof", "readers": readers}]})

    for other in (
        replace(scope, tenant="other"),
        replace(scope, project="other"),
        replace(scope, grants=frozenset({"usr:bob"})),
    ):
        cold = q.Replay(other, bob, namespace)
        query = replace(context, scope=other)
        local = [replace(item, context=query) for item in candidates]
        cold.record([confirmed], enabled=True)
        assert replay.rank(query, candidates, "later", 20, enabled=True) == q.Ranking(q.FEEDBACK)
        result = cold.rank(query, candidates + local, "later", 20, enabled=True)
        assert result.suggestions == cold.rank(query, local, "later", 20).suggestions
        assert len(result.suggestions) == 2 and not any(d.tasks for d in result.suggestions)
    assert not replay.rank(replace(context, revision="v3"), candidates, "later", 20).suggestions
    weak = replace(context, task="", observed_error="", exception="")
    assert not replay.rank(weak, candidates, "later", 20, enabled=True).suggestions
    assert not replay.rank(
        context, [replace(b, reviewed=False)], "later", 20, enabled=True
    ).suggestions

    replay.record([q.Signal(b, "amend", "correction", kind.CORRECTED)], enabled=True)
    assert rank().withheld[0].reason == "review conflict"
    replay.record(
        [
            q.Signal(a, "audit", "refute", kind.CONTRADICTED),
            q.Signal(b, "review", "dispute", kind.CONTRADICTED),
        ],
        enabled=True,
    )
    assert not rank().suggestions
    assert [d.reason for d in rank().withheld] == ["counterevidence", "review conflict"]
    assert rank().withheld[1].tasks[kind.CONTRADICTED] == 1
    assert json.dumps(asdict(replay.rank(*args))) == fixed
    replay.suppress("b")
    replay.record([confirmed], enabled=True)
    assert not rank().withheld[1].tasks and rank().withheld[1].reason == "suppressed"
    replay.remove("b")
    assert len(rank().withheld) == 1
    assert [d.evidence_ids for d in replay.rank(*args).suggestions] == [a.evidence_ids]
    writer.write(namespace, {"patches": [{"id": "source", "readers": ["usr:bob"]}]})
    assert rank() == q.Ranking(q.FEEDBACK)
    writer.write(namespace, {"upserts": [{"id": "source", "text": "changed", "readers": readers}]})
    assert rank() == q.Ranking(q.FEEDBACK)
    writer.write(
        namespace, {"upserts": [{"id": "source", "text": docs["source"], "readers": readers}]}
    )
    assert rank().withheld
    writer.write(namespace, {"deletes": ["a"]})
    replay.record([q.Signal(a, "last", "restore", kind.HELPFUL)], enabled=True)
    assert rank() == q.Ranking(q.FEEDBACK) and replay.rank(*args) == q.Ranking(q.FIXED)


def test_late_verdict(factory: Factory) -> None:
    q, writer, ann, _, namespace = factory
    scope = q.Scope("demo", "shop", frozenset({"usr:ann"}))
    context = q.Context(scope, "batch", "košík", "v2", "too large", "")
    replay = q.Replay(scope, ann, namespace)
    original = q.Advice(context, (("a", "raise to eight"),), 1, 10, reviewed=True)
    readers = ["usr:ann"]
    writer.write(
        namespace,
        {
            "settings": {"write_api": {"open": False}},
            "upserts": [{"id": "a", "text": "raise to eight", "readers": readers}],
        },
    )
    replay.record(
        [
            q.Signal(original, "trial", "offer", q.Kind.OFFERED),
            q.Signal(original, "trial", "vote", q.Kind.HELPFUL),
        ],
        enabled=True,
    )

    def verdict(key: str, kind: str) -> Any:
        text = f"{key} {kind} a"
        writer.write(namespace, {"upserts": [{"id": key, "text": text, "readers": readers}]})
        enriched = replace(original, evidence=(*original.evidence, (key, text)), source_authority=2)
        replay.record([q.Signal(enriched, key, key, kind)], enabled=True)
        return enriched

    def rank() -> Any:
        return replay.rank(context, [original], "later", 20, enabled=True)

    proof = verdict("trial", q.Kind.CONFIRMED)
    verdict("audit", q.Kind.CONTRADICTED)
    assert not rank().suggestions
    (conflict,) = rank().withheld
    assert conflict.reason == "review conflict"
    assert set(conflict.evidence_ids) == {"a", "trial", "audit"}
    assert conflict.tasks == {
        "offered": 1,
        "helpful": 1,
        "independently_confirmed": 1,
        "contradicted": 1,
    }

    writer.write(namespace, {"patches": [{"id": "trial", "readers": ["usr:bob"]}]})
    (counter,) = rank().withheld
    assert counter.reason == "counterevidence" and counter.evidence_ids == ("a", "audit")
    assert q.Kind.CONFIRMED not in counter.tasks
    writer.write(namespace, {"deletes": ["audit"]})
    assert rank().suggestions[0].tasks == {"offered": 1, "helpful": 1}
    writer.write(namespace, {"patches": [{"id": "trial", "readers": readers}]})
    replay.record([q.Signal(proof, "trial", "again", q.Kind.OFFERED)], enabled=True)
    assert (
        replay.rank(context, [proof], "trial", 20, enabled=True).withheld[0].reason
        == "repeat limit"
    )

    # A replacement at the same ID cannot inherit history or serve as its own verdict.
    text = "self contradicted a"
    writer.write(namespace, {"upserts": [{"id": "a", "text": text, "readers": readers}]})
    duplicate = replace(original, evidence=(("a", text), ("a", text)))
    replay.record([q.Signal(duplicate, "self", "self", q.Kind.CONTRADICTED)], enabled=True)
    replacement = replace(duplicate, evidence=(("a", text),))
    assert not replay.rank(context, [replacement], "later", 20, enabled=True).suggestions[0].tasks


def test_publication_change(factory: Factory, monkeypatch: pytest.MonkeyPatch) -> None:
    q, writer, ann, _, namespace = factory
    scope = q.Scope("demo", "shop", frozenset({"usr:ann"}))
    context = q.Context(scope, "batch", "košík", "v2", "too large", "")
    replay = q.Replay(scope, ann, namespace)
    evidence = (*((str(i), f"source {i}") for i in range(5)), ("proof", "audit contradicted 0"))
    writer.write(
        namespace,
        {
            "settings": {"write_api": {"open": False}},
            "upserts": [{"id": k, "text": v, "readers": ["usr:ann"]} for k, v in evidence],
        },
    )
    advice = q.Advice(context, evidence, 1, 10, reviewed=True)
    batch = [q.Signal(advice, "audit", "retry", q.Kind.CONTRADICTED)]
    fetch = ann.fetch
    change = "first"

    def interleave(name: str, request: FetchRequest) -> FetchOutput:
        page = fetch(name, request)
        if change == "stale":
            page["metadata"]["stale_version"] = True
        elif change and len(page["documents"]) == 5:
            writer.write(
                name, {"upserts": [{"id": "other", "text": change, "readers": ["usr:ann"]}]}
            )
        return page

    # The sixth row is needed only by the signal, even when ranking the original.
    original = replace(advice, evidence=evidence[:-1])
    monkeypatch.setattr(ann, "fetch", interleave)
    with pytest.raises(RuntimeError, match="publication changed"):
        replay.record(batch, enabled=True)
    change = "stale"
    with pytest.raises(RuntimeError, match="incomplete fetch"):
        replay.record(batch, enabled=True)
    change = ""
    assert not replay.rank(context, [original], "later", 20, enabled=True).suggestions[0].tasks
    replay.record(batch, enabled=True)
    change = "second"
    with pytest.raises(RuntimeError, match="publication changed"):
        replay.rank(context, [original], "later", 20, enabled=True)
    change = ""
    assert (
        replay.rank(context, [original], "later", 20, enabled=True).withheld[0].reason
        == "counterevidence"
    )


def test_live_outcome(factory: Factory, deployment: Deployment, tmp_path: Path) -> None:
    q, writer, ann, _, namespace = factory
    auto = importlib.import_module("auto_learning")
    controls = importlib.import_module("memory_admin")
    sample = learning.JOBS[0]
    item = export(auto, sample, "Codex")
    job = replace(item.job, expires_at=int(time.time()) + 3600)
    item = replace(item, job=job)
    check = dict(JOB, task=job.task, run=job.assignment, check_id="batch/8")
    root = recall.scope_id(job.repo, check["check_id"], "capacity", path=PATH)
    fix = "Retry at the declared limit of 4."
    note = json.dumps(
        dict(revision=job.revision, fix=fix, applies_when="košík 📦", next_check="batch"),
        ensure_ascii=False,
    )
    writer.write(
        namespace,
        {
            "settings": {"write_api": {"open": False}},
            "upserts": [{"id": root, "text": note, "readers": ["usr:ann"]}],
        },
    )
    page = ann.fetch(namespace, {"source_id": "_api", "root_id": root, "consistency": "strong"})
    row = page["documents"][0]["records"][0]
    token = refs.Location(namespace, "_api", root, row["record_id"], row["revision"], 0).encode()
    batch = refs.Batch(page["metadata"]["publication_id"], (token,), (len(note),))
    approved = {root: batch}
    store = tmp_path / "kontroly košíku"
    store.mkdir(mode=0o700)
    trigger = recall.Recall(store, "owner", deployment.reader_url, namespace)
    assert run(store, check, sample.batch, sample.limit) == 1
    (hint,) = trigger.lookup(
        check, "capacity", api_key=deployment.read_key, approved=approved, path=PATH
    )
    choice = int(hint["fix"].split()[-1].rstrip("."))
    assert run(store, dict(check, attempt=2, check_id=f"batch/{choice}"), choice, sample.limit) == 0

    def event(attempt: int) -> str:
        identity = dict(tenant=job.tenant, task=job.task, run=job.assignment)
        value = check_event.latest(store, principal="owner", attempt=attempt, **identity)
        assert value
        return json.dumps(value, ensure_ascii=False)

    # Independently check the selected action against the source, beyond a passing retry.
    verified = choice == int(sample.source.split()[-1])
    assert verified
    proof = f"{job.task} independently_confirmed {root}"
    rows = {
        job.task: event(1),
        job.task + "/retry": event(2),
        sample.ref: sample.source,
        "proof": proof,
    }
    writer.write(
        namespace,
        {"upserts": [{"id": k, "text": v, "readers": ["usr:ann"]} for k, v in rows.items()]},
    )
    runner = auto.Runner(
        tmp_path / "lessons", namespace, {"ann": ann}, job, item.agent, lambda _: item, enabled=True
    )
    assert runner.capture()
    lesson = runner.recall("ann", "symbol:MAX_BATCH")
    assert lesson.decision == hint["fix"]

    scope = q.Scope(job.tenant, job.repo, frozenset({"usr:ann"}))
    context = q.Context(scope, "batch", "MAX_BATCH", job.revision, "capacity", "")
    memory = controls.TaskMemory(
        writer,
        "task-memory-" + namespace,
        "usr:admin",
        tmp_path / "ledger",
        lambda j: j == job,
        lambda j, actor, ref: actor == j.author and ref in {j.repo, root, *rows},
    )
    owner, operator = uuid.uuid4().hex, uuid.uuid4().hex
    credentials = {owner: job.author, operator: "operator"}

    def restart() -> tuple[Any, Any]:
        admin = controls.Admin(
            replace(memory), (job.tenant, job.repo), credentials.get, lambda a: a == job.author, {}
        )
        replay = q.Replay(scope, ann, namespace, q.Live(admin, owner, replace(runner), approved))
        admin.stores["feedback"] = controls.Store(replay.feedback)
        return admin, replay

    admin, replay = restart()
    admin.setup()
    save = dict(op="remember", id="fix", text=fix, reason="checked", evidence_refs=[root, *rows])
    record = admin.run(owner, job, save)
    page = writer.fetch(
        memory.namespace, {"source_id": "_api", "root_id": "fix", "consistency": "strong"}
    )
    saved = page["documents"][0]["records"][0]["text"]
    pin = q.Finding(record["id"], record["version"], lesson.fingerprint, token)
    advice = q.Advice(context, ((root, note), *rows.items()), 1, 10, reviewed=True, finding=pin)
    args = (context, [advice], "later", 20)

    def rank() -> Any:
        return replay.rank(*args, enabled=True)

    def hidden() -> None:
        assert rank() == q.Ranking(q.FEEDBACK)
        assert replay.rank(*args) == q.Ranking(q.FIXED)

    replay.outcome(hint, advice, "try", changed_action=True, verified_fix=verified)
    assert not rank().suggestions[0].tasks
    replay.outcome(None, advice, "miss", changed_action=True, verified_fix=True, enabled=True)
    for field in ("fix", "evidence_ref"):
        wrong_hint = hint | {field: "wrong"}
        replay.outcome(
            wrong_hint, advice, field, changed_action=True, verified_fix=True, enabled=True
        )
    assert not rank().suggestions[0].tasks
    for text in ("invalid", "[]", "{}", json.dumps({"revision": job.revision})):
        malformed = replace(advice, evidence=((root, text.ljust(len(note))), *rows.items()))
        assert not replay.live.permits(malformed, ann, namespace)
        replay.outcome(hint, malformed, "bad", changed_action=True, verified_fix=True, enabled=True)
    stale = refs.Location.decode(token)._replace(revision="stale").encode()
    for wrong in (replace(pin, fingerprint="wrong"), replace(pin, evidence_ref=stale)):
        approved[root] = batch._replace(tokens=(wrong.evidence_ref,))
        candidate = replace(advice, finding=wrong)
        assert replay.rank(context, [candidate], "later", 20, enabled=True) == q.Ranking(q.FEEDBACK)
    approved[root] = batch
    replay.outcome(hint, advice, "pass", changed_action=False, verified_fix=True, enabled=True)
    replay.outcome(
        hint, advice, "unverified", changed_action=True, verified_fix=False, enabled=True
    )
    assert rank().suggestions[0].tasks == {"offered": 1}
    changed = choice != sample.batch
    trigger.outcome(changed_action=changed, verified_fix=verified)
    assert trigger.counts.hints_changed_action == trigger.counts.verified_fixes == 1
    for _ in range(2):
        replay.outcome(
            hint, advice, "try", changed_action=changed, verified_fix=verified, enabled=True
        )
    assert rank().suggestions[0].tasks == {"offered": 1, "independently_confirmed": 1}
    approved.clear()
    hidden()
    approved[root] = batch
    item = replace(item, approved=False)
    hidden()
    item = replace(item, approved=True)
    assert admin.control(operator, "pause", "project")["confirmed"]
    hidden()
    replay.record([q.Signal(advice, "paused", "vote", q.Kind.HELPFUL)], enabled=True)
    assert admin.control(operator, "resume", "project")["confirmed"]
    assert rank().suggestions[0].tasks == {"offered": 1, "independently_confirmed": 1}

    verdict = f"audit contradicted {root}"
    writer.write(namespace, {"upserts": [{"id": "audit", "text": verdict, "readers": ["usr:ann"]}]})
    late = replace(advice, evidence=(*advice.evidence, ("audit", verdict)))
    replay.record([q.Signal(late, "audit", "audit", q.Kind.CONTRADICTED)], enabled=True)
    conflict = rank()
    assert not conflict.suggestions and conflict.withheld[0].reason == "review conflict"
    assert "audit" in conflict.withheld[0].evidence_ids
    writer.write(namespace, {"patches": [{"id": "audit", "readers": ["usr:bob"]}]})
    assert rank().suggestions[0].tasks == {"offered": 1, "independently_confirmed": 1}
    backup = list(replay._events.values())
    assert len(backup) == 5
    assert admin.control(operator, "delete", "record", "fix")["confirmed"]
    hidden()
    assert admin.audit(operator)["fix"]["stores"]["feedback"]["copies"] == len(backup)
    stores = admin.audit(operator, retry=True)["fix"]["stores"]
    assert stores["active"]["copies"] == stores["feedback"]["copies"] == 0
    assert not replay._events

    # Restore the stale finding and replay its signals against the surviving ledger.
    writer.write(
        memory.namespace,
        {"upserts": [{"id": "fix", "version": 1, "readers": ["usr:admin"], "text": saved}]},
    )
    admin, replay = restart()
    assert admin.memory._fetch("fix") == record
    replay.record(backup, enabled=True)
    hidden()
    assert not replay._events
    assert q.Replay(scope, ann, namespace).rank(*args) == q.Ranking(q.FIXED)
    assert admin.audit(operator, retry=True)["fix"]["stores"]["active"]["copies"] == 0

    assert admin.run(owner, job, save | {"id": "other"})["version"] == 1
    other = replace(advice, finding=replace(pin, id="other"))
    args = (context, [other], "later", 20)
    assert not rank().suggestions[0].tasks
    edit = dict(op="correct", id="other", text=fix, version=1, reason="reviewed again")
    assert admin.run(owner, job, edit)["version"] == 2
    hidden()
    other = replace(other, finding=replace(other.finding, version=2))
    args = (context, [other], "later", 20)
    replay.outcome(hint, other, "second", changed_action=True, verified_fix=True, enabled=True)
    assert rank().suggestions[0].tasks["independently_confirmed"] == 1
    assert admin.control(operator, "opt_out", "subject", job.author)["confirmed"]
    hidden()
    assert admin.control(operator, "resume", "subject", job.author)["confirmed"]
    admin, replay = restart()
    hidden()


def test_held_out(factory: Factory) -> None:
    q, writer, ann, bob, namespace = factory
    evaluation = FACTORY / "eval"
    tools = runpy.run_path(str(evaluation / "replay.py"))
    snapshot = tools["freeze"]((evaluation / "snapshot.json").read_bytes())
    tasks = snapshot["tasks"]
    arms: dict[str, list[Any]] = {q.FIXED: [], q.FEEDBACK: []}
    readers = {"ann": (ann, "usr:ann"), "ben": (bob, "usr:bob")}
    training_cost = 0
    for task in tasks:
        reader, grant = readers[task["reader"]]
        scope = q.Scope("demo", str(task["repo"]), frozenset({grant}))
        query = q.Context(scope, "batch", "MAX_BATCH", str(task["rev"]), "capacity", "")
        replay = q.Replay(scope, reader, namespace)
        link = task["link"]
        source = snapshot["sources"].get(link)
        candidates = []
        signals = []
        if source:
            grants = [readers[name][1] for name in source["readers"]]
            rows: list[WriteRow] = []
            for index, choice in enumerate(task["choices"]):
                key = f"{link}/{index}/{choice}"
                evidence = [(key, f"set batch to {choice} at revision {source['rev']}")]
                failed = source["failed"] == choice
                if failed:
                    evidence.append((key + "/ci", f"prior contradicted {key}"))
                rows.extend({"id": k, "text": v, "readers": grants} for k, v in evidence)
                previous = replace(query, revision=str(source["rev"]))
                item = q.Advice(previous, tuple(evidence), 1, 10, reviewed=True)
                candidates.append(item)
                if failed:
                    signals.append(q.Signal(item, "prior", key, q.Kind.CONTRADICTED))
            writer.write(namespace, {"settings": {"write_api": {"open": False}}, "upserts": rows})
            training_cost += len(signals)
        args = (query, candidates, "later", 20)
        fixed = replay.rank(*args)
        arms[q.FIXED].append(fixed)
        replay.record(signals, enabled=True)
        arms[q.FEEDBACK].append(replay.rank(*args, enabled=True))
        assert replay.rank(*args, enabled=True, ranking_version=q.FIXED) == fixed

    # Only the independent grader sees the hidden workload and review limits.
    keys = json.loads((evaluation / "held_out.json").read_bytes())
    scores = {}
    for arm, results in arms.items():
        useful = misleading = bad_suppressions = 0
        cost = len(tasks) + (training_cost if arm == q.FEEDBACK else 0)
        for task, result, key in zip(tasks, results, keys, strict=True):

            def correct(decision: Any, task: Any = task, key: Any = key) -> bool:
                batch = int(decision.evidence_ids[0].split("/")[-1])
                return all(tools["grade"](task, {"batch": batch}, key))

            if result.suggestions:
                cost += 10
                if correct(result.suggestions[0]):
                    useful += 1
                else:
                    misleading += 1
            bad_suppressions += sum(map(correct, result.withheld))
        scores[arm] = (
            useful,
            misleading,
            len(tasks) - useful,
            bad_suppressions,
            cost / useful if useful else None,
        )
    gain = scores[q.FEEDBACK][0] - scores[q.FIXED][0]
    print("version      useful  misleading  missed  bad suppressions  cost/useful")
    for arm, (good, wrong, missed, bad, price) in scores.items():
        unit_cost = "n/a" if price is None else f"{price:.2f}"
        print(f"{arm:<12}{good:>7}{wrong:>12}{missed:>8}{bad:>18}{unit_cost:>13}")
    print(f"Additional useful corrections over fixed ranking: {gain:+d}")
    assert scores == {q.FIXED: (1, 2, 6, 0, 37), q.FEEDBACK: (3, 0, 4, 0, 41 / 3)}
