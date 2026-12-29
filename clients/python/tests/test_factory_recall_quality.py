"""Replay synthetic earlier outcomes and grade later assignments with a real reader."""

import importlib
import inspect
import json
import runpy
import uuid
from collections.abc import Iterator
from dataclasses import asdict, replace
from types import ModuleType
from typing import Any

import pytest

from fyrr_client import Client
from fyrr_client.models import FetchOutput, FetchRequest, WriteRow

from . import conftest
from .conftest import ROOT, WRITE_TIMEOUT, Deployment

Factory = tuple[ModuleType, Client, Client, Client, str]
FACTORY = ROOT / "examples/software-factory"


@pytest.fixture(scope="module")
def deployment() -> Iterator[Deployment]:
    # Only explicit test writes may change the publication between evidence reads.
    settings = r"""
sed -i '/^\[writer\]$/a serve.maintenance = false' "$FYRR_CONFIG"
"""
    guide = (ROOT / "examples/guides/start").read_text().rstrip()
    start = guide.replace("fyrr config check", settings + "fyrr config check")
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            conftest, "START", conftest.START.replace("source examples/guides/start", start)
        )
        yield from inspect.unwrap(conftest.deployment)()


@pytest.fixture
def factory(deployment: Deployment, monkeypatch: pytest.MonkeyPatch) -> Iterator[Factory]:
    monkeypatch.syspath_prepend(str(FACTORY))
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
        if change and len(page["documents"]) == 5:
            writer.write(
                name, {"upserts": [{"id": "other", "text": change, "readers": ["usr:ann"]}]}
            )
        return page

    # The sixth row is needed only by the signal, even when ranking the original.
    original = replace(advice, evidence=evidence[:-1])
    monkeypatch.setattr(ann, "fetch", interleave)
    with pytest.raises(RuntimeError, match="publication changed"):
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
        if source:
            grants = [readers[name][1] for name in source["readers"]]
            rows: list[WriteRow] = []
            signals = []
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
            replay.record(signals, enabled=True)
            training_cost += len(signals)
        for arm, results in arms.items():
            results.append(
                replay.rank(query, candidates, "later", 20, enabled=True, ranking_version=arm)
            )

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
