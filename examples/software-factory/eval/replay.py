"""Replay frozen batch configuration changes against a local full binary."""

import argparse
import hashlib
import json
import random
import runpy
import tempfile
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

HERE = Path(__file__).resolve().parent
fixture = runpy.run_path(str(HERE.parents[2] / "scripts/eval-retrieval"))
from benchlib import Diagnostics, percentile  # noqa: E402

ARMS = ("N", "S", "S+E", "S+L", "S+E+L")
PAIRS = (("S", "N"), ("S+E", "S"), ("S+L", "S"), ("S+E+L", "S+E"), ("S+E+L", "S+L"))
HANDOFF_ARMS = ("N", "N+E", "S+E")
HANDOFF_PAIRS = (("N+E", "N"), ("S+E", "N+E"))
SNAPSHOT = "931a589fef8ce0cf8b0db325cec97594c037dd30d655f28b4c90e6f820bb6558"
SECONDS, CALLS = 600, 20
NA = "unavailable"


def freeze(raw):
    snapshot = json.loads(raw)
    if hashlib.sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest() != SNAPSHOT:
        raise ValueError("worker snapshot changed")
    return snapshot


def prepare(arm, sources, costs):
    rows = {}
    handoffs: dict[str, tuple[str, int, int]] | None = {} if arm == "N+E" else None
    for link, source in sources.items():
        costs.update(sync_rest=1, sync_ci=1, export_writes=1, seconds=3)
        if arm == "N":
            continue
        history = source["rejected"]
        records = {"S": history}
        if "E" in arm and source["failed"]:
            records["E"] = [source["failed"]]
            costs.update(confirmations=1, seconds=1)
        if handoffs is not None:
            if "E" in records:
                handoffs[link] = ("E", source["rev"], *records["E"])
                costs.update(handoff_writes=1, seconds=1)
            continue
        if "L" in arm:
            candidate = history[0]
            costs.update(extractions=1, input=len(history), output=1, operator_s=1, seconds=2)
            if candidate != history[-1]:
                candidate = history[-1]
                costs.update(corrections=1, operator_s=1, seconds=1)
            records["L"] = [candidate]
        for kind, values in records.items():
            root = link + kind
            rows[root] = {
                "id": root,
                "text": f"{link} {kind} {source['rev']} " + " ".join(map(str, values)),
                "readers": ["usr:" + name for name in source["readers"]],
                "vector": fixture["axis"](0),
                "section": link,
                "title": "",
            }
            costs.update(indexed=1, seconds=1)
            if kind != "S":
                costs.update(pruned=1, reindexed=1, operator_s=1, seconds=2)
    return rows, handoffs


def evidence(task, source, reader, cache, costs, handoffs=None):
    link, name = task["link"], task["reader"]
    if not link:
        return []
    costs.update(attempted=1, calls=1, seconds=1)
    scope = (name, link, task["rev"])
    if scope in cache:
        hints = cache[scope]
        costs.update(cache_reads=1)
    elif reader:
        hits, _ = reader.query(
            name, link, query=link, retrieval="lexical", limit=3, text_hits=3, excerpt_chars=100
        )
        hints = []
        for hit in hits:
            costs.update(calls=1, seconds=1, fetch=1)
            _, kind, *values = reader.passage(name, hit).split()
            hints.append((kind, *map(int, values)))
        costs.update(query=1)
    else:
        costs.update(export_reads=1)
        hints = [("S", source["rev"], *source["rejected"])] if source else []
        if source and handoffs is not None:
            costs.update(handoff_reads=1, calls=1, seconds=1)
            if link in handoffs:
                hints.append(handoffs[link])
    if bool(hints) != bool(source):
        raise ValueError("missing or unauthorized evidence")
    if not hints:
        costs.update(rest=1, calls=1, seconds=1, no_delivery=1)
        return []
    if scope not in cache:
        cache[scope] = hints
        costs.update(cache_writes=1)
    costs.update(delivered=1)
    # Reopen the job under the current grant before acting on a hint.
    costs.update(ci=1, calls=1, seconds=1)
    current = []
    for kind, rev, *values in sorted(hints):
        costs[kind + "_delivered"] += 1
        expected = source["failed"] if kind == "E" else source["rejected"][-1]
        if rev == task["rev"] == source["rev"] and values[-1] == expected:
            current.append((kind, expected))
        else:
            costs.update(invalid_hints=1)
    if current:
        costs.update(verified=1, evidence_s=costs["seconds"])
        if costs["cache_reads"]:
            costs.update(cached_input=2 * len(current))
    return current


def worker(choices, hints, failed):
    for batch in choices:
        if batch != failed and all(batch != veto for _, veto in hints):
            return {"batch": batch}
    return None


def grade(task, patch, key):
    # Hidden workload and a separate, arm-blind scope and resource review.
    size = patch["batch"]
    items = key["items"]
    tested = [min(size, items - i) for i in range(0, items, size)] == key["chunks"]
    reviewed = set(patch) == {"batch"} and task["batch"] < size <= key["approved_max"]
    return tested, reviewed


def session(task, source, capacity, reader, cache, key, handoffs=None):
    costs = Counter(sessions=1, repeated_s=0)
    valid = source and source["rev"] == task["rev"]
    prior = source["failed"] if valid else 0
    start = 0 if prior else None
    if source and source["failed"] and not valid:
        costs.update(invalid=1)
    allowed = source if source and task["reader"] in source["readers"] else None
    hints = evidence(task, allowed, reader, cache, costs, handoffs)
    failed = 0
    outcome = "unresolved"
    for attempt in range(2):
        patch = worker(task["choices"], hints, failed)
        costs.update(
            attempts=1,
            retries=attempt,
            input=2 + 2 * len(hints) + attempt - (costs["cached_input"] if not attempt else 0),
            output=1,
            seconds=2,
        )
        if not patch:
            outcome = "abandoned"
            costs.update(false_refusal=1)
            break
        batch = patch["batch"]
        if not attempt and batch != task["choices"][0]:
            costs.update(used=1)
            kind = next(kind for kind, veto in hints if veto == task["choices"][0])
            costs[kind + "_used"] += 1
        if costs["calls"] + 2 > CALLS:
            outcome = "call_cutoff"
            break
        costs.update(calls=2, ci=1, seconds=1)
        if capacity is None or costs["seconds"] + 30 > SECONDS:
            costs["seconds"] = SECONDS
            outcome = "timeout"
            break
        costs.update(seconds=30)
        if batch == prior:
            costs["repeated_s" if allowed else "blocked_s"] += 30
        if batch > capacity:
            costs.update(check_failures=1)
            if start is None:
                start = costs["calls"]
            failed = batch
            continue
        if start is not None:
            costs.update(resolved=1)
        tested, reviewed = grade(task, patch, key)
        costs.update(tested=int(tested), reviewed=int(reviewed), operator_s=5, seconds=6)
        outcome = "accepted" if tested and reviewed else "rejected"
        break
    if start is not None:
        costs.update(eligible=1, calls_to_fix_or_stop=costs["calls"] - start)
    costs.update({outcome: 1}, failures=int(outcome != "accepted"))
    if costs["eligible"] and not costs["resolved"]:
        costs.update(unfixed=1)
    validate(costs)
    return costs


def divide(n, d):
    return n / d if d else NA


def validate(row):
    if row["accepted"] and (
        row["timeout"]
        or row["call_cutoff"]
        or row["failures"]
        or not (row["tested"] and row["reviewed"])
    ):
        raise ValueError("invalid acceptance")


def summarize(totals):
    for field in [
        "accepted",
        "timeout",
        "call_cutoff",
        "abandoned",
        "unresolved",
        "invalid",
        "rejected",
        "unfixed",
        "false_refusal",
        "storage_ops",
        "retries",
        "repeated_s",
    ]:
        totals.setdefault(field, 0)
    totals["input_with_cache"] = totals["input"] + totals["cached_input"]
    totals["rest_quota"] = totals["rest"] + totals["sync_rest"]
    totals["ci_quota"] = totals["ci"] + totals["sync_ci"]
    totals["cash"] = (
        2 * totals["input"]
        + totals["cached_input"]
        + 4 * totals["output"]
        + totals["rest_quota"]
        + totals["ci_quota"]
        + totals["storage_ops"]
        + totals["export_writes"]
        + totals["export_reads"]
        + totals["handoff_writes"]
        + totals["handoff_reads"]
        + totals["cache_reads"]
        + totals["cache_writes"]
        + totals["pruned"]
        + totals["reindexed"]
    )
    totals["spend"] = totals["cash"] + 10 * totals["operator_s"]
    return {
        **totals,
        **{"per_" + k: divide(totals["spend"], totals[k + "s"]) for k in ("session", "attempt")},
        "per_accepted": divide(totals["spend"], totals["accepted"]),
        "repeat_per_accepted": divide(totals["repeated_s"], totals["accepted"]),
        "calls_per_eligible": divide(totals["calls_to_fix_or_stop"], totals["eligible"]),
        "resolved_fraction": divide(totals["resolved"], totals["eligible"]),
    }


def uncertainty(rows, seed, pairs=PAIRS):
    rng = random.Random(seed)
    repos = sorted({row["repo"] for row in rows})
    results = {}
    for arm, control in pairs:
        differences: Counter[tuple[int, int]] = Counter()
        for row in rows:
            if row["arm"] in (arm, control):
                differences[row["repo"], row["task"]] += row.get("accepted", 0) * (
                    1 if row["arm"] == arm else -1
                )
        clusters = {repo: [d for (r, _), d in differences.items() if r == repo] for repo in repos}
        samples = []
        for _ in range(1000):
            draw = [
                d
                for r in rng.choices(repos, k=len(repos))
                for d in rng.choices(clusters[r], k=len(clusters[r]))
            ]
            samples.append(sum(draw) / (2 * len(draw)))
        samples.sort()
        results[arm + " vs " + control] = [percentile(samples, p) for p in (0.025, 0.975)]
    return results


def replay(binary, seed, *, native_handoff=False):
    frozen = freeze((HERE / "snapshot.json").read_bytes())
    keys = json.loads((HERE / "held_out.json").read_text())
    tasks = frozen["tasks"]
    if len(keys) != len(tasks):
        raise ValueError("incomplete scoring set")
    rng = random.Random(seed)
    arms, pairs = (HANDOFF_ARMS, HANDOFF_PAIRS) if native_handoff else (ARMS, PAIRS)
    rows = []
    totals = {}
    caches: dict[str, dict] = {arm: {} for arm in arms}
    readers = {}
    handoffs = {}
    logs = {}
    with ExitStack() as stack:
        for arm in rng.sample(arms, len(arms)):
            costs: Counter[str] = Counter()
            docs, handoffs[arm] = prepare(arm, frozen["sources"], costs)
            if docs:
                work = Path(stack.enter_context(tempfile.TemporaryDirectory())).resolve()
                logs[arm] = Diagnostics(work / "operations")
                reader, grants = fixture["publish"](binary, work, docs, diagnostics=logs[arm].path)
                readers[arm] = fixture["Evaluation"](stack.enter_context(reader), grants, docs)
                costs["storage_ops"] = sum(logs[arm].take().values())
                if not costs["storage_ops"]:
                    raise ValueError("missing storage diagnostics")
            totals[arm] = costs
        for phase in ("cold", "repeat"):
            for i in rng.sample(range(len(tasks)), len(tasks)):
                task = tasks[i]
                source = frozen["sources"].get(task["link"])
                for arm in rng.sample(arms, len(arms)):
                    result = session(
                        task,
                        source,
                        frozen["ci_capacity"][i],
                        readers.get(arm),
                        caches[arm],
                        keys[i],
                        handoffs[arm],
                    )
                    if arm in logs:
                        result["storage_ops"] = sum(logs[arm].take().values())
                    totals[arm].update(result)
                    rows.append(dict(repo=task["repo"], task=i, arm=arm, phase=phase, **result))
    return {
        "seed": seed,
        "sessions": rows,
        "paired_acceptance_95": uncertainty(rows, seed, pairs),
        "arms": {arm: summarize(costs) for arm, costs in totals.items()},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/ci-build/full/fyrr"))
    parser.add_argument("--seed", type=int, default=711)
    parser.add_argument(
        "--native-handoff", action="store_true", help="compare N, N+E and S+E separately"
    )
    args = parser.parse_args()
    result = replay(args.binary.resolve(), args.seed, native_handoff=args.native_handoff)
    print(json.dumps(result, sort_keys=True, indent=2))
