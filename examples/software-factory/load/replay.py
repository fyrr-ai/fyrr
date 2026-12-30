"""Measure concurrent evidence lookups on a disposable local deployment."""

import asyncio
import json
import tempfile
from collections import Counter
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path
from time import monotonic
from typing import Any

from local import HUMAN, Local, bench

NA = "unavailable"
BASELINES = ("export", "native")
SIZES = (1, 5, 30)
PHASES = ("cold_import", "idle_sync", "content_updates")
Report = dict[str, Any]
Rows = dict[str, str]


def divide(n: float, d: float) -> float | str:
    return n / d if d else NA


class Source:
    """Simulated bulk sync or per-principal prefetch, with a separate CI quota."""

    def __init__(self) -> None:
        self.rest: Counter[str] = Counter()
        self.ci: Counter[str] = Counter()
        self.grants = {i: ["all", f"team{i}"] for i in range(HUMAN + 1)}
        self.rows = {f"team{i}": f"Verdict option {i}" for i in self.grants}
        self.rows["all"] = "Verdict pondělí"

    def sync(self, phase: str, scope: int | None = None) -> Rows:
        if self.rest.total() + 2 > 40:
            raise RuntimeError("REST allowance exhausted")
        self.rest["permission_checks"] += 1
        self.rest[phase] += 1
        if phase == "idle_sync":
            return {}
        if phase == "content_updates":
            self.grants[0] = ["all"]
            self.rows["all"] = "Verdict úterý"
        if scope is not None:
            return {k: self.rows[k] for k in self.grants[scope]}
        return self.rows.copy() if phase == "cold_import" else {"all": self.rows["all"]}

    def native_pages(self, phase: str, scopes: list[int]) -> Iterator[tuple[int, Rows]]:
        for scope in sorted(set(scopes)):
            yield scope, self.sync(phase, scope)

    async def confirm(self, peers_done: asyncio.Event) -> float:
        # Only the release task needs this independently metered check.
        started = monotonic()
        responses = [("checks", 429, {"Retry-After": "2"}), ("retries", 200, {})]
        for kind, status, headers in responses:
            self.ci[kind] += 1
            if status == 200:
                return monotonic() - started
            delay = int(headers["Retry-After"])
            await asyncio.sleep(delay)
            if monotonic() - started < delay:
                raise RuntimeError("early CI retry")
            await peers_done.wait()
        raise RuntimeError("CI retry budget exhausted")


class Run:
    def __init__(self, arm: str, scopes: list[int], local: Local | None) -> None:
        if len(scopes) > max(SIZES) + 1 or any(i not in range(HUMAN + 1) for i in scopes):
            raise ValueError("load exceeds admission limits")
        self.arm, self.scopes, self.local = arm, scopes, local
        self.source = Source()
        self.costs: Counter[str] = Counter(
            http_reader_calls=0, object_store_requests=0, local_ops=0
        )
        self.export: Rows = {}
        self.grants: dict[int, list[str]] = {}
        self.cache: dict[int, Rows] = {}
        self.samples: list[float] = []

    async def refresh(self, phase: str) -> None:
        if self.arm == "native":
            for scope, page in self.source.native_pages(phase, self.scopes):
                if page:
                    self.cache[scope] = page
                    self.costs["local_ops"] += 1
        else:
            changes = self.source.sync(phase)
            if self.local and changes:
                await asyncio.get_running_loop().run_in_executor(
                    self.local.pool, self.local.publish, changes, self.source.grants
                )
            elif not self.local:
                self.grants = self.source.grants.copy()
                self.export.update(changes)
                self.costs["local_ops"] += len(changes)

    async def lookup(self, scope: int) -> Rows:
        if self.local:
            self.costs["http_reader_calls"] += 1
            return await asyncio.get_running_loop().run_in_executor(
                self.local.pool, self.local.query, scope
            )
        self.costs["local_ops"] += 1
        if self.arm == "native":
            return self.cache[scope]
        return {k: self.export[k] for k in self.grants[scope]}

    async def wave(self, phase: str) -> Report:
        moved = phase == "content_updates"
        before = self.costs.copy()
        prior = self.source.rest.total() + self.source.ci.total()
        started = monotonic()
        batch: Report = dict(accepted=0, misses=0, forbidden=0, invalid=0, progress=0)
        pending: dict[int, asyncio.Task[Rows]] = {}
        peers_done = asyncio.Event()

        async def work(index: int, scope: int) -> None:
            await publication
            # One query in this wave. Never retain a future across a grant refresh.
            if scope not in pending:
                pending[scope] = group.create_task(self.lookup(scope))
            hits = await pending[scope]
            if index == 0 and confirmation:
                batch["retry_wait_s"] = await confirmation
            expected = {"all": "Verdict úterý" if moved else "Verdict pondělí"}
            if not (moved and scope == 0):
                expected[f"team{scope}"] = f"Verdict option {scope}"
            batch["forbidden"] += len(hits.keys() - expected.keys())
            if batch["forbidden"]:
                raise RuntimeError("forbidden evidence")
            verified = len(hits.items() & expected.items())
            batch["invalid"] += len(expected) - verified
            elapsed = (monotonic() - started) * 1000
            during_backoff = (
                confirmation is not None and not confirmation.done() and hits == expected
            )
            if scope == HUMAN:
                batch["human_ms"] = elapsed
                batch["human_during_backoff"] = during_backoff
            else:
                batch["progress"] += int(during_backoff)
                batch["accepted"] += verified
                batch["misses"] += 2 - verified
                self.samples.extend([elapsed] * verified)

        async with asyncio.timeout(30), asyncio.TaskGroup() as group:
            confirmation = group.create_task(self.source.confirm(peers_done)) if moved else None
            publication = group.create_task(self.refresh(phase))
            group.create_task(work(0, self.scopes[0]))
            async with asyncio.TaskGroup() as peers:
                for i, scope in enumerate(self.scopes[1:], 1):
                    peers.create_task(work(i, scope))
            peers_done.set()
        if self.local:
            self.costs["object_store_requests"] += (
                self.local.log.take().total() + self.local.reader_log.take().total()
            )
        batch["source_requests"] = self.source.rest.total() + self.source.ci.total() - prior
        return {**batch, **(self.costs - before)}

    async def measure(self) -> Report:
        start = monotonic()
        phases = {phase: await self.wave(phase) for phase in PHASES}
        seconds = monotonic() - start
        if self.local and not self.costs["object_store_requests"]:
            raise RuntimeError("missing storage diagnostics")
        self.samples.sort()
        accepted = len(self.samples)
        total = self.source.rest.total() + self.source.ci.total()
        return dict(
            phases=phases,
            rest=self.source.rest,
            ci=self.source.ci,
            source_requests=total,
            repeated_source=total - phases["cold_import"]["source_requests"],
            **self.costs,
            accepted=accepted,
            quality=all(p["invalid"] == 0 for p in phases.values()),
            correct_per_minute=divide(60 * accepted, seconds),
            p50_ms=bench["percentile"](self.samples, 0.5) if accepted else NA,
            p95_ms=bench["percentile"](self.samples, 0.95) if accepted else NA,
            cost_per_accepted=divide(total + self.costs.total(), accepted),
        )


def compare(fyrr: Report, baseline: Report) -> Report:
    ratio = divide(baseline["repeated_source"], fyrr["repeated_source"])
    passed = fyrr["quality"] and baseline["quality"] and isinstance(ratio, float) and ratio >= 10
    return dict(ratio=ratio, tenfold="pass" if passed else "miss")


async def replay() -> Report:
    results: Report = {}
    for mixed in (False, True):
        rows = []
        crossover: Report = dict.fromkeys(BASELINES, "not_reached")
        for n in SIZES:
            scopes = [i % HUMAN if mixed else 0 for i in range(n)] + [HUMAN]
            with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
                local = Local(Path(tmp).resolve(), stack)
                arms = ("fyrr", *BASELINES)
                runs = [Run(a, scopes, local if a == "fyrr" else None) for a in arms]
                async with asyncio.TaskGroup() as group:
                    tasks = {r.arm: group.create_task(r.measure()) for r in runs}
                reports = {arm: task.result() for arm, task in tasks.items()}
            comparisons = {}
            fyrr = reports["fyrr"]
            for arm in BASELINES:
                other = reports[arm]
                comparisons[arm] = compare(fyrr, other)
                if (
                    crossover[arm] == "not_reached"
                    and fyrr["quality"]
                    and other["quality"]
                    and fyrr["cost_per_accepted"] <= other["cost_per_accepted"]
                ):
                    crossover[arm] = n
            rows.append(dict(workers=n, arms=reports, comparisons=comparisons))
        results["mixed" if mixed else "identical"] = dict(rows=rows, break_even=crossover)
    return results


if __name__ == "__main__":
    print(json.dumps(asyncio.run(replay()), sort_keys=True, indent=2))
