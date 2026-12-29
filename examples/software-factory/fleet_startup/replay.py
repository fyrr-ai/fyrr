"""Measure reference reuse against fresh searches on the same fleet workload."""

import asyncio
import json
import shutil
import subprocess
import sys
import tempfile
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
from time import time

import httpx

from fyrr_client import Client

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "load"))

from load.replay import BASELINES, SIZES, Report, Rows, Run, compare
from local import HUMAN, WRITER, Local, fixture
from refs.factory_refs import EvidenceRef, Handoff, Scope

TASK = "release"
REPO = "org/repo"
COUNTS = ("original_search", "reuse", "revalidation", "rejection", "fallback", "refresh")


class Deployment(Local):
    """Publish the load fixture with the task fields required by Handoff."""

    def publish(self, changes: Rows, grants: dict[int, list[str]]) -> None:
        settings = self.settings
        for i in range(WRITER + 1):
            settings += f'[[identity.api_keys]]\nname = "load{i}"\nkey = {{ env = "LOAD_{i}" }}\n'
            if i == WRITER:
                settings += 'roles = ["write"]\n'
            else:
                tokens = ["grp:" + team for team in grants[i]]
                settings += f"readers = {json.dumps(tokens)}\n"
        self.config.write_text(settings)
        if self.server is None:
            subprocess.run(
                [*self.base, "writer", "keys"],
                env=self.env,
                check=True,
                timeout=15,
                stdout=subprocess.DEVNULL,
            )
        rows = [
            dict(
                id=root,
                text=text,
                readers=["grp:" + root],
                project=REPO,
                task_key=TASK,
                active=True,
                updated_at="2026-01-01T00:00:00Z",
            )
            for root, text in changes.items()
        ]
        attributes = {"task_key": "string", "active": "bool"}
        with fixture["serve"](self.base, self.env, "writer", self.writer) as server:
            status, body, _ = server.call(
                "POST",
                fixture["PATH"] + "documents",
                self.env[f"LOAD_{WRITER}"],
                json.dumps(dict(upserts=rows, settings={"attributes": attributes})).encode(),
                timeout=15,
            )
            if status != 200 or body["upserted"] != len(rows):
                raise RuntimeError(f"incomplete publication (HTTP {status})")
        if self.server is None:
            full = Path(shutil.which("fyrr") or "fyrr")
            reader = full.parent.parent / "reader/fyrr"
            base = self.base.copy()
            if full.parent.name == "full" and reader.is_file():
                base[0] = str(reader)
            self.server = self.stack.enter_context(
                fixture["serve"](base, self.env, "reader", self.reader)
            )


class Meter(httpx.HTTPTransport):
    calls = 0

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        self.calls += 1
        response = super().handle_request(request)
        if response.status_code in (429, 503) or "Retry-After" in response.headers:
            # Never turn reader admission refusal into a fallback search.
            response.close()
            raise RuntimeError("reader admission refused")
        return response


class Lookup:
    """One serialized handoff per fixed key and job, including the human."""

    def __init__(self, local: Deployment, scope: int) -> None:
        self.meter = Meter()
        self.client = local.stack.enter_context(
            Client(
                f"http://{local.reader}",
                api_key=local.env[f"LOAD_{scope}"],
                transport=self.meter,
                max_retries=0,
                timeout=10,
            )
        )
        self.job = Scope("tenant", REPO, TASK, "v1", time(), time() + 120)
        self.runner: Handoff | None = None

    def check(
        self, worker: Client, namespace: str, refs: tuple[EvidenceRef, ...]
    ) -> set[EvidenceRef]:
        # Inspect actual IDs before scoring the returned literal passages.
        if worker is not self.client or any(ref.root not in self.grants for ref in refs):
            raise RuntimeError("forbidden evidence")
        self.roots = [ref.root for ref in refs]
        return set(refs)

    def read(self, grants: list[str], reuse: bool) -> tuple[Rows, Counter[str], int]:
        self.grants = grants
        self.roots = []
        if not reuse or self.runner is None:
            self.runner = Handoff(
                self.job,
                {"eval": 2},
                assignment={self.client: self.job}.get,
                live=self.check,
            )
        before = self.runner.counts.copy()
        calls = self.meter.calls
        passages = self.runner.read(self.client)
        rows = dict(zip(self.roots, passages, strict=True))
        return rows, self.runner.counts - before, self.meter.calls - calls


class Search(Run):
    def __init__(self, arm: str, scopes: list[int], local: Deployment) -> None:
        super().__init__(arm, scopes, local)
        self.deployment = local
        self.lookups: dict[int, Lookup] = {}
        self.counts = Counter(dict.fromkeys(COUNTS, 0))

    async def lookup(self, scope: int) -> Rows:
        if scope not in self.lookups:
            self.lookups[scope] = Lookup(self.deployment, scope)
        rows, counts, calls = await asyncio.get_running_loop().run_in_executor(
            self.deployment.pool,
            self.lookups[scope].read,
            self.source.grants[scope],
            self.arm == "reuse",
        )
        self.costs["http_reader_calls"] += calls
        self.counts.update(counts)
        return rows

    async def wave(self, phase: str) -> Report:
        before = self.counts.copy()
        report = await super().wave(phase)
        report["references"] = self.counts - before
        return report

    async def measure(self) -> Report:
        report = await super().measure()
        report["references"] = self.counts
        return report


async def replay() -> Report:
    results: Report = {}
    for mode in ("identical", "mixed"):
        rows = []
        crossover: Report = dict.fromkeys(("fresh", *BASELINES), "not_reached")
        for n in SIZES:
            scopes = [i % HUMAN if mode == "mixed" else 0 for i in range(n)] + [HUMAN]
            with ExitStack() as stack:
                runs = [Run(arm, scopes, None) for arm in BASELINES]
                for arm in ("fresh", "reuse"):
                    work = Path(stack.enter_context(tempfile.TemporaryDirectory()))
                    runs.append(Search(arm, scopes, Deployment(work.resolve(), stack)))
                async with asyncio.TaskGroup() as group:
                    tasks = {r.arm: group.create_task(r.measure()) for r in runs}
                reports = {arm: task.result() for arm, task in tasks.items()}
            reuse = reports["reuse"]
            comparisons = {}
            for arm in crossover:
                other = reports[arm]
                comparisons[arm] = compare(reuse, other)
                if (
                    crossover[arm] == "not_reached"
                    and reuse["quality"]
                    and other["quality"]
                    and reuse["cost_per_accepted"] <= other["cost_per_accepted"]
                ):
                    crossover[arm] = n
            rows.append(dict(workers=n, arms=reports, comparisons=comparisons))
        results[mode] = dict(rows=rows, break_even=crossover)
    return results


if __name__ == "__main__":
    print(json.dumps(asyncio.run(replay()), sort_keys=True, indent=2))
