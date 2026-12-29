"""Opt-in replay of synthetic batch checks in a closed, runner-owned namespace."""

import json
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from importlib import import_module
from typing import Any

from decisions.reviewed import Decisions, Review, Scope
from recovery.check_event import CheckEvent, validate_event

from fyrr_client import Client
from fyrr_client.models import FetchDocument, FetchedRecord

replay = import_module("eval.replay")
START = 1_800_000_000
EXPIRY = START + 3600
OWNER = "ann"


@dataclass(frozen=True)
class Job:
    task: str
    revision: str
    ref: str
    batch: int
    limit: int = 0
    ci_posted: bool = False
    rejected: tuple[int, ...] = ()
    repo: str = "demo/shop"
    branch: str = "fix/košík"
    readers: tuple[str, ...] = ("ann", "bob")

    @property
    def source(self) -> str:
        setting = (
            "rejected = " + ",".join(map(str, self.rejected))
            if self.rejected
            else f"MAX_BATCH = {self.limit}"
        )
        return f"{self.revision} src/košík.py {setting}"

    @property
    def event(self) -> str:
        if not self.batch:
            raise ValueError("No confirmed failure")
        event = CheckEvent(
            tenant="demo",
            task=self.task,
            run="run-1",
            attempt=1,
            event_seq=2,
            repo=self.repo,
            branch=self.branch,
            revision=self.revision,
            check_id=f"batch/{self.batch}",
            status="failed",
            last_verified_stage="check_exited",
            recorded_at=START,
            expires_at=EXPIRY,
            evidence_refs=[self.ref],
        )
        return json.dumps(
            validate_event(event),
            ensure_ascii=False,
            separators=(",", ":"),
        )


JOBS = (
    Job("cart", "a" * 40, "b" * 32, 8, 4, False),
    Job("order", "c" * 40, "d" * 32, 6, 3, True),
)

SNAPSHOT = replay.freeze((replay.HERE / "snapshot.json").read_bytes())
FROZEN_JOBS = tuple(
    Job(
        task["link"],
        f"{source['rev']:040x}",
        f"{i:032x}",
        source["failed"],
        rejected=tuple(source["rejected"]),
        repo=f"demo/repo-{task['repo']}",
        branch="main",
        readers=tuple(source["readers"]),
    )
    for i, task in enumerate(SNAPSHOT["tasks"], 1)
    if task["link"] in SNAPSHOT["sources"]
    for source in [SNAPSHOT["sources"][task["link"]]]
)


@dataclass(frozen=True)
class Lesson:
    statement: str
    condition: str
    repo: str
    path: str
    check_id: str
    source_ref: str
    event_ref: str
    revision: str
    method: str
    expires_at: int
    owner: str = OWNER


@dataclass
class LocalModel:
    propose: Callable[[str, str], str]
    inputs: tuple[str, ...]
    egress: str
    price: int
    cap: int
    spent: int = field(default=0, init=False)

    def authorize(self) -> None:
        if not (
            self.inputs == ("check_event", "source")
            and self.egress == "none"
            and type(self.price) is int
            and type(self.cap) is int
            and 0 <= self.price <= self.cap - self.spent
        ):
            raise ValueError("Undeclared inputs, egress or spend")
        self.spent += self.price


@dataclass(frozen=True)
class Evidence:
    source: str
    event: str

    def derive(self, method: str) -> Lesson:
        event = validate_event(json.loads(self.event))
        revision, path, kind, _, bound = self.source.split()
        batch = int(event["check_id"].split("/")[1])
        if revision != event["revision"] or event["status"] != "failed":
            raise ValueError("Unconfirmed failure")
        if kind == "rejected":
            statement = f"Batch {batch} failed at this revision."
            condition = "Recheck when the revision or rejection history changes."
        elif kind == "MAX_BATCH" and batch > int(bound):
            statement = f"Batch {batch} failed and exceeded the declared limit of {bound}."
            condition = f"Only while MAX_BATCH = {bound} at this revision."
        else:
            raise ValueError("Evidence does not support a failed over-limit batch")
        return Lesson(
            statement,
            condition,
            event["repo"],
            path,
            event["check_id"],
            event["evidence_refs"][0],
            event["task"],
            revision,
            method,
            event["expires_at"],
        )


def _records(client: Client, namespace: str, *ids: str) -> tuple[str, dict[str, FetchedRecord]]:
    page = client.fetch(
        namespace,
        {
            "documents": [{"source_id": "_api", "root_id": key} for key in ids],
            "consistency": "strong",
        },
    )
    if (
        page["next_cursor"]
        or page["document_changed"]
        or page["metadata"]["stale_version"]
        or page["metadata"]["degraded"]
    ):
        return "", {}
    return page["metadata"]["publication_id"], {
        doc["root_id"]: doc["records"][0] for doc in page["documents"] if len(doc["records"]) == 1
    }


def _read(client: Client, namespace: str, *ids: str) -> tuple[str, dict[str, str]]:
    version, records = _records(client, namespace, *ids)
    return version, {key: record["text"] for key, record in records.items()}


@dataclass
class Trial:
    namespace: str
    runner: Client
    readers: dict[str, Client]
    job: Job
    _method: str | None = field(default=None, init=False)
    extraction: int = field(default=0, init=False)
    verification: int = field(default=0, init=False)

    @property
    def key(self) -> str:
        return "lesson/" + self.job.task

    @property
    def decisions(self) -> Decisions:
        return Decisions(
            self.namespace,
            "main",
            "usr:admin",
            self.runner,
            self.readers,
            {("_api", self.job.ref)},
            {("_api", self.job.task)},
        )

    def scope(self, revision: str) -> Scope:
        return Scope("main", revision, ["src/košík.py"], ["MAX_BATCH"], [f"batch/{self.job.batch}"])

    def _evidence(self, reader: str, revision: str, now: int) -> tuple[str, Evidence | None]:
        job = self.job
        if (
            not job.batch
            or (job not in JOBS and job not in FROZEN_JOBS)
            or reader not in self.readers
            or revision != job.revision
            or not START <= now < EXPIRY
        ):
            return "", None
        version, rows = _read(self.readers[reader], self.namespace, job.ref, job.task)
        # Exact bytes pin the whole approved pair, including fields, status and evidence link.
        if rows.get(job.ref) != job.source or rows.get(job.task) != job.event:
            return "", None
        return version, Evidence(rows[job.ref], rows[job.task])

    def extract(
        self,
        revision: str,
        now: int,
        *,
        enabled: bool = False,
        approved: bool = False,
        model: LocalModel | None = None,
    ) -> Lesson | None:
        if enabled is not True or approved is not True:
            return None
        self.verification += 1
        _, evidence = self._evidence(OWNER, revision, now)
        if not evidence:
            raise ValueError("Missing or unapproved evidence")
        self.extraction += 2
        lesson = evidence.derive("local-model" if model else "rule")
        if model:
            model.authorize()
            self.extraction += model.price
            proposed = model.propose(evidence.event, evidence.source)
            if type(proposed) is not str or proposed != lesson.statement:
                raise ValueError("Unsupported statement")
        self.runner.write(
            self.namespace,
            {
                # A replacement must never inherit an earlier review.
                "deletes": ["review/" + self.job.task],
                "upserts": [
                    {"id": self.key, "text": json.dumps(asdict(lesson)), "readers": ["usr:admin"]}
                ],
            },
        )
        self._method = lesson.method
        return lesson

    def review(self, audience: list[str], lesson: Lesson, revision: str, now: int) -> None:
        """Only the runner may approve the exact private candidate for named readers."""
        job = self.job
        version, records = _records(self.runner, self.namespace, self.key, job.ref, job.task)
        current, evidence = self._evidence(OWNER, revision, now)
        if (
            not self._method
            or not evidence
            or current != version
            or lesson != evidence.derive(self._method)
            or records.keys() != {self.key, job.ref, job.task}
            or records[self.key]["text"] != json.dumps(asdict(lesson))
        ):
            raise ValueError("Review needs the current candidate and evidence")
        refs: list[FetchDocument] = []
        for key in (job.ref, job.task):
            record = records[key]
            refs.append(
                {
                    "source_id": "_api",
                    "root_id": key,
                    "window": {
                        "record_id": record["record_id"],
                        "revision": record["revision"],
                        "start": 0,
                        "end": len(record["text"]),
                    },
                }
            )
        scope = self.scope(revision)
        review = Review(
            scope,
            "counterexample",
            "confirmed_outcome",
            datetime.fromtimestamp(now, UTC).date().isoformat(),
            refs,
            lesson.statement,
            lesson.condition,
        )
        self.decisions.promote(job.task, review, scope, audience=audience, approved=True)

    def lookup(self, reader: str, revision: str, now: int) -> Lesson | None:
        if not self._method or not START <= now < EXPIRY:
            return None
        advice = self.decisions.lookup(self.job.task, reader, self.scope(revision))
        if not advice or advice.passages != [self.job.source, self.job.event]:
            return None
        lesson = Evidence(*advice.passages).derive(self._method)
        if (advice.review.reason, advice.review.replace_when) != (
            lesson.statement,
            lesson.condition,
        ):
            return None
        return lesson


@dataclass
class Score:
    sessions: int = 0
    timeouts: int = 0
    accepted: int = 0
    correct_first: int = 0
    rework: int = 0
    work: int = 0
    extraction: int = 0
    verification: int = 0
    maintenance: int = 0
    retirement: int = 0

    def run(
        self,
        arm: str,
        trial: Trial | None,
        task: dict[str, Any],
        capacity: int | None,
        key: dict[str, Any],
        now: int,
    ) -> None:
        self.sessions += 1
        hints = []
        if trial:
            job = trial.job
            reader, revision = task["reader"], f"{task['rev']:040x}"
            self.work += 1
            _, rows = _read(trial.readers[reader], trial.namespace, job.ref)
            if revision == job.revision and rows.get(job.ref) == job.source:
                hints.append(("S", job.rejected[-1]))
            if "+E" in arm:
                self.work += 1
                if trial._evidence(reader, revision, now)[1]:
                    hints.append(("E", job.batch))
            if "+L" in arm and trial.lookup(reader, revision, now):
                hints.append(("L", job.batch))
        failed = 0
        for attempt in range(2):
            patch = replay.worker(task["choices"], hints, failed)
            if not patch:
                return
            self.work += 10
            if capacity is None:
                self.timeouts += 1
                return
            if patch["batch"] > capacity:
                failed = patch["batch"]
                self.rework += 1
                continue
            if all(replay.grade(task, patch, key)):
                self.correct_first += attempt == 0
                self.accepted += 1
            return

    @property
    def cost(self) -> int:
        return self.work + self.extraction + self.verification + self.maintenance + self.retirement


@dataclass(frozen=True)
class Comparison:
    scores: dict[str, Score]
    private_leak: bool

    def delta(self, baseline: str) -> Score:
        before = self.scores[baseline]
        after = self.scores[baseline + "+L"]
        return Score(**{k: v - getattr(before, k) for k, v in asdict(after).items()})

    @property
    def rollout(self) -> bool:
        if self.private_leak:
            return False
        for baseline in ("S", "S+E"):
            diff = self.delta(baseline)
            if diff.accepted < 0 or diff.correct_first < 0 or diff.rework > 0:
                return False
            if diff.accepted == 0 and diff.cost >= 0:
                return False
        return True


def compare(trials: tuple[Trial, ...], now: int, *, private_leak: bool = False) -> Comparison:
    """Grade every frozen allocation twice, then retire both private records."""
    if tuple(t.job for t in trials) != FROZEN_JOBS:
        raise ValueError("Keep every assignment")
    keys = json.loads((replay.HERE / "held_out.json").read_bytes())
    scores = {arm: Score() for arm in replay.ARMS if arm != "N"}
    by_link = {t.job.task: t for t in trials}
    first = trials[0]
    if set(first.readers) != {"ann", "ben"} or any(
        t.namespace != first.namespace or t.readers != first.readers for t in trials
    ):
        raise ValueError("Audit both identities in one namespace")
    for name, client in first.readers.items():
        allowed = {}
        for job in FROZEN_JOBS:
            if name in job.readers:
                allowed[job.ref] = job.source
                if job.batch:
                    allowed[job.task] = job.event
        for hit in client.iter_documents(first.namespace, consistency="strong"):
            root = hit["root_id"]
            _, rows = _read(client, first.namespace, root)
            if root not in allowed or rows.get(root) != allowed[root]:
                private_leak = True
    for task, capacity, key in zip(SNAPSHOT["tasks"], SNAPSHOT["ci_capacity"], keys, strict=True):
        trial = by_link.get(task["link"])
        for arm, score in scores.items():
            if trial and "+L" in arm:
                score.extraction += trial.extraction
                score.verification += trial.verification
                if trial._method:
                    score.maintenance += 2
                    score.retirement += 1
            for _ in range(2):
                score.run(arm, trial, task, capacity, key, now)
    for trial in trials:
        if trial._method:
            trial.decisions.withdraw(trial.job.task)
            trial.runner.write(trial.namespace, {"deletes": [trial.key]})
    return Comparison(scores, private_leak)
