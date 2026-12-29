"""Opt-in replay of synthetic batch checks in a closed, runner-owned namespace."""

import json
from collections.abc import Callable
from dataclasses import asdict, dataclass, field

from fyrr_client import Client

START = 1_800_000_000
EXPIRY = START + 3600
OWNER = "ann"


@dataclass(frozen=True)
class Job:
    task: str
    revision: str
    ref: str
    batch: int
    limit: int
    ci_posted: bool

    @property
    def source(self) -> str:
        return f"{self.revision} src/košík.py MAX_BATCH = {self.limit}"

    @property
    def event(self) -> str:
        return json.dumps(
            dict(
                tenant="demo",
                task=self.task,
                run="run-1",
                attempt=1,
                event_seq=2,
                repo="demo/shop",
                branch="fix/košík",
                revision=self.revision,
                check_id=f"batch/{self.batch}",
                status="failed",
                last_verified_stage="check_exited",
                recorded_at=START,
                expires_at=EXPIRY,
                evidence_refs=[self.ref],
            ),
            ensure_ascii=False,
            separators=(",", ":"),
        )


JOBS = (
    Job("cart", "a" * 40, "b" * 32, 8, 4, False),
    Job("order", "c" * 40, "d" * 32, 6, 3, True),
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
        event = json.loads(self.event)
        revision, path, _, _, bound = self.source.split()
        batch = int(event["check_id"].split("/")[1])
        if revision != event["revision"] or event["status"] != "failed" or batch <= int(bound):
            raise ValueError("Evidence does not support a failed over-limit batch")
        return Lesson(
            f"Batch {batch} failed and exceeded the declared limit of {bound}.",
            f"Only while MAX_BATCH = {bound} at this revision.",
            event["repo"],
            path,
            event["check_id"],
            event["evidence_refs"][0],
            event["task"],
            revision,
            method,
            event["expires_at"],
        )


def _read(client: Client, namespace: str, *ids: str) -> tuple[str, dict[str, str]]:
    page = client.fetch(
        namespace,
        {
            "documents": [{"source_id": "_api", "root_id": key} for key in ids],
            "consistency": "strong",
        },
    )
    if page["next_cursor"] or page["document_changed"] or page["metadata"]["stale_version"]:
        return "", {}
    return page["metadata"]["publication_id"], {
        doc["root_id"]: doc["records"][0]["text"]
        for doc in page["documents"]
        if len(doc["records"]) == 1
    }


@dataclass
class Trial:
    namespace: str
    runner: Client
    readers: dict[str, Client]
    job: Job
    _method: str | None = field(default=None, init=False)
    _reviews: dict[str, Lesson] = field(default_factory=dict, init=False)
    extraction: int = field(default=0, init=False)
    verification: int = field(default=0, init=False)

    @property
    def key(self) -> str:
        return "lesson/" + self.job.task

    def _evidence(self, reader: str, revision: str, now: int) -> tuple[str, Evidence | None]:
        job = self.job
        if (
            job not in JOBS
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
    ) -> None:
        if enabled is not True or approved is not True:
            return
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
                "upserts": [
                    {"id": self.key, "text": json.dumps(asdict(lesson)), "readers": ["usr:admin"]}
                ]
            },
        )
        self._method = lesson.method
        self._reviews.clear()

    def lookup(self, reader: str, revision: str, now: int) -> Lesson | None:
        if not self._method or (reader != OWNER and reader not in self._reviews):
            return None
        version, rows = _read(self.runner, self.namespace, self.key)
        current, evidence = self._evidence(reader, revision, now)
        if not evidence or current != version:
            return None
        expected = evidence.derive(self._method)
        if rows.get(self.key) != json.dumps(asdict(expected)):
            return None
        return expected if reader == OWNER or self._reviews.get(reader) == expected else None

    def review(self, reader: str, lesson: Lesson, revision: str, now: int) -> None:
        """Only the runner may record the owner's approval for one named reader."""
        if (
            lesson != self.lookup(OWNER, revision, now)
            or not self._evidence(reader, revision, now)[1]
        ):
            raise ValueError("Review needs current evidence")
        self._reviews[reader] = lesson


@dataclass
class Score:
    accepted: int = 0
    correct_first: int = 0
    rework: int = 0
    work: int = 0
    extraction: int = 0
    verification: int = 0
    maintenance: int = 0
    retirement: int = 0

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
    """Replay once after extraction with fresh, unreviewed trials. Retire the candidates."""
    if tuple(t.job for t in trials) != JOBS:
        raise ValueError("Keep every assignment")
    scores = {arm: Score() for arm in ("S", "S+E", "S+L", "S+E+L")}
    for trial in trials:
        job = trial.job
        if set(trial.readers) != {OWNER, "bob"}:
            raise ValueError("Audit both identities")
        peer = trial.readers["bob"].iter_documents(trial.namespace, consistency="strong")
        if any(hit["root_id"] == trial.key for hit in peer) or trial.lookup(
            "bob", job.revision, now
        ):
            private_leak = True
        # Identical VCS checkout, job choices and ordinary CI snapshot for all four arms.
        _, originals = _read(trial.readers[OWNER], trial.namespace, job.ref)
        source = originals.get(job.ref)
        _, evidence = trial._evidence(OWNER, job.revision, now)
        for arm, score in scores.items():
            score.work += 1
            event = evidence.event if "+E" in arm and evidence else None
            if "+E" in arm:
                score.work += 1
            lesson = None
            if "+L" in arm:
                score.extraction += trial.extraction
                score.verification += trial.verification
                if trial._method:
                    score.maintenance += 2
                    score.retirement += 1
                    lesson = trial.lookup(OWNER, job.revision, now)
            if source != job.source:
                continue
            # The worker checks the source bound immediately on a failure signal,
            # otherwise after trying the requested batch. CI grades each attempt.
            bound = int(source.split()[-1])
            failed = job.ci_posted or (event and json.loads(event)["status"] == "failed")
            choice = (
                bound
                if failed or (lesson and lesson.check_id == f"batch/{job.batch}")
                else job.batch
            )
            score.work += 10
            score.correct_first += choice <= job.limit
            if choice > job.limit:
                score.rework += 1
                score.work += 10
                choice = bound
            score.accepted += choice <= job.limit
        if trial._method:
            trial.runner.write(trial.namespace, {"deletes": [trial.key]})
    return Comparison(scores, private_leak)
