"""Resolve trusted runner inputs under the current reader's grants."""

import json
from dataclasses import dataclass, field

from auto_learning import Runner
from code_history import history
from code_impact import Report
from code_memory import Memory, Target
from error_recall import Recall
from recovery.check_event import Job as CheckJob
from refs.factory_refs import Batch, Handoff, Location
from shared_activity import Activity
from startup.startup import NOTICE, lookup
from task_memory import Job
from working_brief import Branch

from fyrr_client import Client
from fyrr_client.models import FetchDocument


@dataclass
class Selection:
    """Pin upstream citations or exact published summaries for one strong query."""

    client: Client
    namespace: str
    manual: bool
    pins: dict[str, Location | str] = field(default_factory=dict)
    gaps: list[str] = field(default_factory=list)

    def _expect(self, root: str, value: Location | str) -> None:
        if self.pins.setdefault(root, value) != value:
            raise ValueError("conflicting evidence for a task row")

    def pin(self, location: Location) -> None:
        if location.namespace != self.namespace or location.source != "_api":
            raise ValueError("unexpected evidence source")
        # Task rows contain a single approved record. Return it from the beginning.
        self._expect(location.root, location._replace(start=0))

    def startup(self, refs: list[FetchDocument], handoff: Handoff) -> None:
        packet = lookup(self.client, self.namespace, "", refs)
        result = json.loads(packet.removeprefix(NOTICE.encode()))
        if result["outcome"] != "ok":
            self.gaps.append("startup")
        for item in result["evidence"]:
            token = item["evidence_ref"]
            if handoff.read(self.client, evidence_ref=token) == (item["excerpt"],):
                self.pin(Location.decode(token))
            else:
                self.gaps.append("revalidation")

    def impact(self, report: Report) -> None:
        self.gaps.extend(report["gaps"])
        if "incomplete_index" in report["gaps"]:
            self.gaps.append("compiler")
        for citation in report["pre_edit"]:
            self.pin(Location.decode(citation["evidence_ref"]))
        for findings in report["post_edit"].values():
            for finding in findings:
                for hop in finding["path"]:
                    self.pin(Location.decode(hop["evidence_ref"]))

    def history(self, repo: str, path: str, default: str, settings: dict[str, object]) -> None:
        result = history.trace(
            self.client,
            self.namespace,
            repo,
            path,
            settings=settings,
            default=default,
            releases=set(),
        )
        self.gaps.extend(result["history_gaps"])
        for event in result["timeline"]:
            self.pin(Location.decode(event["evidence_ref"]))

    def linked(self, memory: Memory, actor: str, target: Target) -> None:
        hints = memory.recall(actor, target)
        if not any(hint.actionable and hint.advice for hint in hints):
            self.gaps.append("linked_memory")
        for hint in hints:
            if hint.actionable and hint.advice:
                for ref in hint.advice.review.evidence_refs:
                    window = ref["window"]
                    if window:
                        self.pin(
                            Location(
                                memory.book.namespace,
                                ref["source_id"],
                                ref["root_id"],
                                window["record_id"],
                                window["revision"],
                                window["start"],
                            )
                        )

    def failure(
        self,
        trigger: Recall,
        job: CheckJob,
        category: str,
        *,
        api_key: str,
        approved: dict[str, Batch],
        path: str,
    ) -> None:
        if self.manual:
            # An explicit question or detail lookup needs a fresh grant and event check.
            trigger = Recall(
                trigger.store,
                trigger.principal,
                trigger.reader_url,
                trigger.namespace,
                live=trigger.live,
            )
        hints = trigger.lookup(job, category, api_key=api_key, approved=approved, path=path)
        if not hints:
            self.gaps.append("error_recall")
        for hint in hints:
            self.pin(Location.decode(hint["evidence_ref"]))

    def activity(self, activity: Activity, work: Job, path: str, root: str) -> None:
        hint = activity.hint(work.author, work, paths=(path,))
        if hint["status"] != "active" or not hint["shared_paths"]:
            self.gaps.append("related_work")
        elif hint["pending_answer"] or not hint["blocking_question"]:
            self._expect(root, hint["blocking_question"] or hint["next_known_step"])

    def brief(self, branch: Branch, actor: str, root: str) -> None:
        data = branch.resume(self.client, actor)
        if data:
            self._expect(root, data["goal"]["text"])
        else:
            self.gaps.append("briefs")

    def lesson(self, runner: Runner, actor: str, root: str) -> None:
        candidate = runner.recall(actor, "startup", "reviewed_durable_lesson")
        if candidate:
            self._expect(root, candidate.decision)
        else:
            self.gaps.append("approved_lessons")
