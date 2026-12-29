"""Revalidate a runner-approved check before a fresh worker sees any state."""

import json
from collections.abc import Mapping
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from time import time

from recovery import check_event
from refs.factory_refs import UNAVAILABLE, EvidenceRef
from task_memory import Job, TaskMemory

from fyrr_client import Client


@dataclass(frozen=True)
class Recovery:
    job: Job
    run: str
    attempt: int
    event_seq: int
    check_id: str
    namespace: str
    sources: tuple[EvidenceRef, ...]
    patch_id: str | None = None
    dirty: bool = False

    def check(self) -> check_event.Job:
        """Bind each opaque runner ID to its assignment and original source window."""
        if not 1 <= len(self.sources) <= 5:
            raise ValueError("expected one to five evidence references")
        if len({(ref.source, ref.root) for ref in self.sources}) != len(self.sources):
            raise ValueError("duplicate document in recovery evidence")
        refs = []
        for ref in self.sources:
            key = [self.job.assignment, self.namespace, ref, self.dirty]
            refs.append(sha256(json.dumps(key).encode()).hexdigest()[:32])
        check: check_event.Job = {
            "tenant": self.job.tenant,
            "repo": self.job.repo,
            "task": self.job.task,
            "branch": self.job.branch,
            "revision": self.job.revision,
            "run": self.run,
            "attempt": self.attempt,
            "event_seq": self.event_seq,
            "check_id": self.check_id,
            "evidence_refs": refs,
        }
        if self.patch_id is not None:
            check["patch_id"] = self.patch_id
        return check

    @property
    def approval_id(self) -> str:
        key = json.dumps(self.check(), sort_keys=True)
        return sha256(key.encode()).hexdigest()

    def approve(self, memory: TaskMemory) -> bool:
        """Register a machine permission before launch. No worker input or result."""
        record = memory.run(
            self.job,
            self.job.author,
            {
                "op": "remember",
                "id": self.approval_id,
                "text": "check",
                "reason": "restart",
                "evidence_refs": self.check()["evidence_refs"],
            },
        )
        return record.get("version") == 1

    def _confirmed(self, reader: Client) -> bool:
        # Maintenance can republish unchanged records. Pin every original window.
        page = reader.fetch(
            self.namespace,
            {"documents": [ref.document() for ref in self.sources], "consistency": "strong"},
        )
        meta = page["metadata"]
        if (
            page["document_changed"] is not False
            or page["next_cursor"] is not None
            or meta["stale_version"] is not False
            or meta["degraded"] != []
        ):
            return False
        for ref, doc in zip(self.sources, page["documents"], strict=True):
            (row,) = doc["records"]
            if (
                doc["source_id"] != ref.source
                or doc["root_id"] != ref.root
                or doc.get("window")
                != {"record_id": ref.record, "start": ref.start, "end": ref.end}
                or row["record_id"] != ref.record
                or row["revision"] != ref.revision
            ):
                return False
        return True

    def resume(
        self,
        store: Path,
        memory: TaskMemory,
        readers: Mapping[str, Client],
        actor: str,
        *,
        current_patch: str | None,
        dependencies_changed: bool = False,
    ) -> dict[str, object] | None:
        """Only the scheduler supplies the current job, identity and checkout state."""
        try:
            event = check_event.latest(
                store,
                principal=self.job.author,
                tenant=self.job.tenant,
                task=self.job.task,
                run=self.run,
                attempt=self.attempt,
            )
            if event is None:
                return None
            expected = self.check()
            expected["event_seq"] += int(event["status"] != "started")
            if any(event.get(k) != v for k, v in expected.items()) or (
                event.get("patch_id") != self.patch_id
            ):
                return None

            # Never refresh a failed lookup with a different search result.
            if not self._confirmed(readers[actor]):
                return None
            approval = memory.run(self.job, actor, {"op": "recall", "id": self.approval_id})
            if (
                approval.get("version") != 1
                or approval.get("evidence_refs") != event["evidence_refs"]
                or time() >= event["expires_at"]
            ):
                return None
            source = self.sources[0].document()
        except (*UNAVAILABLE, ValueError, KeyError, TypeError, IndexError, AttributeError):
            return None

        lost = event["status"] in ("started", "unknown")
        # A replacement patch cannot identify the original unsaved changes.
        missing = self.dirty if self.patch_id is None else current_patch is None
        if missing and current_patch is None:
            action = "restore_patch_then_rerun"
        elif current_patch != self.patch_id:
            action = "rerun_amended_patch"
        elif dependencies_changed:
            action = "rerun_changed_dependencies"
        elif lost:
            action = "rerun_unconfirmed_check"
        elif event["status"] == "failed":
            action = "retry_failed_check"
        else:
            action = "continue"
        return {
            "check_id": event["check_id"],
            "status": event["status"],
            "last_verified_stage": event["last_verified_stage"],
            "revision": event["revision"],
            "patch_id": event.get("patch_id"),
            "uncertainty": "result_unconfirmed"
            if lost
            else ("cause_unknown" if event["status"] == "failed" else None),
            "lost_result": lost,
            "missing_patch": missing,
            "source": {"namespace": self.namespace, "document": source},
            "evidence_refs": [ref.location(self.namespace).encode() for ref in self.sources],
            "next_action": action,
        }
