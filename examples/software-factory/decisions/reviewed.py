"""Owner-side review of published sources. Only return advice after a fresh lookup."""

import json
from dataclasses import asdict, dataclass, field
from datetime import date
from typing import Literal

from fyrr_client import Client
from fyrr_client.models import FetchDocument, FetchOutput


@dataclass(frozen=True)
class Scope:
    branch: str
    revision: str
    paths: list[str]
    symbols: list[str]
    check_ids: list[str]


@dataclass(frozen=True)
class Review:
    scope: Scope
    kind: Literal["constraint", "decision", "counterexample"]
    claim: Literal["proposal", "confirmed_outcome", "inference"]
    reviewed_on: str
    evidence_refs: list[FetchDocument]
    reason: str
    replace_when: str
    relation: Literal["current", "conflict", "supersedes"] = "current"

    def __post_init__(self) -> None:
        date.fromisoformat(self.reviewed_on)
        targets = self.scope.paths + self.scope.symbols + self.scope.check_ids
        if (
            self.kind not in ("constraint", "decision", "counterexample")
            or self.claim not in ("proposal", "confirmed_outcome", "inference")
            or self.relation not in ("current", "conflict", "supersedes")
            or not self.scope.branch.strip()
            or not self.scope.revision.strip()
            or not targets
            or not all(item.strip() for item in targets)
            or not self.reason.strip()
            or not self.replace_when.strip()
        ):
            raise ValueError("Incomplete review")
        if self.relation == "conflict" and len(self.evidence_refs) < 2:
            raise ValueError("Cite both sides of the conflict")
        if not 1 <= len(self.evidence_refs) <= 5:
            raise ValueError("Cite one to five published documents")
        for ref in self.evidence_refs:
            window = ref.get("window")
            if (
                not window
                or not window["record_id"]
                or not window["revision"]
                or not 0 <= window["start"] < (window.get("end") or 0)
            ):
                raise ValueError("Cite a revision and exact passage")


@dataclass(frozen=True)
class Advice:
    review: Review
    passages: list[str]


@dataclass
class Decisions:
    namespace: str
    default_branch: str
    owner_id: str
    owner: Client
    readers: dict[str, Client]
    # The source owner selects maintained documents and reviews, never task notes.
    authoritative: set[tuple[str, str]]
    # A check can support a decision but cannot publish one by itself.
    supporting: set[tuple[str, str]] = field(default_factory=set)

    def _evidence(self, client: Client, review: Review) -> FetchOutput | None:
        refs = review.evidence_refs
        keys = [(ref["source_id"], ref["root_id"]) for ref in refs]
        if (
            not keys
            or keys[0] not in self.authoritative
            or any(key not in self.authoritative and key not in self.supporting for key in keys[1:])
        ):
            return None
        page = client.fetch(self.namespace, {"documents": refs, "consistency": "strong"})
        documents = page["documents"]
        if (
            page["document_changed"]
            or page["next_cursor"]
            or page["metadata"]["stale_version"]
            or page["metadata"]["degraded"]
            or len(documents) != len(refs)
        ):
            return None
        for doc, ref in zip(documents, refs, strict=True):
            window = ref["window"]
            assert window is not None
            if (
                (doc["source_id"], doc["root_id"]) != (ref["source_id"], ref["root_id"])
                or len(doc["records"]) != 1
                or doc["records"][0]["revision"] != window["revision"]
                or doc.get("window")
                != {
                    "record_id": window["record_id"],
                    "start": window["start"],
                    "end": window["end"],
                }
            ):
                return None
        return page

    def promote(
        self, topic: str, review: Review, current: Scope, *, audience: list[str], approved: bool
    ) -> None:
        """The owner's explicit review. Replacing the same topic corrects the old advice."""
        if approved is not True or current.branch != self.default_branch or review.scope != current:
            raise ValueError("Review the current default branch first")
        if not audience or not set(audience) <= self.readers.keys():
            raise ValueError("Name each reader")
        entry = json.dumps({"review": asdict(review), "audience": audience}, ensure_ascii=False)
        if len(entry.encode()) > 16_384:
            raise ValueError("Shorten the review to fit the 16 KiB record limit")
        source = self._evidence(self.owner, review)
        if not source:
            raise ValueError("Check the original sources")
        for reader in audience:
            page = self._evidence(self.readers[reader], review)
            if (
                not page
                or page["metadata"]["publication_id"] != source["metadata"]["publication_id"]
            ):
                raise ValueError("Narrow the audience or review a redacted source")
        # A public copy would survive a later source revocation. Keep only a private
        # review and resolve its passages under the worker's own identity at use time.
        self.owner.write(
            self.namespace,
            {
                "upserts": [
                    {
                        "id": "review/" + topic,
                        "text": entry,
                        "readers": [self.owner_id],
                    }
                ]
            },
        )

    def withdraw(self, topic: str) -> None:
        self.owner.write(self.namespace, {"deletes": ["review/" + topic]})

    def lookup(self, topic: str, reader: str, current: Scope) -> Advice | None:
        if current.branch != self.default_branch or reader not in self.readers:
            return None
        page = self.owner.fetch(
            self.namespace,
            {"source_id": "_api", "root_id": "review/" + topic, "consistency": "strong"},
        )
        if (
            not page["documents"]
            or page["next_cursor"]
            or page["metadata"]["stale_version"]
            or page["metadata"]["degraded"]
        ):
            return None
        entry = json.loads("".join(r["text"] for r in page["documents"][0]["records"]))
        if reader not in entry["audience"]:
            return None
        data = entry["review"]
        review = Review(scope=Scope(**data.pop("scope")), **data)
        if review.scope != current:
            return None
        evidence = self._evidence(self.readers[reader], review)
        if (
            not evidence
            or evidence["metadata"]["publication_id"] != page["metadata"]["publication_id"]
        ):
            return None
        return Advice(review, [doc["records"][0]["text"] for doc in evidence["documents"]])
