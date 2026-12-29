"""One payment retry task, two workers and an independent reviewer."""

import json
from base64 import urlsafe_b64decode
from collections import Counter
from dataclasses import replace
from importlib import import_module
from time import time
from typing import Any
from uuid import uuid4

import httpx
import pytest

from fyrr_client import Client
from fyrr_client.models import SearchHit, WriteRow

from .conftest import ROOT, WRITE_TIMEOUT, Deployment


def test_payment_retry(deployment: Deployment, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.syspath_prepend(str(ROOT / "examples/software-factory"))
    context = import_module("task_context")
    namespace = "context-" + uuid4().hex[:12]
    task = context.Request("payment-retry", repo="payments", ref="fix", revision="abc")
    budget = 6144
    counts: Counter[str] = Counter()
    offline = False

    class Count(httpx.HTTPTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            counts["requests"] += 1
            counts["input"] += (len(request.content) + 3) // 4
            if offline:
                raise httpx.ReadTimeout("offline")
            response = super().handle_request(request)
            assert request.url.path.endswith("/query")
            counts["reader"] += 1
            data = json.loads(response.read())
            counts["storage"] += data["metadata"]["telemetry"]["s3_requests"]
            return response

    def reader(key: str) -> Client:
        return Client(deployment.reader_url, api_key=key, transport=Count(), max_retries=0)

    with (
        Client(
            deployment.reader_url,
            deployment.writer_url,
            api_key=deployment.admin_key,
            timeout=WRITE_TIMEOUT,
        ) as writer,
        reader(deployment.read_key) as first,
        reader(deployment.bob_key) as second,
        reader(deployment.admin_key) as reviewer,
    ):
        users = {first: "usr:ann", second: "usr:bob", reviewer: "usr:admin"}

        def row(kind: str, text: str, **fields: Any) -> WriteRow:
            return (
                dict(
                    id=kind,
                    kind=kind,
                    project=task.repo,
                    task_key=task.task,
                    text=text,
                    rev_group="abc",
                    expires_at=int(time()) + 3600,
                    readers=list(users.values()),
                    approved=False,
                    topic="",
                    stance="",
                )
                | fields
            )

        code = row("code", 'src/platby retry.py\nMAX_RETRIES = 2  # "účtenka" 💳')
        review = row("review", "Cap at two to limit charges.", topic="attempts", stance="two")
        incident = row("incident", "Stop after one on timeout.", topic="attempts", stance="one")
        rows = [
            code,
            review,
            incident,
            row("test", "test_retry_keeps_key"),
            row("impact", "Checkout calls retry."),
            row("lesson", "Reuse the payment key.", approved=True),
            row("check", "test_timeout failed"),
            row("question", "Is a timeout safe to replay?"),
            row("overlap", "Another change edits checkout."),
            row("private", "restricted/path.py", readers=[users[first]]),
            row("audit", "Review only", readers=[users[reviewer]]),
            row("expired", "Old note", expires_at=1),
            row("other", "Other revision", rev_group="def"),
            row("lesson", "Draft lesson", id="draft"),
        ]
        writer.write(
            namespace,
            {
                "settings": {
                    "write_api": {"open": False},
                    "attributes": {
                        "task_key": "string",
                        "rev_group": "string",
                        "kind": "string",
                        "expires_at": "int",
                        "approved": "bool",
                        "topic": "string",
                        "stance": "string",
                    },
                },
                "upserts": rows,
            },
        )
        # Published examples exercise composition. Missing integrations remain explicit gaps.
        groups: list[dict[str, tuple[str, ...] | None]] = [
            {
                "current": ("test", "impact", "private", "other", "code"),
                "compiler": None,
                "impact_analysis": None,
                "startup": None,
            },
            {
                "history": ("review", "incident", "lesson", "draft", "audit"),
                "decision_history": None,
                "approved_lessons": None,
                "error_recall": None,
            },
            {
                "active": ("check", "overlap", "question", "expired", "code"),
                "linked_memory": None,
                "related_work": None,
                "briefs": None,
            },
        ]
        sources = {key: value for group in groups for key, value in group.items()}
        revoked: set[str] = set()
        unavailable: set[str] = set()
        checked: list[str] = []

        def live(client: Client, request: Any, hit: SearchHit) -> bool:
            counts["checks"] += 1
            root = hit["root_id"]
            checked.append(root)
            if root in unavailable:
                raise TimeoutError
            source = next(row for row in rows if row["id"] == root)
            return (
                root not in revoked
                and users[client] in source["readers"]
                and source["text"] == hit["content"]
                and source["rev_group"] == hit["attributes"]["rev_group"] == request.revision
            )

        def run(client: Client, enabled: dict[str, tuple[str, ...] | None], **opts: Any) -> Any:
            def assignment(request: Any) -> Any:
                counts["assignments"] += 1
                if request.task == task.task and request.revision == "abc":
                    selected = enabled
                    if request.stage == "first_failure" and request.error and "active" in enabled:
                        selected = {"active": enabled["active"]}
                    return context.Scope(frozenset({"abc"}), selected)
                return None

            return context.Run(client, namespace, assignment, live, **opts)

        def read(runner: Any, request: Any = task, limit: int = budget, **opts: Any) -> Any:
            raw = runner.read(request, limit, **opts)
            assert len(raw) <= limit
            counts["output"] += (len(raw) + 3) // 4
            return json.loads(raw.decode("utf-8"))

        clients = (first, second, reviewer)
        for client in clients:
            read(run(client, sources))  # Warm the same publication for both measurements.
        results = []
        for parts in ([sources], groups):
            counts.clear()
            for client in clients:
                delivered = []
                for part in parts:
                    answer = read(run(client, part), limit=budget // len(parts))
                    assert not answer.get("more")
                    assert answer["status"] == "partial"
                    assert {name for name, ids in part.items() if ids is None} <= set(
                        answer["gaps"]
                    )
                    if "history" in part:
                        assert answer["disagreements"] == ["attempts"]
                    delivered.extend(answer["items"])
                ids = [item["root_id"] for item in delivered]
                assert ids.count("code") == (1 if len(parts) == 1 else 2)
                assert set(ids) == {
                    "code",
                    "test",
                    "impact",
                    "review",
                    "incident",
                    "lesson",
                    "check",
                    "question",
                    "overlap",
                } | ({"private"} if client is first else {"audit"} if client is reviewer else set())
                assert {item["stance"] for item in delivered if item["topic"]} == {"one", "two"}
            assert counts["requests"] == counts["reader"] == len(parts) * 3
            results.append(counts.copy())
        print("combined, separate", results)
        assert results[0]["storage"] <= results[1]["storage"]
        assert results[0]["checks"] + 3 == results[1]["checks"]

        with pytest.raises(ValueError, match="max_retries"):
            run(writer, sources)
        runner = run(first, sources)
        initial = read(runner)
        token = initial["items"][0]["evidence_ref"]
        assert token.startswith("v1.")
        fields = json.loads(urlsafe_b64decode(token[3:] + "==="))
        assert fields[:3] == [namespace, "_api", "code"] and fields[5] == 0
        assert initial["items"][0]["text"] == code["text"]
        for stage in ("first_failure", "relevant_change", "compaction", "handoff", "review"):
            assert not read(runner, replace(task, stage=stage))["items"]
        failure = read(run(first, sources), replace(task, stage="first_failure", error="timeout"))
        assert {item["root_id"] for item in failure["items"]} == {
            "code",
            "check",
            "question",
            "overlap",
        }
        revoked.add("review")
        withheld = read(run(first, sources))
        assert not any(i["root_id"] == "review" for i in withheld["items"])
        assert not withheld["disagreements"] and "Cap at two" not in json.dumps(withheld)
        revoked.clear()
        incident.update(stance="two", text="Allow two.")
        writer.write(namespace, {"upserts": [incident]})
        changed = read(runner, replace(task, stage="relevant_change", change="retry"))
        assert not changed["disagreements"]
        assert {item["root_id"] for item in changed["items"]} == {"incident", "review"}
        revoked.add("code")
        assert not read(runner, evidence_ref=token)["items"]
        revoked.clear()
        private = next(i for i in initial["items"] if i["root_id"] == "private")
        assert not read(run(second, sources), evidence_ref=private["evidence_ref"])["items"]
        hidden = json.dumps(read(run(second, sources)))
        for marker in ("restricted/path.py", "private", private["evidence_ref"], "Old note"):
            assert marker not in hidden
        writer.write(namespace, {"patches": [{"id": "private", "readers": [users[second]]}]})
        assert not read(runner, evidence_ref=private["evidence_ref"])["items"]
        assert read(run(first, {"note": ("expired",)})) == {"status": "stale", "items": []}
        assert read(run(first, {"note": ("missing",)}))["status"] == "empty"
        assert read(runner, replace(task, task=""))["status"] == "empty"
        assert read(runner, replace(task, revision="def"))["status"] == "unavailable"
        quiet = run(first, {"current": ("code",)}, proactive=False)
        counts.clear()
        assert not read(quiet, replace(task, stage="first_failure", error="timeout"))["items"]
        assert "requests" not in counts
        manual = replace(task, stage="manual", question="How many retries?", role="human")
        checked.clear()
        assert read(quiet, manual)["status"] == "ok" and checked == ["code"]
        unavailable.add("code")
        assert read(quiet, manual)["status"] == "unavailable"
        partial = read(run(first, {"current": ("code", "test")}))
        assert partial["status"] == "partial" and partial["gaps"] == ["unavailable"]
        assert [item["kind"] for item in partial["items"]] == ["test"]
        unavailable.clear()
        offline = True
        counts.clear()
        assert read(quiet, manual)["status"] == "unavailable" and counts["requests"] == 1
        offline = False
        review["topic"] = incident["topic"] = "ž" * 250
        incident.update(stance="one", text="Stop after one.")
        writer.write(namespace, {"upserts": [review, incident]})
        disputed = run(first, {"current": ("review", "incident", "code"), "compiler": None})
        for limit in (616, 512):
            packed = read(disputed, manual, limit)
            assert packed["items"] == [initial["items"][0]]
            assert packed["gaps"] == ["compiler"] and packed["disagreements"] == ["omitted"]
            assert packed["more"] and packed["status"] == "partial"
        large = '💳"\nč' * 1500
        code["text"] = large
        writer.write(namespace, {"upserts": [code]})
        assert not read(quiet, evidence_ref=token)["items"]
        for limit in (128, 512, 513, 514, 515):
            clipped = read(quiet, manual, limit)
            assert clipped["more"] and clipped["status"] == "partial"
            if limit > 128:
                item = clipped["items"][0]
                assert item["text"] and large.startswith(item["text"])
                detail = read(quiet, limit=20000, evidence_ref=item["evidence_ref"])
                assert detail["items"][0]["text"] == large
