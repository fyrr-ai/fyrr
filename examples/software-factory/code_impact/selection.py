"""Select test targets inside the trusted runner for one approved change."""

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass

from code_scip.graph import Index, Project, Site, Stamp
from refs.factory_refs import UNAVAILABLE
from task_context import Request

from fyrr_client import Client

from . import File, Link, Record, Symbol, impact


@dataclass(frozen=True)
class ApprovedChange:
    namespace: str
    indexes: dict[Project, Index]
    heads: dict[Project, Stamp]
    files: Mapping[File, tuple[str, bytes]]  # published root and exact indexed source
    change: Site | Symbol | set[File]
    build_id: str
    tests: Mapping[Site, str]
    links: Mapping[Site, list[Link]]
    imports: set[Site]


def tests_for(
    client: Client,
    request: Request,
    assignment: Callable[[Client, Request], ApprovedChange | None],
    *,
    budget_bytes: int = 6144,
) -> bytes:
    """The runner binds the client and assignment. Only the request comes from the agent."""
    if client._max_retries:
        raise ValueError("use a dedicated Client with max_retries=0")
    if type(budget_bytes) is not int or budget_bytes < 256:
        raise ValueError("reserve 256 bytes for gaps")
    try:
        job = assignment(client, request)
        if job is not None:
            result = _select(client, job, budget_bytes)
            if assignment(client, request) == job:
                return result
    except UNAVAILABLE:
        pass
    return _UNAVAILABLE


def _reply(gaps: list[str], tests: dict[str, list[dict[str, object]]]) -> bytes:
    # A hit for a visible site cannot settle coverage for an incomplete traversal.
    missing = sorted({*gaps, "unknown_coverage"}) if gaps else []
    return json.dumps(
        {"advisory_only": True, "tests": tests, "gaps": missing},
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode()


_UNAVAILABLE = _reply(["unavailable"], {})


def _select(client: Client, job: ApprovedChange, budget_bytes: int) -> bytes:
    roots = {root: file for file, (root, _) in job.files.items()}
    if len(roots) != len(job.files) or not 1 <= len(roots) <= 5:
        raise ValueError("expected one to five distinct published roots")
    if any(not head.revision for head in job.heads.values()):
        return _UNAVAILABLE
    # A single fetch keeps every hop at the same publication and under the same grants.
    page = client.fetch(
        job.namespace,
        {
            "documents": [{"source_id": "_api", "root_id": root} for root in roots],
            "consistency": "strong",
        },
    )
    meta = page["metadata"]
    if (
        page["next_cursor"]
        or page["document_changed"]
        or meta["stale_version"]
        or meta["omitted_bytes"]
    ):
        return _UNAVAILABLE
    records = {}
    for doc in page["documents"]:
        root = doc["root_id"]
        file = roots[root]
        if len(doc["records"]) != 1:
            return _UNAVAILABLE
        (row,) = doc["records"]
        data = row["text"].encode()
        if data != job.files[file][1]:
            return _reply(["stale_source"], {})
        records[file] = Record(job.namespace, "_api", root, row["record_id"], row["revision"], data)
    report = impact(
        job.indexes,
        job.heads,
        lambda project, path: (project, path) in records,
        records,
        job.change,
        build_id=job.build_id,
        tests=job.tests,
        links=job.links,
        imports=job.imports,
    )
    tests: dict[str, list[dict[str, object]]] = {}
    gaps = report["gaps"]
    # A missing root may also be absent from every index inspected by impact.
    if records.keys() != job.files.keys():
        gaps.append("access_limited")
    # Preserve coverage per changed definition, even when two paths select one suite.
    truncated = [*gaps, "truncated"]
    findings = report["post_edit"]["tests"]
    for i, finding in enumerate(findings, 1):
        target = finding["target"]
        evidence = tests.setdefault(target, [])
        evidence.append({k: v for k, v in finding.items() if k != "target"})
        if len(_reply(gaps if i == len(findings) else truncated, tests)) > budget_bytes:
            evidence.pop()
            if not evidence:
                del tests[target]
            return _reply(truncated, tests)
    return _reply(gaps, tests)
