"""Explain a change using the trusted runner's approved inputs for one request."""

import json
from base64 import urlsafe_b64encode
from collections import Counter, defaultdict, deque
from collections.abc import Callable, Mapping
from typing import Literal, NamedTuple, NotRequired, TypedDict

from code_scip.graph import Edge, Index, Project, Site, Stamp, View

File = tuple[Project, str]


class Record(NamedTuple):
    namespace: str
    source_id: str
    root_id: str
    record_id: str
    revision: str
    data: bytes

    def cite(self, site: Site) -> dict[str, str]:
        start, end = site[2]
        offset = len(self.data[:start].decode())
        raw = json.dumps([*self[:5], offset], ensure_ascii=False, separators=(",", ":"))
        ref = urlsafe_b64encode(raw.encode()).decode().rstrip("=")
        return {"evidence_ref": "v1." + ref, "excerpt": self.data[start:end].decode()[:160]}


class Symbol(NamedTuple):
    project: Project
    identity: str


class RevisionRange(NamedTuple):
    project: Project
    base: str
    head: str


class Link(NamedTuple):
    kind: Literal["constraint", "prior_decision", "historical_cochange", "name_match", "coverage"]
    site: Site
    source_revision: str = ""
    build_id: str = ""


Citation = dict[str, str]


class Finding(TypedDict):
    path: list[Citation]
    target: NotRequired[str]
    reasons: NotRequired[list[str]]
    excerpt: NotRequired[str]
    evidence_ref: NotRequired[str]
    coverage: NotRequired[str]
    source_revision: NotRequired[str]
    build_id: NotRequired[str]


class Report(TypedDict):
    pre_edit: list[Citation]
    post_edit: dict[str, list[Finding]]
    gaps: list[str]


def impact(
    indexes: dict[Project, Index],
    heads: dict[Project, Stamp],
    allowed: Callable[[Project, str], bool],
    records: Mapping[File, Record],
    change: Site | Symbol | set[File] | RevisionRange,
    *,
    build_id: str,
    tests: Mapping[Site, str],
    links: Mapping[Site, list[Link]],
    imports: set[Site],
    diff: Callable[[RevisionRange], set[str]] | None = None,
    depth: int = 5,
    fanout: int = 10,
) -> Report:
    """Resolve sites by full identity. Only the runner supplies diff, records and links."""
    if not (1 <= depth <= 8 and 1 <= fanout <= 100):
        raise ValueError("invalid traversal limits")
    view = View(indexes, heads, allowed)  # type: ignore[no-untyped-call]
    gaps: set[str] = set()
    if len(view.coverage) < sum(len(i.syntax) for i in indexes.values()):
        gaps.add("access_limited")
    # Some callers retain records outside the current reader's grants.
    if any(allowed(*file) for file in records.keys() - view.coverage.keys()) or any(
        c.compiler != "matched" or c.syntax_coverage is None for c in view.coverage.values()
    ):
        gaps.update(("incomplete_index", "unknown_coverage"))
    if isinstance(change, RevisionRange):
        if not diff or not any(
            p == change.project and c.revision == change.head and c.source_matches
            for (p, _), c in view.coverage.items()
        ):
            raise ValueError("expected an approved diff at the current revision")
        change = {(change.project, path) for path in diff(change)}
    if isinstance(change, set):
        roots = [
            s
            for s, o in view.definitions.items()
            if s[:2] in change and not o.symbol.startswith("local ")
        ]
        if change - {s[:2] for s in roots}:
            gaps.add("unavailable")
    elif isinstance(change, Symbol):
        roots = [s for s, o in view.definitions.items() if (s[0], o.symbol) == change]
    else:
        roots = [change] if change in view.definitions else []
    if not roots:
        gaps.add("unavailable")

    def cite(site: Site) -> dict[str, str]:
        return {"repo": site[0][0], "file": site[1], **records[site[:2]].cite(site)}

    incoming: dict[Site, dict[Site, Edge]] = defaultdict(dict)
    uses: Counter[Site] = Counter()
    for edge in view.edges:
        if edge.target is None:
            gaps.add("unresolved_calls")
            continue
        # Keep the first fanout uses in order. A later call can improve the
        # evidence for an admitted caller without admitting another caller.
        uses[edge.target] += 1
        callers = incoming[edge.target]
        other = edge.caller or edge.use
        previous = callers.get(other)
        if previous is None:
            if uses[edge.target] <= fanout:
                callers[other] = edge
        elif previous.kind != "confirmed_call" and edge.kind == "confirmed_call":
            callers[other] = edge

    pre: list[Citation] = []
    code: list[Finding] = []
    selected: dict[tuple[Site, Site], Finding] = {}

    def associate(root: Site, site: Site, kind: str, path: list[Citation]) -> None:
        key = root, site
        if key not in selected:
            body = view.definitions[site].enclosing or site[2]
            citation = cite((*site[:2], body))
            selected[key] = Finding(
                target=tests[site],
                path=path,
                reasons=[],
                coverage="unknown_coverage",
                excerpt=citation["excerpt"],
                evidence_ref=citation["evidence_ref"],
            )
        test = selected[key]
        if kind == "static_association":
            test["path"] = path
        if kind == "measured_coverage":
            test["coverage"] = kind
            test["source_revision"] = view.coverage[root[:2]].revision
            test["build_id"] = build_id
        if kind not in test["reasons"]:
            test["reasons"].append(kind)

    roots.sort(key=lambda s: (not view.definitions[s].function, s))
    pending: deque[tuple[tuple[Site, ...], list[Citation]]] = deque(
        ((root,), [cite(root)]) for root in roots[:100]
    )
    if len(roots) > 100:
        gaps.add("truncated")
    seen: set[tuple[Site, Site]] = set()
    remaining = 100
    while pending:
        trail, path = pending.popleft()
        root, node = trail[0], trail[-1]
        if len(trail) == 1:
            pre.append({"kind": "definition", **path[0]})
        if node in tests:
            associate(root, node, "static_association", path)
        elif node != root:
            code.append({"path": path})

        if uses[node] > fanout:
            gaps.update(("fanout_limit", "truncated"))
        for other, edge in incoming[node].items():
            if other in trail:
                gaps.add("cycle")
                continue
            if (root, other) in seen:
                continue
            if len(trail) > depth or not remaining:
                gaps.add("truncated")
                break
            remaining -= 1
            seen.add((root, other))
            kind = "import" if edge.use in imports else edge.kind
            hop = {"kind": kind, **cite(edge.use)}
            if edge.caller:
                hop["definition_ref"] = cite(other)["evidence_ref"]
                hop["caller"] = view.definitions[other].symbol
            pending.append(((*trail, other), [*path, hop]))

        if node != root:
            continue
        for link in links.get(root, []):
            coverage = view.coverage.get(link.site[:2])
            if not coverage or not coverage.source_matches:
                continue
            if not remaining:
                gaps.add("truncated")
                break
            remaining -= 1
            kind = link.kind
            if kind in ("constraint", "prior_decision"):
                pre.append({"kind": kind, "for": path[0]["evidence_ref"], **cite(link.site)})
            elif link.site in tests and link.site in view.definitions:
                if kind == "coverage":
                    revision = view.coverage[root[:2]].revision
                    if (
                        not build_id
                        or link.build_id != build_id
                        or link.source_revision != revision
                    ):
                        gaps.add("stale_coverage")
                        continue
                    kind = "measured_coverage"
                elif kind not in ("historical_cochange", "name_match"):
                    raise ValueError("unexpected test evidence")
                associate(root, link.site, kind, [*path, cite(link.site)])

    if (
        not selected
        or set(roots) - {root for root, _ in selected}
        or any(t["coverage"] == "unknown_coverage" for t in selected.values())
    ):
        gaps.add("unknown_coverage")
    return {
        "pre_edit": pre,
        "post_edit": {"affected": code, "tests": list(selected.values())},
        "gaps": sorted(gaps),
    }
