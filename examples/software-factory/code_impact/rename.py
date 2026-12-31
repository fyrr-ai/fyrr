"""Plan a Rust function rename over the trusted runner's complete, pinned build."""

import re
from collections import defaultdict
from collections.abc import Callable, Mapping
from difflib import diff_bytes, unified_diff
from typing import NamedTuple

from code_scip.graph import Index, Project, Site, Stamp, View
from code_scip.wire import LIMIT, Span

from . import File, Record

# fmt: off
_RESERVED = {
    "as", "async", "await", "break", "const", "continue", "crate", "dyn", "else", "enum",
    "extern", "false", "fn", "for", "if", "impl", "in", "let", "loop", "match", "mod",
    "move", "mut", "pub", "ref", "return", "self", "static", "struct", "super", "trait",
    "true", "type", "unsafe", "use", "where", "while", "abstract", "become", "box", "do",
    "final", "gen", "macro", "override", "priv", "try", "typeof", "unsized", "virtual",
    "yield", "union", "macro_rules", "raw", "safe", "main",
}
# fmt: on


class Plan(NamedTuple):
    evidence: dict[Site, str]
    patches: dict[Project, bytes]


def plan(
    indexes: dict[Project, Index],
    heads: dict[Project, Stamp],
    allowed: Callable[[Project, str], bool],
    records: Mapping[File, Record],
    definition: Site | str,
    new_name: str,
    *,
    approved: Mapping[File, tuple[Stamp, Record]],
) -> Plan | None:
    """Return all edits or none. Only the runner supplies indexes, pins and grants."""
    if (
        isinstance(definition, str)
        or not isinstance(new_name, str)
        or not re.fullmatch("[a-z][a-z0-9_]{0,63}", new_name)
        or new_name in _RESERVED
    ):
        return None
    view = View(indexes, heads, allowed)  # type: ignore[no-untyped-call]
    files = {(p, path) for p, index in indexes.items() for path in index.syntax}
    if files != approved.keys() or files != view.coverage.keys() or files != records.keys():
        return None
    if any(
        i.documents.keys() != i.syntax.keys()
        or not (i.stamp.revision and i.stamp.config and i.stamp.dependencies)
        for i in indexes.values()
    ):
        return None
    target = view.definitions.get(definition)
    if not target or not target.function or not target.symbol.startswith("rust-analyzer cargo "):
        return None
    if sum(o.symbol == target.symbol for o in view.definitions.values()) != 1:
        return None
    old = records[definition[:2]].data[slice(*definition[2])]
    if not re.fullmatch(rb"[A-Za-z_][A-Za-z_0-9]*", old):
        return None
    if not target.symbol.endswith((f" {old.decode()}().", f"/{old.decode()}().")):
        return None

    replacement = new_name.encode()
    # A missing edge must never turn into a smaller patch. Cross-check the
    # compiler occurrences, including references that View could not resolve.
    resolved = set(view.definitions)
    calls = set()
    for edge in view.edges:
        if edge.target is not None:
            resolved.add(edge.use)
        if edge.target == definition:
            if edge.kind != "confirmed_call":
                return None
            calls.add(edge.use)

    edits: dict[File, list[Span]] = defaultdict(list)
    evidence: dict[Site, str] = {}
    for file in sorted(files):
        project, path = file
        index, record = indexes[project], records[file]
        coverage = view.coverage[file]
        if (
            coverage.compiler != "matched"
            or coverage.language != "rust"
            or not coverage.producer
            or coverage.producer[0] != "rust-analyzer"
            or not coverage.producer[1]
            or approved[file] != (index.stamp, record)
            or not all(record[:5])
            or not re.fullmatch(r"(?:[\w-]+/)*[\w-]+\.rs", path)
            or not record.data.endswith(b"\n")
            or replacement in record.data
        ):
            return None
        tree = index.syntax[path]
        occurrences = index.documents[path][1]
        tokens = {o.span for o in occurrences}
        if (
            tree is None
            or len(tokens) != len(occurrences)
            or not tree.calls.keys() <= tokens
            or not tree.functions <= {o.span for o in occurrences if o.definition}
        ):
            return None
        # Text can veto an incomplete plan, never select an edit.
        for match in re.finditer(old, record.data):
            site = project, path, match.span()
            if site not in resolved:
                return None
        for o in occurrences:
            if o.symbol != target.symbol:
                continue
            site = project, path, o.span
            if site == definition:
                if (
                    o.span not in tree.functions
                    or not o.enclosing
                    or tree.definitions.get(o.enclosing) != "function"
                ):
                    return None
            elif site not in calls:
                return None
            if record.data[slice(*o.span)] != old or len(evidence) >= 100:
                return None
            edits[file].append(o.span)
            evidence[site] = record.cite(site)["evidence_ref"]

    patches: dict[Project, bytes] = defaultdict(bytes)
    for (project, path), spans in edits.items():
        before = records[project, path].data
        after = before
        for start, end in sorted(spans, reverse=True):
            after = after[:start] + replacement + after[end:]
        patches[project] += b"".join(
            diff_bytes(
                unified_diff,
                before.splitlines(True),
                after.splitlines(True),
                b"a/" + path.encode(),
                b"b/" + path.encode(),
            )
        )
    if sum(map(len, patches.values())) > LIMIT:
        return None
    return Plan(evidence, dict(patches))
