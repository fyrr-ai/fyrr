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
    if indexes.keys() != heads.keys() or any(
        not i.syntax
        or i.documents.keys() != i.syntax.keys()
        or not (i.stamp.revision and i.stamp.config and i.stamp.dependencies)
        for i in indexes.values()
    ):
        return None
    view = View(indexes, heads, allowed)  # type: ignore[no-untyped-call]
    files = {(p, path) for p, index in indexes.items() for path in index.syntax}
    if files != approved.keys() or files != view.coverage.keys() or files != records.keys():
        return None
    target = view.definitions.get(definition)
    if not target or not target.function or not target.symbol.startswith("rust-analyzer cargo "):
        return None
    if sum(o.symbol == target.symbol for o in view.definitions.values()) != 1:
        return None
    old = records[definition[:2]].data[slice(*definition[2])]
    if not re.fullmatch(rb"[A-Za-z_][A-Za-z_0-9]*", old):
        return None
    name = old.decode()
    if name in _RESERVED or not target.symbol.endswith((f" {name}().", f"/{name}().")):
        return None

    replacement = new_name.encode()
    # One import or macro argument can stand for several items even when
    # SCIP records a single symbol. Require independent syntax at namesakes too.
    functions = set()
    for site, occurrence in view.definitions.items():
        project, path, span = site
        tree = indexes[project].syntax[path]
        if (
            tree
            and span in tree.functions
            and occurrence.function
            and occurrence.enclosing
            and tree.definitions.get(occurrence.enclosing) == "function"
        ):
            functions.add(site)
    if definition not in functions:
        return None
    calls = {
        e.use: e.target for e in view.edges if e.kind == "confirmed_call" and e.target in functions
    }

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
            # A glob can import a conflicting name absent from the source.
            or (b"*" in record.data and re.search(rb"\buse\b", record.data))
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
            if site not in functions and site not in calls:
                return None
        for o in occurrences:
            if o.symbol != target.symbol:
                continue
            site = project, path, o.span
            if site != definition and calls.get(site) != definition:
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
