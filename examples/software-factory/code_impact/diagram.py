"""Draw this request's approved impact paths as a plain-text caller tree."""

from collections import defaultdict
from typing import NamedTuple
from urllib.parse import quote

from . import Citation, Report

MAX_NODES = 20
MAX_REF = 1024


class Diagram(NamedTuple):
    text: str
    evidence: tuple[str, ...]  # One-based numbers in the tree.


def diagram(report: Report, *, direct: bool) -> Diagram:
    """Format a fresh runner report. Never load a saved or reader-supplied report."""
    gaps = set(report["gaps"])
    roots = {c["evidence_ref"]: c for c in report["pre_edit"] if c["kind"] == "definition"}
    children: dict[tuple[str, ...], dict[str, Citation]] = defaultdict(dict)
    post = report["post_edit"]
    for row in [*post["affected"], *post["tests"]]:
        root, *path = row["path"]
        if direct and (len(path) != 1 or path[0].get("kind") != "confirmed_call"):
            continue
        parent: tuple[str, ...] = (root["evidence_ref"],)
        for hop in path:
            # A test association alone has no edge. Never skip over a missing hop.
            if hop.get("kind") not in ("confirmed_call", "import", "reference"):
                gaps.add("omitted_link")
                break
            ref = hop["evidence_ref"]
            children[parent][ref] = hop
            parent = (*parent, ref)

    lines: list[str] = []
    evidence: dict[str, int] = {}

    def label(value: str) -> str:
        if len(value) > 64:
            gaps.add("truncated")
            value = value[:61] + "..."
        return quote(value, safe=" ()")

    def draw(prefix: tuple[str, ...], nodes: dict[str, Citation]) -> None:
        for ref, node in nodes.items():
            owner = node.get("definition_ref")
            if len(lines) == MAX_NODES or len(ref) > MAX_REF or (owner and len(owner) > MAX_REF):
                gaps.add("truncated")
                continue
            number = evidence.setdefault(ref, len(evidence) + 1)
            line = f'[{number}] {label(node["file"])} "{label(node["excerpt"])}"'
            if prefix:
                line = "  " * len(prefix) + f"<- {node['kind']} " + line
                if owner:
                    definition = evidence.setdefault(owner, len(evidence) + 1)
                    line += f' in [{definition}] "{label(node["caller"])}"'
            lines.append(line)
            if owner or not prefix:
                path = (*prefix, ref)
                draw(path, children[path])

    draw((), roots)
    if gaps:
        lines.append("gaps " + ", ".join(sorted(gaps)))
    return Diagram("\n".join(lines), tuple(evidence))
