"""Build a request-local view. Never expose the unfiltered indexes to a reader."""

from collections import deque
from dataclasses import dataclass, replace

from .wire import LIMIT, Occurrence, Span, decode, require

Project = tuple[str, str]  # repository and branch
Site = tuple[Project, str, Span]


@dataclass(frozen=True)
class Stamp:
    revision: str
    config: str
    dependencies: str  # digest of the resolved dependency closure


@dataclass
class Syntax:
    definitions: dict[Span, str]
    calls: dict[Span, bool]  # callee token -> direct syntax


def syntax(root):
    """Walk a Rust or TypeScript Tree-sitter tree from the syntax producer."""
    definitions, calls = {}, {}
    pending = [root]
    while pending:
        node = pending.pop()
        pending.extend(node.named_children)
        if node.type in ("function_item", "function_declaration", "method_definition"):
            method = node.type == "method_definition" or node.parent.type == "declaration_list"
            definitions[node.byte_range] = "method" if method else "function"
        if node.type == "call_expression":
            target = node.child_by_field_name("function")
            if target.type == "generic_function":
                target = target.child_by_field_name("function")
            if target.type == "scoped_identifier":
                target = target.child_by_field_name("name")
            if target.type in ("field_expression", "member_expression"):
                target = target.child_by_field_name("field") or target.child_by_field_name(
                    "property"
                )
            if target:
                calls[target.byte_range] = target.type == "identifier" and not root.has_error
    return Syntax(definitions, calls)


@dataclass
class Index:
    stamp: Stamp
    pins: dict[Project, Stamp]
    syntax: dict[str, Syntax]
    producer: tuple[str, str] | None
    documents: dict[str, tuple[str, list[Occurrence]]]


def load(stamp, sources, parse, *, pins=None, artifact=None):
    """Use a trusted parser on the same bytes as the approved build manifest."""
    require(stamp.revision and stamp.config and stamp.dependencies and len(pins or {}) <= 32)
    require(len(sources) <= 256 and sum(map(len, sources.values())) <= LIMIT)
    producer, documents = None, {}
    if artifact is not None:
        built, digests, digest, data = artifact
        require(built == stamp)
        producer, documents = decode(data, sources, digests, digest)
    trees = {path: syntax(parse(path, data)) for path, data in sources.items()}
    return Index(stamp, pins or {}, trees, producer, documents)


@dataclass(frozen=True)
class Coverage:
    revision: str
    source_matches: bool
    compiler: str
    producer: tuple[str, str] | None
    language: str | None
    syntax_calls: int
    confirmed_calls: int


@dataclass(frozen=True)
class Edge:
    caller: Site | None
    use: Site
    target: Site | None
    kind: str


def _uses(occurrences):
    # Only definitions own scopes. A reference's enclosing_range can point
    # back to the referenced definition, even in a different function.
    scopes = []

    def order(o):
        if o.definition and o.enclosing:
            return o.enclosing[0], -o.enclosing[1]
        return o.span

    for o in sorted(occurrences, key=order):
        if o.definition:
            if o.enclosing:
                scopes.append(o)
            continue
        while scopes and scopes[-1].enclosing[1] < o.span[1]:
            scopes.pop()
        yield o, scopes[-1].span if scopes else None


class View:
    def __init__(self, indexes, heads, allowed):
        require(len(indexes) <= 32)
        self.coverage: dict[tuple[Project, str], Coverage] = {}
        self.definitions: dict[Site, Occurrence] = {}
        self.edges: list[Edge] = []
        targets: dict[tuple[Project, str], Site | None] = {}
        visible = {}
        grants = {
            (p, path)
            for p, index in indexes.items()
            for path in index.syntax
            if p in heads and allowed(p, path)
        }
        projects_readable = {p for p, _ in grants}
        for project, index in indexes.items():
            # Uniqueness belongs to the build, independent of file grants.
            for path, (_, occurrences) in index.documents.items():
                for o in occurrences:
                    if o.definition:
                        identity = project, o.symbol
                        targets[identity] = None if identity in targets else (project, path, o.span)
            if project not in projects_readable:
                continue
            head = heads[project]
            fresh = head == index.stamp and all(
                p in projects_readable and heads[p] == s for p, s in index.pins.items()
            )
            for path, tree in index.syntax.items():
                if (project, path) not in grants:
                    continue
                language, occurrences = index.documents.get(path, (None, []))
                if not fresh:
                    occurrences = []
                same = head.revision == index.stamp.revision
                status = "stale" if not fresh else "matched" if language else "missing"
                self.coverage[project, path] = Coverage(
                    index.stamp.revision,
                    same,
                    status,
                    index.producer,
                    language,
                    len(tree.calls) if same else 0,
                    0,
                )
                if same:
                    visible[project, path] = tree, occurrences
                    for o in occurrences:
                        if o.definition:
                            self.definitions[project, path, o.span] = o

        for (project, path), (tree, occurrences) in visible.items():
            calls = tree.calls.copy()
            projects = (project, *indexes[project].pins)
            owners = {}
            for o, owner in _uses(occurrences):
                caller = (project, path, owner) if owner else None
                use = project, path, o.span
                if o.span in calls:
                    owners[o.span] = caller
                candidates = [targets[p, o.symbol] for p in projects if (p, o.symbol) in targets]
                target = candidates[0] if len(candidates) == 1 else None
                if target not in self.definitions or o.symbol.startswith("local "):
                    continue
                kind = "reference"
                if o.span in calls:
                    if not calls[o.span] or not self.definitions[target].function:
                        continue
                    kind = "confirmed_call"
                    del calls[o.span]
                self.edges.append(Edge(caller, use, target, kind))
            key = project, path
            self.coverage[key] = replace(
                self.coverage[key], confirmed_calls=len(tree.calls) - len(calls)
            )
            for span in sorted(calls):
                self.edges.append(
                    Edge(owners.get(span), (project, path, span), None, "possible_invocation")
                )

    def walk(self, start: Site, *, incoming=False, depth=1, limit=20, references=False):
        require(1 <= depth <= 8 and 1 <= limit <= 100)
        pending = deque([(start, 0)])
        seen = {start}
        result = []
        while pending:
            node, level = pending.popleft()
            for edge in self.edges:
                if edge.target is None or (not references and edge.kind != "confirmed_call"):
                    continue
                origin, other = (
                    (edge.target, edge.caller) if incoming else (edge.caller, edge.target)
                )
                if origin is None or origin != node:
                    continue
                result.append(edge)
                if len(result) == limit:
                    return result
                if other and other not in seen and level + 1 < depth:
                    pending.append((other, level + 1))
                    seen.add(other)
        return result
