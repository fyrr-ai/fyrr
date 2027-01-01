"""Build a request-local view. Never expose the unfiltered indexes to a reader."""

import json
from collections import deque
from dataclasses import dataclass, field, replace
from hashlib import sha256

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
    tagged_definitions: set[Span] = field(default_factory=set)
    tagged_calls: set[Span] | None = None
    functions: set[Span] = field(default_factory=set)  # stable function name tokens
    # Callee token -> absolute import token or relative module path.
    imported_calls: dict[Span, Span | str] = field(default_factory=dict)
    _import_clauses: dict[Span, Span | str] = field(default_factory=dict, init=False)
    _import_values: dict[Span, Span] = field(default_factory=dict, init=False)
    _unstable: set[Span] = field(default_factory=set, init=False)
    _recovered_from: int | None = field(default=None, init=False)


@dataclass
class Index:
    stamp: Stamp
    pins: dict[Project, Stamp]
    syntax: dict[str, Syntax | None]
    producer: tuple[str, str] | None
    documents: dict[str, tuple[str, list[Occurrence]]]


def load(stamp, sources, parse, *, pins=None, artifact=None):
    """Use a trusted parser on the same bytes as the approved build manifest."""
    from .syntax import syntax

    require(stamp.revision and stamp.config and stamp.dependencies and len(pins or {}) <= 32)
    require(len(sources) <= 256 and sum(map(len, sources.values())) <= LIMIT)
    producer, documents = None, {}
    if artifact is not None:
        built, digests, digest, data = artifact
        require(built == stamp)
        producer, documents = decode(data, sources, digests, digest)
    trees = {path: syntax(path, parse(path, data)) for path, data in sources.items()}
    # scip-python omits kinds. For both dynamic languages the definition
    # itself must also have a stable name, even for calls from another file.
    for path, (language, occurrences) in documents.items():
        require(trees[path] is not None)
        if language in ("python", "javascript", "javascriptreact"):
            documents[path] = (
                language,
                [
                    replace(
                        o,
                        function=o.definition
                        and (language == "python" or o.function)
                        and o.span in trees[path].functions,
                    )
                    for o in occurrences
                ],
            )
    return Index(stamp, pins or {}, trees, producer, documents)


@dataclass(frozen=True)
class Coverage:
    revision: str
    source_matches: bool
    compiler: str
    producer: tuple[str, str] | None
    language: str | None
    syntax_coverage: tuple[int | None, int] | None
    semantic_coverage: tuple[int, int] | None

    @property
    def syntax_calls(self):
        return self.syntax_coverage[1] if self.syntax_coverage else 0

    @property
    def confirmed_calls(self):
        return self.semantic_coverage[0] if self.semantic_coverage else 0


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


def _unique_object(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs))
    return obj


class View:
    def __init__(self, indexes, heads, allowed, *, contract=None):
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
                tagged = len(tree.tagged_calls) if tree and tree.tagged_calls is not None else None
                self.coverage[project, path] = Coverage(
                    index.stamp.revision,
                    same,
                    status,
                    index.producer,
                    language,
                    (tagged, len(tree.calls)) if same and tree else None,
                    None,
                )
                if same and tree:
                    visible[project, path] = tree, occurrences
                    for o in occurrences:
                        if o.definition:
                            self.definitions[project, path, o.span] = o

        for (project, path), (tree, occurrences) in visible.items():
            source = self.coverage[project, path]
            calls = tree.calls.copy()
            by_span = (
                {o.span: o.symbol for o in occurrences}
                if tree.imported_calls or tree._import_clauses
                else {}
            )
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
                target_coverage = self.coverage[target[:2]]
                if source.producer and target_coverage.producer:
                    if source.producer[0] != target_coverage.producer[0]:
                        continue
                    # Clang emits USRs for both C and C++.
                    if (
                        source.producer[0] == "clang"
                        and source.language != target_coverage.language
                    ):
                        continue
                elif source.language != target_coverage.language:
                    continue
                # scip-python can reuse the first binding's identity even for
                # a later definition. Require evidence for each foreign value.
                target_tree = visible[target[:2]][0]
                if o.span in calls:
                    module = tree.imported_calls.get(o.span)
                elif target[2] in target_tree._unstable or (
                    target_tree._recovered_from is not None
                    and target[2][0] >= target_tree._recovered_from
                ):
                    continue
                elif o.span in tree._import_clauses:
                    module = tree._import_clauses[o.span]
                elif source.language == "python" and target[:2] != use[:2]:
                    clause = tree._import_values.get(o.span)
                    if clause is None or by_span.get(clause) != o.symbol:
                        continue
                    module = tree._import_clauses[clause]
                else:
                    module = None
                if isinstance(module, str):
                    paths = (module + ".py", module + "/__init__.py")
                    if not module or target[0] != project or target[1] not in paths:
                        continue
                elif module and by_span.get(module) != o.symbol.rpartition("/")[0] + "/__init__:":
                    continue
                kind = "reference"
                if o.span in calls:
                    if not calls[o.span] or not self.definitions[target].function:
                        continue
                    kind = "confirmed_call"
                    del calls[o.span]
                self.edges.append(Edge(caller, use, target, kind))
            if source.compiler == "matched":
                total = len(tree.calls)
                self.coverage[project, path] = replace(
                    source, semantic_coverage=(total - len(calls), total)
                )
            for span in sorted(calls):
                self.edges.append(
                    Edge(owners.get(span), (project, path, span), None, "possible_invocation")
                )

        if contract is not None:
            client, handler, schema_path, route, method, digest, data = contract
            if not allowed(client[0], schema_path):
                return
            require(len(data) <= LIMIT and sha256(data).hexdigest() == digest)
            require(isinstance(route, str) and isinstance(method, str))
            try:
                schema = json.loads(data, object_pairs_hook=_unique_object)
                operation = schema["paths"][route][method]
                symbols = operation["x-scip-client"], operation["x-scip-handler"]
            except (KeyError, IndexError, TypeError, RecursionError) as error:
                raise ValueError("invalid service contract") from error
            for symbol in symbols:
                require(
                    isinstance(symbol, str) and symbol.strip() and not symbol.startswith("local ")
                )
            endpoints = []
            for (project, stamp), symbol in zip((client, handler), symbols, strict=True):
                site = targets.get((project, symbol))
                if heads.get(project) != stamp or site not in self.definitions:
                    return
                if not self.definitions[site].function:
                    return
                endpoints.append(site)
            origin, destination = endpoints
            self.edges.append(Edge(origin, origin, destination, "service_contract"))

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
