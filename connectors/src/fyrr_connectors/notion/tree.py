"""Reading a Notion tree: a page's blocks and what lies beneath it, a
database's rows, the way up from a page to a root, and the depth-first walk
that is the only complete enumeration Notion offers.

Nothing here turns a failed read into an empty one. Only Notion's 404 (the
object is gone or not shared with the integration) means "not ours"; every
other error is raised, so a walk either reaches its end or fails.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from functools import partial
from typing import Any

from .client import OLDEST_FIRST, ApiError, Client
from .config import ident
from .render import NESTING, Text

#: A parent chain longer than this is treated as out of scope.
MAX_DEPTH = 100
MAX_NODES = 100_000
#: Parent type -> the endpoint that returns the parent.
_PARENTS = {
    "page_id": "pages",
    "database_id": "databases",
    "data_source_id": "data_sources",
    "block_id": "blocks",
}


def _original(source: object) -> str | None:
    """The block a synced copy shows, from its `synced_from`; None when Notion
    names none that is valid."""
    try:
        return ident(source.get("block_id")) if isinstance(source, Mapping) else None
    except ValueError:
        return None


def trashed(resource: Mapping[str, Any]) -> bool:
    return resource.get("in_trash") is True or resource.get("archived") is True


def _parent(resource: Mapping[str, Any]) -> tuple[str, str] | None:
    """Where `resource` hangs: the endpoint and ID of its parent; None at the
    top of the workspace and in the trash."""
    parent = resource.get("parent")
    if trashed(resource) or not isinstance(parent, Mapping):
        return None
    kind = parent.get("type")
    if kind == "data_source_id" and parent.get("database_id"):
        kind = "database_id"
    return (_PARENTS[kind], ident(parent.get(kind))) if kind in _PARENTS else None


@dataclass(frozen=True)
class Ref:
    """A page or a database; for a page Notion already answered with, the
    page, and for that and a row of a query Notion's clock at that answer."""

    kind: str
    id: str
    page: Mapping[str, Any] | None = None
    at: datetime | None = None


@dataclass
class Visit:
    """One page of a walk. The consumer sets `children` before it takes the
    next visit; left empty, nothing beneath the page is visited."""

    path: tuple[str, ...]
    ref: Ref
    #: The IDs that arrived together with this one: one revision lookup.
    batch: tuple[str, ...]
    children: Sequence[Ref] = ()


@dataclass
class _Level:
    """The children of one node, list by list, and where in them the walk is."""

    open: Callable[[], Iterator[list[Ref]]]
    path: tuple[str, ...]
    #: The child a continued walk passes the others over to reach.
    target: str | None
    #: Whether a continued walk may have finished rows here before it stopped.
    recheck: bool = False
    lists: Iterator[list[Ref]] = field(init=False)
    left: list[Ref] = field(default_factory=list)
    batch: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        self.lists = self.open()


class Tree:
    def __init__(self, client: Client, exclude: frozenset[str] | None = None) -> None:
        # None selects configured roots. An empty set selects the whole workspace.
        self.workspace = exclude is not None
        self.excluded = exclude or frozenset()
        self._blocked: set[str] = set()
        self._client = client
        #: The root pages and databases that exist and are not trashed.
        self.roots: frozenset[str] = frozenset()
        self._parents: dict[str, tuple[str, str] | None] = {}
        #: A cached 403 or 404 differs from a known parent outside the roots.
        self._missing_parents: set[str] = set()
        self.ancestors: set[str] = set()
        #: The pages and databases beneath a synced original that only a copy of it,
        #: shown before it on the same page, reached: the walk passes them by as
        #: seen. By ID, in the order they were met.
        self.copied: dict[str, Ref] = {}
        #: Parents with deferred or missing children until a complete render.
        self.incomplete: set[str] = set()
        #: A missing lookup can end a branch without yielding another visit.
        self.on_missing: Callable[[], None] = lambda: None
        #: The pages read for `copied`.
        self.shown: set[str] = set()
        self._nodes: Counter[str] = Counter()
        self._root = ""

    def _take(self, count: int = 1) -> None:
        self._nodes[self._root] += count
        if self._nodes[self._root] > MAX_NODES:
            raise ValueError("notion_tree_limit")

    def read(self, kind: str, node: str) -> Mapping[str, Any] | None:
        """Read a page or database by ID. None when gone or no longer shared."""
        try:
            resource = self._client.get(f"{kind}s/{node}")
        except ApiError as error:
            if not error.missing:
                raise
            self.on_missing()
            return None
        if resource.get("object") != kind or ident(resource.get("id")) != node:
            raise ValueError("notion_response_invalid")
        return resource

    def page(self, page_id: str) -> Ref | None:
        page = self.read("page", page_id)
        return Ref("page", page_id, page, self._client.server_time) if page else None

    def _blocks(self, parent: str) -> Iterator[Mapping[str, Any]]:
        for blocks in self._client.pages(f"blocks/{parent}/children"):
            yield from blocks

    def body(self, page_id: str, text: Text | None) -> list[Ref]:
        """Read the page's blocks to the bottom: their text goes to `text`,
        and the pages and databases beneath the page are returned in document
        order. A nested block list that is gone is left out; the page's own
        list, and any other failure, raises."""
        # A missing nested list can hide both text and child pages.
        complete = text is not None
        children: list[Ref] = []
        seen = {page_id}
        #: What a synced copy on this page showed, by the original it shows.
        shown: dict[str, list[Ref]] = {}
        levels: list[tuple[Iterator[Mapping[str, Any]], int, bool, str | None]]
        levels = [(self._blocks(page_id), 0, True, None)]
        while levels:
            blocks, indent, own, origin = levels[-1]
            try:
                block = next(blocks, None)
            except ApiError as error:
                if len(levels) == 1 or not error.missing:
                    raise
                complete = False
                self.incomplete.add(page_id)
                block = None
            if block is None:
                levels.pop()
                continue
            self._take()
            if block.get("object") != "block" or not isinstance(block.get("type"), str):
                raise ValueError("notion_response_invalid")
            kind = block.get("type")
            if trashed(block):
                continue
            block_id = ident(block.get("id"))
            if block_id in seen or block_id in self.excluded:
                continue
            seen.add(block_id)
            if kind in ("child_page", "child_database"):
                # Its blocks are its own document, never this page's text.
                ref = Ref(kind.removeprefix("child_"), block_id)
                if own:
                    children.append(ref)
                    self._parents.setdefault(block_id, ("pages", page_id))
                elif origin is not None:
                    shown.setdefault(origin, []).append(ref)
                continue
            if own and kind == "synced_block":
                # The original, after a copy showed its blocks: they are seen.
                for ref in shown.pop(block_id, ()):
                    self.copied.setdefault(ref.id, ref)
                    self.incomplete.add(page_id)
                    complete = False
            if text is not None:
                text.block(indent, block)
            if block.get("has_children") is True:
                data = block.get(kind) if isinstance(kind, str) else None
                # A synced copy shows the original's blocks; what lies beneath
                # them belongs to the original's page. A table holds only cells.
                source = data.get("synced_from") if isinstance(data, Mapping) else None
                copy = source is not None
                owns = own and kind != "table" and not copy
                # Without text to render, blocks that own no page add nothing:
                # a listing does not read them.
                if owns or text is not None:
                    inner = _original(source) if copy else origin
                    nested = self._blocks(block_id)
                    levels.append((nested, indent + (kind in NESTING), owns, inner))
        if complete:
            self.incomplete.discard(page_id)
        return children

    def _row(self, row: Mapping[str, Any], at: datetime, seen: set[str]) -> Ref | None:
        """What a row of a query is: a page or, in a wiki, a database, which
        Notion gives as each of its data sources. None for one that is trashed,
        gone, not shared or already read in an overlapping query."""
        kind, row_id = row.get("object"), ident(row.get("id"))
        if row_id in seen or row_id in self.excluded:
            return None
        seen.add(row_id)
        self._take()
        if kind == "page":
            return None if trashed(row) else Ref("page", row_id, row, at)
        if kind != "data_source":
            raise ValueError("notion_response_invalid")
        if "parent" not in row:
            # A partial answer names no database.
            try:
                row = self._client.get(f"data_sources/{row_id}")
            except ApiError as error:
                if not error.missing:
                    raise
                self.on_missing()
                return None
        if trashed(row):
            return None
        endpoint, database_id = _parent(row) or ("", "")
        if endpoint != "databases":
            raise ValueError("notion_response_invalid")
        return Ref("database", database_id, at=at)

    def rows(self, database_id: str) -> Iterator[list[Ref]]:
        """The rows of a database, one list per answer, oldest first, to the
        end or an error. A database that is gone, trashed or only a linked
        view of one elsewhere has none."""
        database = self.read("database", database_id)
        if database is None or trashed(database):
            return
        sources = database.get("data_sources")
        if not isinstance(sources, list):
            raise ValueError("notion_response_invalid")
        for source in sources:
            self._take()
            if not isinstance(source, Mapping):
                raise ValueError("notion_response_invalid")
            try:
                query = f"data_sources/{ident(source.get('id'))}/query"
                seen: set[str] = set()
                for rows in self._client.pages(query, OLDEST_FIRST):
                    at = self._client.server_time
                    yield [ref for row in rows if (ref := self._row(row, at, seen))]
            except ApiError as error:
                if not error.missing:
                    raise
                self.on_missing()

    def learn(self, page: Mapping[str, Any]) -> None:
        """Take a page's parent from its current resource: it is newer than
        what an earlier look at that page gave."""
        node = ident(page.get("id"))
        self._missing_parents.discard(node)
        self._remember(node, page)

    def _remember(self, node: str, resource: Mapping[str, Any]) -> None:
        parent = _parent(resource)
        if self.workspace:
            self._blocked.discard(node)
            if trashed(resource):
                self._blocked.add(node)
            elif parent is None:
                place = resource.get("parent")
                kind = place.get("type") if isinstance(place, Mapping) else None
                if not isinstance(kind, str) or not kind:
                    raise ValueError("notion_response_invalid")
                # An unknown parent (e.g. agent_id) ends the readable chain.
                if kind != "workspace" and self.excluded:
                    self._blocked.add(node)
        self._parents[node] = parent

    def refresh(self) -> None:
        """Catch-up/negative checks must not reuse a pre-move parent chain."""
        self._parents.clear()
        self._missing_parents.clear()
        self._blocked.clear()

    def scope(self, ref: Ref) -> str | None:
        """Validate the fetched parent against the one that queued the page."""
        assert ref.page is not None
        actual = _parent(ref.page)
        if actual != self._parents.get(ref.id):
            self.refresh()
        self.learn(ref.page)
        return None if trashed(ref.page) else self.root_of(ref.id)

    def root_of(self, node: str, endpoint: str = "pages") -> str | None:
        root = self.root_ref(node, endpoint)
        return root.id if root else None

    def root_ref(self, node: str, endpoint: str = "pages") -> Ref | None:
        """Find the highest readable page or database, including its walk kind."""
        before = len(self._parents)
        root = self._ascend(node, endpoint)
        # Charge parent lookups to the tree they belong to, including walks
        # started separately by search or a published-ID check.
        self._root = root.id if root else node
        if len(self._parents) > before:
            self._take(len(self._parents) - before)
        return root

    def _ascend(self, node: str, endpoint: str) -> Ref | None:
        highest = None
        for _ in range(MAX_DEPTH):
            if node in self.excluded:
                return None
            if not self.workspace and node in self.roots:
                return Ref("page", node)
            if node not in self._parents:
                self.ancestors.add(node)
                try:
                    self._remember(node, self._client.get(f"{endpoint}/{node}"))
                except ApiError as error:
                    if not error.missing and (error.transient or error.status != 403):
                        raise
                    self._missing_parents.add(node)
                    self._parents[node] = None
            if node in self._missing_parents:
                self.on_missing()
                return None if self.excluded else highest
            if node in self._blocked:
                return None
            if self.workspace and endpoint in ("pages", "databases"):
                highest = Ref(endpoint.removesuffix("s"), node)
            parent = self._parents[node]
            if parent is None:
                return highest
            endpoint, node = parent
        if self.workspace:
            raise ValueError("notion_tree_limit")
        return None

    def walk(
        self,
        start: Ref,
        resume: Sequence[str] = (),
        done: Callable[[Ref, tuple[str, ...]], bool] = lambda _ref, _batch: True,
        visited: set[str] | None = None,
        unfinished: list[str] | None = None,
        root: str | None = None,
    ) -> Iterator[Visit]:
        """Depth-first from `start`, a page before what lies beneath it; a
        database is passed through to its rows. `resume` is the path of the
        last visit of a walk that stopped: at each level the entries before
        it are passed over, and an entry that vanished starts its level
        again. Rows created in one minute have no promised order, so a row
        before the entry is passed over only if it is `done`, and a database
        among them is walked again but for its rows that are; a level that
        starts again walks such a database in full. A page is
        visited once per walk. A listing shares `visited` across roots;
        content walks start afresh so a later change can add descendants."""
        visited = set() if visited is None else visited
        #: Databases walked but for their `done` rows.
        rechecked: set[str] = set()
        # Keep any search parent across its separate child walks.
        base = len(unfinished) if unfinished is not None else 0
        levels = [_Level(lambda: iter([[start]]), (), resume[0] if resume else None)]
        while levels:
            self._root = root or start.id
            level = levels[-1]
            # A sibling database can fail before the next page is yielded.
            if unfinished is not None:
                unfinished[base:] = level.path
            if not level.left:
                refs = next(level.lists, None)
                if refs is not None:
                    level.left = refs[::-1]
                    level.batch = tuple(ref.id for ref in refs if ref.kind == "page")
                elif level.target is not None:
                    level.target = None
                    visited -= rechecked
                    rechecked.clear()
                    level.lists = level.open()
                else:
                    levels.pop()
                continue
            ref = level.left.pop()
            self._take()
            path = (*level.path, ref.id)
            below, recheck = None, False
            if ref.id == level.target:
                level.target = None
                below = resume[len(path)] if len(path) < len(resume) else None
            elif level.target is not None or level.recheck:
                if ref.at is None or (ref.kind == "page" and done(ref, level.batch)):
                    continue
                recheck = True
            if ref.id in visited or ref.id in self.excluded:
                continue
            visited.add(ref.id)
            if ref.kind == "database":
                if recheck:
                    rechecked.add(ref.id)
                levels.append(_Level(partial(self.rows, ref.id), path, below, recheck))
                continue
            visit = Visit(path, ref, level.batch)
            yield visit
            children = list(visit.children)
            if children:
                levels.append(_Level(partial(iter, [children]), path, below))
