"""The Notion connector: pages and database rows under the configured root
pages as text.

Synced readers prove access by reading the same document under a personal
token. Fixed connections keep their configured readers.

Design, the reference review and the tenant items: docs/connectors/notion.md.
"""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from typing import Any

from .._filters import accounts
from .._snapshot import Grant, SyncedSnapshot
from ..arrow import Delete, Metadata, Section, Upsert
from ..connector import ContentBatch, ContentBatcher, ListingBatch, SourceContext
from ..validate import MAX_URI_BYTES
from . import config
from .changes import (
    MAX_WALKS,
    PATH_LEVELS,
    SEARCH,
    SETTLE,
    Cursor,
    changed,
    earlier,
    later,
    newest,
    settled,
)
from .client import ApiError, Client, instant
from .config import Profile, ident
from .render import InvalidText, Oversized, Text, clean, plain, title
from .tree import Ref, Tree, trashed

#: Bumped when the rendered text of an unchanged page would differ.
RENDER_FORMAT = "3"
#: Marks a document the worker must quarantine, as `local_files` does.
QUARANTINE = [Section(text="\0")]
_ROW_PARENTS = ("data_source_id", "database_id")


def _revision(page: Mapping[str, Any], mark: str) -> str:
    """Identity of what a read of `page` publishes. Notion stamps edits to
    the minute, so `mark` tells a read that may be followed by another edit
    with the same stamp (`unsettled`) from one that cannot."""
    parts = [RENDER_FORMAT, page.get("last_edited_time"), mark]
    return hashlib.sha256(repr(parts).encode()).hexdigest()[:32]


class Notion(SyncedSnapshot[config.Settings, config.Scope]):
    Settings = config.Settings
    Scope = config.Scope

    def __init__(self, context: SourceContext[config.Settings, config.Scope]) -> None:
        super().__init__(context)
        if context.scope.workspace and context.permissions != "fixed":
            raise ValueError("fixed_readers_required")

    def _discover(self) -> list[Ref]:
        """Finish search before handing over any changes. Keep only the
        fields needed for incremental checks, never trust hints for scope."""
        self._hints: list[list[dict[str, Any]]] = []
        # A data source can be the only hint for a shared database.
        seeds: dict[str, str] = {}
        for hints in self._client.pages("search", {"sort": SEARCH["sort"]}):
            batch = []
            for page in hints:
                if page.get("object") == "data_source":
                    seeds[ident(page.get("id"))] = "data_sources"
                    if "parent" in page:
                        self._tree.learn(page)
                    continue
                if page.get("object") != "page" or instant(page.get("last_edited_time")) is None:
                    raise ValueError("notion_response_invalid")
                page_id = ident(page.get("id"))
                self._tree.learn(page)
                seeds[page_id] = "pages"
                batch.append(
                    {
                        "object": "page",
                        "id": page_id,
                        "last_edited_time": page["last_edited_time"],
                        "in_trash": trashed(page),
                    }
                )
            self._hints.append(batch)
        roots = {
            root
            for node, endpoint in seeds.items()
            if (root := self._tree.root_ref(node, endpoint))
        }
        self._tree.refresh()
        self._tree.ancestors.clear()
        return sorted(roots, key=lambda root: root.id)

    def _read_roots(self, access: bool = False) -> Iterator[tuple[Ref, Mapping[str, Any]]]:
        scope = self.context.scope
        exclude = frozenset(scope.exclude or ()) if scope.workspace else None
        self._tree = Tree(self._client, exclude)
        roots = (
            self._discover()
            if scope.workspace
            else [Ref("page", node) for node in scope.root_pages]
        )
        for root in roots:
            resource = self._tree.read(root.kind, root.id)
            if resource is None:
                if access or scope.workspace:
                    continue
                raise ValueError("notion_root_unreadable")
            if scope.workspace:
                self._tree.learn(resource)
                if self._tree.root_ref(root.id, root.kind + "s") != root:
                    continue
            yield root, resource

    def _check(self) -> Iterator[int]:
        settings = self.context.settings
        self._client = Client(settings.token.reveal(), settings.api_endpoint)
        count = 0
        for _, resource in self._read_roots():
            count += not trashed(resource)
            yield count

    def _open(self, *, access: bool = False, profile: Profile | None = None) -> list[Ref]:
        """Read the live roots. Only an explicitly configured missing root
        fails content and reconcile. Access checks revoke its subtree."""
        settings = self.context.settings
        token = settings.token.reveal()
        if profile:
            personal = profile.token.reveal()
            if token.strip() == personal.strip():
                return []
            token = personal
        self._client = Client(token, settings.api_endpoint)
        if profile:
            me = self._client.get("users/me")
            bot = me.get("bot")
            owner = bot.get("owner") if isinstance(bot, dict) else None
            user = (
                owner.get("user")
                if isinstance(owner, dict) and owner.get("type") == "user"
                else None
            )
            if (
                me.get("object") != "user"
                or me.get("type") != "bot"
                or not isinstance(user, dict)
                or user.get("id") != profile.user_id
            ):
                return []
        #: Published revisions as far as they were looked up, then as this run changes them.
        self._cached: dict[str, str | None] = {}
        self._examined: dict[str, str] = {}
        self._view = self.context.lookup_revisions is not None
        self._projects: dict[str, str | None] = {}
        self._unsettled: str | None = None
        live = []
        for root, resource in self._read_roots(access):
            self._projects[root.id] = (
                title(resource) if root.kind == "page" else clean(plain(resource.get("title")))
            )
            if not trashed(resource):
                live.append(root)
        self._tree.roots = frozenset(root.id for root in live)
        return live

    def _visible(self, profile: Profile | None = None) -> dict[str, str]:
        """Render under this token with a fresh tree, including database rows."""
        live = self._open(access=True, profile=profile)
        self._root_revisions: dict[str, str] = {}
        visited: set[str] = set()
        visible = {}
        batcher = ContentBatcher(self.context.limits)
        for start in live:
            for visit in self._tree.walk(start, visited=visited):
                ref = visit.ref if visit.ref.page is not None else self._tree.page(visit.ref.id)
                root = self._tree.scope(ref) if ref is not None else None
                if ref is None or root is None:
                    continue
                change, visit.children = self._examine(ref, root, descend=True)
                # A copy rendered before its original consumed the original's
                # children. Check their scope and bodies like any other child.
                if self._tree.copied:
                    visit.children = [*visit.children, *self._tree.copied.values()]
                    self._tree.copied.clear()
                if (
                    isinstance(change, Upsert)
                    and change.sections != QUARANTINE
                    and not batcher.oversized(batcher.encode(change))
                ):
                    visible[ref.id] = change.source_revision
        return visible

    def access(self) -> dict[str, Grant]:
        profiles = self.context.settings.profiles
        if not profiles:
            return {}
        primary = self._visible()
        grants: dict[str, list[str]] = defaultdict(list)
        for profile in profiles:
            try:
                visible = self._visible(profile)
            except (ApiError, ValueError):
                # Discard even earlier pages on an incomplete delegated read.
                continue
            for page_id, revision in visible.items():
                if primary.get(page_id) == revision:
                    grants[page_id].append(f"usr:notion:{profile.user_id}")
        return {key: Grant(primary[key], tuple(sorted(users))) for key, users in grants.items()}

    def _lookup(self, pages: Sequence[str]) -> None:
        """Learn the published and pending revisions of `pages`."""
        lookup = self.context.lookup_revisions
        unknown = [page for page in dict.fromkeys(pages) if page not in self._cached]
        if lookup is None or not unknown:
            return
        found = lookup(unknown)
        self._cached.update({page: found.get(page) for page in unknown})

    def _author(self, page: Mapping[str, Any]) -> str | None:
        """The name of the page's creator; None when Notion will not tell."""
        user = page.get("created_by")
        return clean(user.get("name") or "") if isinstance(user, Mapping) else None

    def _upsert(
        self,
        page: Mapping[str, Any],
        page_id: str,
        root: str,
        revision: str,
        sections: list[Section],
    ) -> Upsert:
        parent = page.get("parent")
        parent = parent if isinstance(parent, Mapping) else {}
        database = parent.get("database_id")
        change = Upsert(
            root_id=page_id,
            source_revision=revision,
            metadata=Metadata(
                source_uri=clean(page.get("url") or "", MAX_URI_BYTES)
                or f"https://www.notion.so/{page_id.replace('-', '')}",
                source_type="notion-row" if parent.get("type") in _ROW_PARENTS else "notion-page",
                title=title(page),
                author=self._author(page),
                project=self._projects.get(root),
                created_at=instant(page.get("created_time")),
                updated_at=instant(page.get("last_edited_time")),
                connector_map={
                    "page_id": page_id,
                    "root_page_id": root,
                    "database_id": database if isinstance(database, str) else None,
                },
            ),
            sections=sections,
            readers=self.context.readers if self.context.permissions == "fixed" else (),
        )
        if self.context.permissions == "sync":
            # The edit stamp can be identical for two readers seeing different
            # blocks, or for two edits made during the same minute.
            fields = asdict(change)
            # Stabilization affects when to read, never who may read.
            fields["source_revision"] = RENDER_FORMAT
            body = json.dumps(fields, default=str, sort_keys=True).encode()
            creator = page.get("created_by")
            uid = creator.get("id") if isinstance(creator, Mapping) else None
            change = replace(
                change,
                metadata=accounts(
                    change.metadata, f"notion:{uid}" if isinstance(uid, str) and uid else None
                ),
                source_revision=hashlib.sha256(body).hexdigest(),
                permission_revision="fyrr:require-proof:v1",
            )
        return change

    def _examine(
        self, ref: Ref, root: str, descend: bool
    ) -> tuple[Upsert | Delete | None, list[Ref]]:
        """The change the page asks for, and the pages and databases beneath
        it. A page whose published revision is current is read only to
        `descend`. A delete is due for what is published or was handed over
        earlier in this run; without the worker's revisions, for any trashed page."""
        page = ref.page
        assert page is not None and ref.at is not None
        known = self._cached.get(ref.id)
        if trashed(page):
            removed = Delete(root_id=ref.id, source_revision=_revision(page, "trashed"))
            return (removed if known is not None or not self._view else None), []
        is_settled = settled(page, ref.at)
        stamp = page.get("last_edited_time")
        if not is_settled:
            self._unsettled = earlier(stamp, self._unsettled)
        revision = _revision(page, "settled" if is_settled else "unsettled")
        self._examined[ref.id] = revision
        if ref.id in self._tree.roots:
            self._root_revisions[ref.id] = revision
        current = self.context.permissions == "fixed" and known == revision
        if current and not descend:
            return None, []
        limit = self.context.limits.document_max_bytes
        row = _parent_type(page) in _ROW_PARENTS
        text = None if current else Text(limit, None if row else title(page, limit))
        if text is not None and row:
            # A row's properties open with its title.
            text.properties(page.get("properties"))
        try:
            children = self._tree.body(ref.id, text)
        except ApiError as error:
            if error.missing:
                # It vanished since it was read; the full-ID listing judges that.
                self._tree.incomplete.add(ref.id)
                return None, []
            if not error.refused:
                raise
            # A block list Notion will not serve: a bad document, not a failed sync.
            self._tree.incomplete.add(ref.id)
            bad = None if text is None else self._upsert(page, ref.id, root, revision, QUARANTINE)
            return bad, []
        if text is None:
            return None, children
        try:
            sections = text.sections()
        except (Oversized, InvalidText):
            sections = QUARANTINE
        if sections:
            change = self._upsert(page, ref.id, root, revision, sections)
            return (None if known == change.source_revision else change), children
        # Nothing to index: a page without text is not published, an emptied one leaves.
        emptied = Delete(root_id=ref.id, source_revision=_revision(page, "empty"))
        return (emptied if known is not None else None), children

    def _retained(self, change: Upsert) -> bool:
        """Whether the worker keeps `change` an upsert: past `retention_days`
        it deletes the document instead. An hour short of that is too close."""
        days = self.context.limits.retention_days
        updated = change.metadata.updated_at
        if days is None or updated is None:
            return True
        age = datetime.now(UTC) - updated + timedelta(hours=1)
        return age.days < days

    def _done(self, ref: Ref, batch: tuple[str, ...]) -> bool:
        """Whether a row a continued walk passes over was handed over before."""
        self._lookup(batch)
        assert ref.page is not None and ref.at is not None
        # An unsettled row may have gained a descendant in the same minute.
        # Its published revision does not attest that its subtree is finished.
        return settled(ref.page, ref.at) and self._cached.get(ref.id) == _revision(
            ref.page, "settled"
        )

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        live = self._open()
        state = Cursor.decode(cursor)
        if self._tree.workspace:
            excluded = "".join(sorted(self._tree.excluded))
            digest = hashlib.sha256(excluded.encode()).hexdigest()[:16] if excluded else ""
            if state.exclude != digest:
                # A child becoming eligible need not have a recent edit.
                state = Cursor(exclude=digest)
        state.root_revisions = {
            key: value for key, value in state.root_revisions.items() if key in self._tree.roots
        }
        self._root_revisions = state.root_revisions
        # A root that was not walked yet: the first sync, or a root added since.
        previous = set(state.roots)
        state.roots = [(root.kind, root.id) for root in live]
        state.walks += [root for root in state.roots if root not in previous]
        if state.since is None:
            # Before the first walk, so no edit made during it is missed.
            state.since = "" if self._tree.workspace else newest(self._client)
        # A batch carries the walk's position as of its last page. The
        # watermark moves only with the last batch of the pass: after a crash
        # search is read again and the revision lookup skips what is durable.
        batcher = ContentBatcher(self.context.limits)
        resume = cursor or state.encode()
        # A published revision can make search or a resumed database walk
        # skip the page and its children. Only hand over finished subtrees.
        unfinished: list[str] = []
        deferred: set[str] = set()
        self._tree.on_missing = lambda: deferred.update(unfinished)
        try:
            for batch in self._content(state, cursor, batcher, unfinished, deferred):
                resume = batch.cursor
                deferred.clear()
                yield batch
        except Exception:
            rows = batcher._pending_upserts(deferred.union(unfinished))
            if rows is not None:
                yield ContentBatch(changes=rows, cursor=resume)
            raise

    def _content(
        self,
        state: Cursor,
        sent: str | None,
        batcher: ContentBatcher,
        unfinished: list[str],
        deferred: set[str],
    ) -> Iterator[ContentBatch]:
        durable = state.encode()
        #: The documents handed over in this run: the delete if that came last.
        handed: dict[str, Delete | None] = {}

        def flush() -> ContentBatch:
            nonlocal sent
            batch = ContentBatch(changes=batcher.take()[1], cursor=durable)
            sent = durable
            return batch

        def hand(change: Upsert | Delete) -> Iterator[ContentBatch]:
            # Search can show a trashed page twice in one pass; the same
            # delete again would only repeat what fyrr already has.
            if isinstance(change, Delete) and handed.get(change.root_id) == change:
                return
            encoded = batcher.encode(change)
            if batcher.oversized(encoded) and isinstance(change, Upsert):
                if self.context.permissions == "sync":
                    change = replace(change, source_revision="oversized:" + change.source_revision)
                    if self._cached.get(change.root_id) == change.source_revision:
                        return
                encoded = batcher.encode(replace(change, sections=QUARANTINE))
            if batcher.oversized(encoded):
                raise ValueError("notion_batch_limit")
            # A full batch is taken when the next change comes, so its cursor
            # is the position after the page of its last change.
            if batcher.full or not batcher.fits(encoded):
                yield flush()
            batcher.add(encoded)
            if isinstance(change, Delete):
                # If the delete is omitted, its ancestors must still lead to it.
                deferred.update(unfinished)
            handed[change.root_id] = change if isinstance(change, Delete) else None
            self._cached[change.root_id] = (
                change.source_revision if isinstance(change, Upsert) else None
            )

        def walks() -> Iterator[ContentBatch]:
            nonlocal durable
            while state.walks:
                kind, start = state.walks[0]
                endpoint = "pages" if kind == "page" else "databases"
                # None: it left the roots while it waited; the listing removes it.
                root = self._tree.root_of(start, endpoint)
                visits = (
                    self._tree.walk(
                        Ref(kind, start), state.path, self._done, unfinished=unfinished, root=root
                    )
                    if root
                    else ()
                )
                for visit in visits:
                    self._lookup(visit.batch)
                    ref = visit.ref if visit.ref.page is not None else self._tree.page(visit.ref.id)
                    actual_root = self._tree.scope(ref) if ref is not None else None
                    if ref is not None and actual_root is not None:
                        change, visit.children = self._examine(ref, actual_root, descend=True)
                        if visit.children:
                            unfinished.append(ref.id)
                        if change is not None:
                            yield from hand(change)
                        # A synced copy or a missing block list can leave children unread.
                        # Mark their path after hand, which can flush the previous batch.
                        if ref.id in self._tree.incomplete:
                            deferred.update(unfinished, [ref.id])
                    state.path = list(visit.path[:PATH_LEVELS])
                    state.since = earlier(self._unsettled, state.since)
                    durable = state.encode()
                del state.walks[0]
                state.path = []
                durable = state.encode()

        yield from walks()
        assert state.since is not None
        head = state.since
        search = self._hints if self._tree.workspace else self._client.pages("search", SEARCH)
        for hints in changed(search, state.since):
            self._lookup([ident(hint.get("id")) for hint in hints])
            for hint in hints:
                page_id = ident(hint.get("id"))
                head = later(hint.get("last_edited_time"), head)
                if page_id in self._tree.excluded:
                    continue
                # Refresh a parent looked up for an earlier candidate even
                # when its hint has the already-published revision. A second
                # hint of a page changed in this run may contradict the first.
                if (
                    not trashed(hint)
                    and (
                        self._examined.get(page_id) == _revision(hint, "settled")
                        or (
                            self.context.permissions == "fixed"
                            and _revision(hint, "settled")
                            in (self._cached.get(page_id), self._root_revisions.get(page_id))
                        )
                    )
                    and page_id not in self._tree.ancestors
                    and page_id not in handed
                ):
                    continue
                # Search can be behind: the page is read again by ID.
                try:
                    ref = self._tree.page(page_id)
                except ApiError as error:
                    if (
                        error.transient
                        or error.status != 403
                        or page_id not in self._tree.ancestors
                    ):
                        raise
                    continue
                if ref is None or ref.page is None:
                    continue
                if self._tree.workspace:
                    self._tree.refresh()
                self._tree.learn(ref.page)
                root = self._tree.root_of(page_id)
                if root is None and not trashed(ref.page):
                    # Outside the roots. One that left them leaves at the listing.
                    continue
                change, children = self._examine(ref, root or "", descend=False)
                if change is not None:
                    yield from hand(change)
                if page_id in self._tree.incomplete:
                    deferred.add(page_id)
                queued = [(child.kind, child.id) for child in children]
                if queued:
                    # With the page's own change, so a crash loses neither.
                    unfinished.append(page_id)
                    state.walks = queued if len(queued) <= MAX_WALKS else [("page", page_id)]
                    durable = state.encode()
                    yield from walks()
                    unfinished.pop()
        state.since = earlier(self._unsettled, head)
        durable = state.encode()
        if batcher or durable != sent:
            yield flush()
        # The pages beneath a synced original that only a copy shown before it
        # reached, which the walk passes by (#934). They are read after all else
        # the run does, so that they change none of it: in batches after its last,
        # with its cursor. Each page and its way up to a root are read again now.
        # Only an upsert that stays one is handed over: what a page the run read
        # already, one whose read fails, one that is not settled (the watermark
        # stays the run's) or any delete asks for is left as the walk leaves it.
        if self._tree.copied:
            self._tree.refresh()
        while self._tree.copied:
            start = self._tree.copied.pop(next(iter(self._tree.copied)))
            visits = self._tree.walk(start)
            while True:
                try:
                    visit = next(visits, None)
                    if visit is None:
                        break
                    if visit.ref.id in self._examined:
                        continue
                    self._tree.shown.add(visit.ref.id)
                    self._lookup(visit.batch)
                    # A row comes with the page its query read: not now.
                    ref = self._tree.page(visit.ref.id)
                    root = self._tree.scope(ref) if ref is not None else None
                    if ref is None or ref.page is None or ref.at is None or root is None:
                        continue
                    change, visit.children = self._examine(ref, root, descend=True)
                    if not settled(ref.page, ref.at):
                        continue
                except (ApiError, ValueError):
                    break
                if isinstance(change, Upsert) and self._retained(change):
                    yield from hand(change)
        if batcher:
            yield flush()

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        live = self._open()
        started = self._client.server_time - SETTLE
        included: set[str] = set()
        converged = False

        def scan(start: Ref, visited: set[str]) -> Iterator[str]:
            for visit in self._tree.walk(start, visited=visited):
                ref = visit.ref if visit.ref.page is not None else self._tree.page(visit.ref.id)
                if ref is None or self._tree.scope(ref) is None:
                    continue
                try:
                    visit.children = self._tree.body(ref.id, None)
                except ApiError as error:
                    if not error.missing:
                        raise
                    continue
                if ref.id not in included:
                    included.add(ref.id)
                    yield ref.id

        def found() -> Iterator[str]:
            nonlocal converged
            visited: set[str] = set()
            for root in live:
                yield from scan(root, visited)
            # Ascending updates put a page edited again ahead of the scan, not
            # behind it. Search is only a hint, so it cannot be the deletion guard.
            query = {
                "filter": {"property": "object", "value": "page"},
                "sort": {"direction": "ascending", "timestamp": "last_edited_time"},
            }
            for _ in range(4):
                before = len(included)
                for hints in self._client.pages("search", query):
                    for hint in hints:
                        if hint.get("object") != "page":
                            raise ValueError("notion_response_invalid")
                        stamp = instant(hint.get("last_edited_time"))
                        if stamp is None:
                            raise ValueError("notion_response_invalid")
                        if stamp < started:
                            continue
                        self._tree.refresh()
                        yield from scan(Ref("page", ident(hint.get("id"))), set())
                if len(included) == before:
                    converged = True
                    break
            # Search can lag, and moves may not stamp the page on a real tenant:
            # check every published/pending root absent from the traversal afresh.
            # Without a revision view, never attest a deletion-safe listing.
            next_revisions = self.context.next_revisions
            if next_revisions is not None:
                while revisions := next_revisions():
                    for page_id, _ in revisions:
                        if page_id not in included:
                            self._tree.refresh()
                            if not self._tree.workspace:
                                yield from scan(Ref("page", ident(page_id)), set())
                                continue
                            # A readable page survives even if both search and
                            # the block listing missed it. Check descendants
                            # separately by their own published IDs.
                            ref = self._tree.page(ident(page_id))
                            if ref is not None and self._tree.scope(ref) is not None:
                                included.add(ref.id)
                                yield ref.id

        yield from self.listing_batches(
            cursor, found(), lambda: converged and self.context.next_revisions is not None
        )


def _parent_type(page: Mapping[str, Any]) -> object:
    parent = page.get("parent")
    return parent.get("type") if isinstance(parent, Mapping) else None
