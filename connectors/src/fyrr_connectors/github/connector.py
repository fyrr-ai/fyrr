"""Bundled GitHub provider: fixed content and deletion-safe full-ID listing."""

from __future__ import annotations

import hashlib
import heapq
import json
import re
import time
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime
from itertools import chain
from operator import itemgetter

from .._filters import accounts
from .._http import MAX_ENTRIES
from ..arrow import (
    Delete,
    Metadata,
    Section,
    Upsert,
    batch_bytes,
    batch_weight,
    document_changes,
)
from ..connector import (
    Connector,
    ContainerGrant,
    ContentBatch,
    DocumentPermission,
    ListingBatch,
    PermissionBatch,
    PrincipalBatch,
    SyncKind,
)
from ..validate import ContractViolation
from . import code_extract, conversation, render
from .auth import AppAuth
from .client import ApiError, Client, ResponseLimit, number, object_id
from .config import Scope, SelectedRepository, Settings
from .feeds import (
    MAX_BLANK_BLOBS,
    ConversationRef,
    Cursor,
    FeedKind,
    RepoCursor,
    Repository,
    comment_hints,
    conversations,
    inventory,
    inventory_identity,
    listed,
    refresh_budget,
)
from .permissions import AccessSnapshot, collaborators, container
from .tree import Tree

QUARANTINE = (Section(text="\0"),)
#: Seconds after which a run first hands over what it has read: it can be killed at any time.
HAND_OVER = 60
#: The share of an hour's requests that content leaves to the permission and member reads, and
#: its rotation to the feeds and the files, for the rest of the hour.
SPARE = 0.1
#: Bound the cursor even if every repository has an unfinished walk (see feeds._RECORD).
MAX_REPOSITORIES = 200
#: The conversations that the cursor names at most as denied.
DENIED = 32
_RENDERED = re.compile(r"[0-9a-f]{64}")


def _stamped(known: str, stamp: str) -> bool:
    """Whether `known` is a revision rendered at `stamp`."""
    return (
        known[64:65] == ":"
        and known[65:] == stamp
        and _RENDERED.fullmatch(known, 0, 64) is not None
    )


class GitHub(Connector[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _check(self) -> Iterator[int]:
        from .._http import MissingPermission
        from .auth import READ_PERMISSIONS

        settings = self.context.settings
        client = Client(settings.api_endpoint)
        auth = AppAuth(client, settings)

        def require_read(grants):
            for permission in READ_PERMISSIONS:
                if grants.get(permission) not in ("read", "write", "admin"):
                    raise MissingPermission(permission)

        if isinstance(auth.permissions, dict):
            require_read(auth.permissions)
        auth.token()
        require_read(auth.token_permissions)
        client.refresh = None  # Report a refused token immediately.
        yield 0
        # The installation pages already carry the selection metadata. A sync
        # also fetches each repository, which would exhaust the check budget.
        rules = self.context.scope.repositories
        missing = {r.id: r for r in rules if r.id is not None}
        if len(missing) > MAX_REPOSITORIES:
            raise ValueError("github_repository_limit")
        named = [r for r in rules if r.id is None]
        patterns = any(r.pattern is not None for r in named)
        seen: set[int] = set()
        names: set[str] | None = set() if named else None
        count = 0
        for entries in client.pages("/installation/repositories", key="repositories"):
            for entry in entries:
                repo, name = inventory_identity(entry, seen, names)
                seen.add(repo)
                rule = missing.pop(repo, None)
                for candidate in named:
                    if candidate.matches(name):
                        if rule is not None:
                            raise ValueError("github_inventory_duplicate")
                        rule = candidate
                if rule is None:
                    continue
                branch = rule.selected_branch(
                    entry.get("default_branch"), entry.get("visibility"), self.context.permissions
                )
                if branch is not None:
                    count += 1
                    if count + len(missing) > MAX_REPOSITORIES:
                        raise ValueError("github_repository_limit")
            yield count
            if not patterns and count == len(rules):
                return
        if missing:
            raise ValueError("github_repository_not_installed")

    def _open(self):
        settings, scope = self.context.settings, self.context.scope
        assert isinstance(settings, Settings) and isinstance(scope, Scope)
        self.client = Client(settings.api_endpoint)
        self.auth = AppAuth(self.client, settings)
        self.tree = Tree(self.client)
        self.scope = scope
        self.installed = inventory(self.client, scope)
        self.items: dict[int, SelectedRepository] = {}
        self.repos: dict[int, Repository] = {}
        self.skipped: set[int] = set()
        self.explicit = {r.id for r in scope.repositories if r.id is not None}
        selected = len(self.explicit)
        if selected > MAX_REPOSITORIES:
            raise ValueError("github_repository_limit")
        for rule in scope.repositories:
            candidates = (rule.id,) if rule.id is not None else self.installed.keys()
            for repo_id in candidates:
                if repo_id not in self.installed:
                    continue
                name, default = self.installed[repo_id]
                if rule.id is None and not rule.matches(name):
                    continue
                if repo_id in self.items or repo_id in self.skipped:
                    raise ValueError("github_inventory_duplicate")
                repo = Repository.read(self.client, repo_id)
                if name and repo.name != name:
                    raise ValueError("github_repository_moved_during_listing")
                if repo.owner_id != self.auth.installation.account_id:
                    raise ValueError("github_repository_account_mismatch")
                branch = rule.selected_branch(default, repo.visibility, self.context.permissions)
                if branch is None:
                    self.skipped.add(repo_id)
                    continue
                if rule.id is None:
                    selected += 1
                    if selected > MAX_REPOSITORIES:
                        raise ValueError("github_repository_limit")
                self.items[repo_id] = SelectedRepository(
                    repo_id,
                    branch,
                    rule.issues and not (rule.pattern is not None and repo.issues_disabled),
                    rule.pull_requests,
                    rule.prose,
                    rule.code,
                    rule.pattern is not None,
                    rule.branch is None,
                    rule.history_depth,
                    rule.code_paths if rule.code else (),
                    rule.code_exclude,
                    rule.language_overrides,
                )
                self.repos[repo_id] = repo
        self.known: dict[str, str] = {}
        # Roots without a revision: those the effective view lacks, until this
        # run upserts one, and those this run deletes.
        self.missed: set[str] = set()
        # Roots the effective view lacked, whatever this run did to them.
        self.new: set[str] = set()
        if self.context.next_revisions:
            while entries := self.context.next_revisions():
                self.known.update(entries)
                if len(self.known) > MAX_ENTRIES:
                    raise ValueError("github_revision_view_limit")

    def _lookup(self, root: str) -> str | None:
        if root not in self.known and root not in self.missed and self.context.lookup_revisions:
            found = self.context.lookup_revisions([root])
            self.known.update(found)
            if root not in found:
                self.missed.add(root)
                self.new.add(root)
        return self.known.get(root)

    def _missing_roots(self, observed: set[int]):
        known_repos = {ref.repo_id for root in self.known if (ref := ConversationRef.decode(root))}
        for item in self.scope.repositories:
            if item.id is None:
                continue
            if item.id not in self.installed and item.id not in observed | known_repos:
                # Even a files-only source has stable repository prefixes.
                prefix = f"github:repo:{item.id}:"
                if not any(root.startswith(prefix) for root in self.known):
                    raise ValueError("github_repository_not_installed")

    def _upsert(self, root: str, rendered: render.Rendered) -> Upsert:
        return Upsert(
            root_id=root,
            source_revision=rendered.revision,
            metadata=accounts(rendered.metadata, rendered.author, *rendered.assignees)
            if self.context.permissions == "sync"
            else rendered.metadata,
            attributes=rendered.attributes,
            sections=rendered.sections,
            readers=self.context.readers if self.context.permissions == "fixed" else (),
        )

    def _bad(self, root: str, repo: Repository, kind: str, identity: object) -> Upsert:
        revision = hashlib.sha256(f"invalid:{render.FORMAT}:{identity}".encode()).hexdigest()
        return Upsert(
            root_id=root,
            source_revision=revision,
            metadata=Metadata(
                source_uri=f"https://github.com/{repo.name}", source_type=kind, project=repo.name
            ),
            sections=QUARANTINE,
            readers=self.context.readers if self.context.permissions == "fixed" else (),
        )

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        started = time.monotonic()
        self._open()
        # Moves with the reads: what it says is done is pending or handed over.
        state = Cursor.decode(cursor, self.scope)
        self._missing_roots(state.observed)
        state.observed.intersection_update(self.items.keys() | self.explicit)
        state.denied = [
            root
            for root in state.denied
            if (ref := ConversationRef.decode(root))
            and (item := self.items.get(ref.repo_id))
            and (item.issues if ref.kind == FeedKind.ISSUE else item.pull_requests)
        ]
        if state.turn not in self.items:
            state.turn = None
        state.repos = {key: state.repos.get(key, RepoCursor()) for key in self.repos}
        # Reconcile can remove conversations without advancing content. A rename
        # can also select a different rule for the same numeric repository.
        indexed: dict[int, int] = {}
        indexed_commits: dict[int, set[str]] = {}
        for root in self.known:
            if match := re.fullmatch(r"github:repo:([1-9][0-9]*):commit:[0-9a-f]+", root):
                indexed_commits.setdefault(int(match[1]), set()).add(root)
            if ref := ConversationRef.decode(root):
                indexed[ref.repo_id] = indexed.get(ref.repo_id, 0) | (
                    1 if ref.kind == FeedKind.ISSUE else 2
                )
        # Only legacy numeric IDs with pinned branches keep the original cursor.
        tracked = {
            key
            for key, item in self.items.items()
            if key not in self.explicit or item.default_branch
        }
        for key in tracked:
            item, place = self.items[key], state.repos[key]
            enabled = int(item.issues) | (int(item.pull_requests) << 1)
            present = indexed.get(key, 0) & enabled
            if enabled != place.coverage & 3 or (place.coverage >> 2) & ~present:
                place.since, place.walk = None, ()
            place.coverage = enabled | (present << 2)
        kept = state.encode()
        pending: dict[str, Upsert | Delete] = {}
        limits = self.context.limits
        spare = SPARE if self.context.permissions == "sync" else 0
        reads, due = 0, float(HAND_OVER)
        # fyrr takes one change of a new document from a run: these had theirs.
        handed: set[str] = set()
        # What the last run was denied, and this one was told nothing of.
        unanswered: set[str] = set()
        # When the feeds of each repository were read, and the seconds that its files and its
        # rotation took after that.
        asked: dict[int, int] = {}
        took: dict[int, int] = {}

        # The `batch_weight` of each pending change; their sum bounds the batch's bytes.
        weights: dict[str, int] = {}

        def flush() -> ContentBatch:
            nonlocal kept
            kept = state.encode()
            batch = ContentBatch(changes=document_changes(pending.values()), cursor=kept)
            handed.update(self.new & pending.keys())
            pending.clear()
            weights.clear()
            return batch

        def clock() -> int:
            return int(self.client.server_time.timestamp())

        def low(share: float) -> bool:
            """Whether a run that has read something leaves the rest of the hour's requests."""
            return reads > 0 and self.client.low(share, state.spent)

        def pause(place: bool = True) -> Iterator[ContentBatch]:
            """Called before a read: ends a run when GitHub's hourly limit is near, and hands
            over what a long one has: changes, or with `place` only how far it is."""
            nonlocal reads, due
            if low(spare):
                state.spent = int(self.client.reset)
                raise ValueError("github_rate_wait_budget")
            reads += 1
            age = time.monotonic() - started
            if age >= due and (pending or (place and state.encode() != kept)):
                due = 2 * age
                yield flush()

        def hand(change: Upsert | Delete | None, ref: ConversationRef | None = None):
            if change is None:
                return
            known = self._lookup(change.root_id)
            if isinstance(change, Upsert) and change.source_revision == known:
                return
            encoded = None
            if isinstance(change, Upsert):
                # A document the contract rejects, or that is too large, is
                # replaced by the quarantine marker and keeps its revision.
                try:
                    encoded = document_changes([change])
                    rejected = encoded.get_total_buffer_size() > limits.max_bytes
                except ContractViolation:
                    rejected = True
                if rejected:
                    change = replace(
                        change,
                        sections=QUARANTINE,
                        metadata=Metadata(
                            source_uri="https://github.com", source_type="github-document"
                        ),
                    )
                    encoded = None
            if encoded is None:
                encoded = document_changes([change])
            if encoded.get_total_buffer_size() > limits.max_bytes:
                raise ValueError("github_batch_limit")
            weight = batch_weight(encoded)
            candidate = {**pending, change.root_id: change}
            bound = sum(weights.values()) - weights.get(change.root_id, 0) + weight
            if pending and (
                len(candidate) > limits.max_rows
                or batch_bytes(candidate.values(), bound, limits.max_bytes) > limits.max_bytes
            ):
                yield flush()
                if change.root_id in handed:
                    return
            pending[change.root_id] = change
            weights[change.root_id] = weight
            if isinstance(change, Upsert):
                # Quarantine leaves no new revision in the next run's view.
                if ref and ref.repo_id in tracked and change.sections is not QUARANTINE:
                    state.repos[ref.repo_id].coverage |= 4 if ref.kind == FeedKind.ISSUE else 8
                self.known[change.root_id] = change.source_revision
                self.missed.discard(change.root_id)
            else:
                # Gone for the rest of the run: a later read that finds it again
                # publishes it, though the view still holds the same revision.
                self.known.pop(change.root_id, None)
                self.missed.add(change.root_id)

        def read(repo: Repository, ref: ConversationRef) -> Iterator[ContentBatch]:
            change = conversation.read(self, repo, ref)
            unanswered.discard(ref.root)
            if not isinstance(change, Upsert) and ref.root not in state.denied:
                # Those of former runs stay: they are asked for again.
                state.denied = [*state.denied, ref.root][:DENIED]
            yield from hand(change, ref)

        def repository(item: SelectedRepository) -> Iterator[ContentBatch]:
            repo, place = self.repos[item.id], state.repos[item.id]
            begun = clock()
            # First what the last run was denied. An answer counts, so no source stops here.
            for root in list(state.denied):
                ref = ConversationRef.decode(root)
                if ref is not None and ref.repo_id == item.id:
                    yield from pause()
                    try:
                        yield from read(repo, ref)
                    except ApiError as error:
                        # The repository's Issues are off: that says nothing of this one.
                        if error.status != 410:
                            raise
                        unanswered.add(root)
                    else:
                        state.denied.remove(root)
            # A walk that goes on does not go back to what it has passed: one more finds what
            # changed there since. It counts from here, so that the next run finds the changes
            # of what is in `handed`.
            for start in (place.walk[0], begun) if place.walk else (begun,):
                # Hints are not deduplicated: a later canonical read can contradict an earlier
                # one.
                for hint, after in chain(
                    conversations(self.client, repo, item, place),
                    comment_hints(self.client, repo, item, place),
                ):
                    yield from pause()
                    if hint is not None and hint.root not in handed:
                        yield from read(repo, hint)
                    place.walk = (start, *after)
                # The next walk lists what changed since this one began, in whichever run.
                if place.since is None or item.issues or item.pull_requests or not item.code_paths:
                    place.since = datetime.fromtimestamp(start, UTC).isoformat()
                place.walk = ()
            commit, asked[item.id] = None, clock()
            file_prefix = f"github:repo:{item.id}:file:"
            read_files = item.prose or item.code
            # A rename can move the repository into a rule that takes no files.
            # Verify the repository before deleting the previous rule's files.
            if read_files or (
                item.id not in self.explicit
                and any(root.startswith(file_prefix) for root in self.known)
            ):
                # All is read at this commit: a push meanwhile is for the next run.
                commit = self.tree.head(repo, item) if read_files else None
                files = list(self.tree.files(repo, item, commit))
                current = {ref.root for ref in files}
                # Confirm missing paths before a file refresh can exhaust the request budget.
                gone = [
                    root
                    for root in self.known
                    if root.startswith(file_prefix) and root not in current
                ]
                if gone:
                    repo.verify(self.client)
                    for root in gone:
                        yield from hand(Delete(root_id=root, source_revision=commit or "empty"))
                repository_revision = hashlib.sha256(
                    json.dumps(
                        [
                            render.FILE_FORMAT,
                            repo.id if item.by_pattern else repo.name,
                            repo.visibility,
                            repo.archived,
                        ]
                    ).encode()
                ).hexdigest()[:32]
                numbered = list(enumerate(files, 1))
                # From where the last run stopped: a file that leaves no revision is read in
                # each run, and must not keep it from the others.
                parts = [numbered[place.file :]]
                if place.file:
                    parts.append(numbered[: place.file])
                for part in parts:
                    acquired: list[Upsert | Delete | None] = []
                    for following, file in part:
                        # Without the commit: a push reads again only the files it changes.
                        stamp = f"{file.blob}:{repository_revision}"
                        if file.language is not None:
                            language = file.language or code_extract.identify(file.path, b"")
                            version = code_extract.version(
                                language,
                                oversized=render.oversized(file, limits.document_max_bytes),
                            )
                            stamp += f":{version}:{file.language}"
                            stamp += f":{limits.document_max_bytes}"
                        known = self._lookup(file.root)
                        if known and _stamped(known, stamp):
                            continue
                        if known is None and (file.size == 0 or file.blob in state.blank):
                            continue
                        if not acquired:
                            # Without a change the time until the next hand-over is for files.
                            yield from pause(False)
                        reading_blob = True
                        try:
                            if file.size is not None and file.size > limits.document_max_bytes:
                                raise render.InvalidDocument
                            body = self.tree.blob(repo, file)
                            if len(body) > limits.document_max_bytes:
                                raise render.InvalidDocument
                            reading_blob = False
                            # Only the latest commit of the file is read.
                            commits = self.client.pages(
                                repo.path + "/commits",
                                {"sha": commit, "path": file.path, "per_page": 1},
                                repository=repo.id,
                            )
                            latest = next(commits, [])
                            rendered = render.file(
                                repo,
                                file,
                                body,
                                latest[0] if latest else None,
                                limits.document_max_bytes,
                            )
                            change: Upsert | Delete | None
                            if rendered.sections:
                                change = self._upsert(file.root, rendered)
                                change = replace(
                                    change, source_revision=change.source_revision + ":" + stamp
                                )
                            else:
                                if (
                                    file.size != 0
                                    and len(state.blank) < MAX_BLANK_BLOBS
                                    and file.blob not in state.blank
                                ):
                                    state.blank.append(file.blob)
                                change = (
                                    Delete(root_id=file.root, source_revision=rendered.revision)
                                    if known is not None
                                    else None
                                )
                        except (render.InvalidDocument, ResponseLimit):
                            if file.language is None or not reading_blob:
                                change = self._bad(file.root, repo, "github-file", file.blob)
                            else:
                                marker = render.file(
                                    repo, file, None, None, limits.document_max_bytes
                                )
                                change = replace(
                                    self._upsert(file.root, marker),
                                    source_revision=marker.revision + ":" + stamp,
                                )
                        except Exception:
                            # Files wait in groups of eight for a repository check.
                            # Keep the existing checkpoint separate: it may carry
                            # confirmed deletes. Replay this group from its start.
                            ready = [entry for entry in acquired if isinstance(entry, Upsert)]
                            if ready:
                                if pending:
                                    yield flush()
                                try:
                                    repo.verify(self.client)
                                    for entry in ready:
                                        yield from hand(entry)
                                except (ApiError, ValueError):
                                    # A failed check must not replace the file error.
                                    pass
                            raise
                        acquired.append(change)
                        # Also when a hand-over is due: a slow run would else end in the
                        # middle of the same eight each time.
                        if len(acquired) == 8 or time.monotonic() - started >= due:
                            repo.verify(self.client)
                            for prepared in acquired:
                                yield from hand(prepared)
                            acquired.clear()
                            place.file = following
                    if acquired:
                        repo.verify(self.client)
                        for prepared in acquired:
                            yield from hand(prepared)
                    if not gone:
                        repo.verify(self.client)
                    place.file = 0
            place.commit = commit
            state.observed.add(item.id)
            took[item.id] = clock() - asked[item.id]

        def history(item: SelectedRepository) -> Iterator[ContentBatch]:
            repo = self.repos[item.id]
            head = state.repos[item.id].commit
            if item.history_depth:
                yield from pause()
                if not (item.prose or item.code):
                    head = self.tree.head(repo, item)
            commits = self.tree.history(repo, head, item.history_depth)
            for root, key in commits.items():
                # Immutable content. Only a change of locator or rendering needs a refresh.
                stamp = hashlib.sha256(
                    json.dumps(
                        [
                            render.COMMIT_FORMAT,
                            repo.name,
                            item.branch,
                            key,
                            limits.document_max_bytes,
                        ]
                    ).encode()
                ).hexdigest()
                known = self._lookup(root)
                if known and _stamped(known, stamp):
                    continue
                yield from pause()
                facts = self.tree.commit(repo, key)
                try:
                    rendered = render.commit(
                        repo, item.branch, key, *facts, limits.document_max_bytes
                    )
                    change = self._upsert(root, rendered)
                    change = replace(change, source_revision=change.source_revision + ":" + stamp)
                except render.InvalidDocument:
                    change = self._bad(root, repo, "github-commit", key)
                repo.verify(self.client)
                yield from hand(change)
            # No negative evidence until the pinned window and its details succeeded.
            gone = indexed_commits.get(item.id, set()) - commits.keys()
            if gone:
                repo.verify(self.client)
                for root in sorted(gone):
                    yield from hand(Delete(root_id=root, source_revision=head or "empty"))

        def again(item: SelectedRepository) -> Iterator[tuple[int, Repository, ConversationRef]]:
            """What the rotation reads of a repository in this run, and since when each is due.
            Asking for the next one says that this one is read."""
            repo, place = self.repos[item.id], state.repos[item.id]
            if item.code_paths and not (item.issues or item.pull_requests):
                return
            refresh = sorted(
                (
                    ref
                    for root in list(self.known)
                    if (ref := ConversationRef.decode(root)) is not None
                    and ref.repo_id == item.id
                    and (
                        (ref.kind == FeedKind.ISSUE and item.issues)
                        or (ref.kind == FeedKind.PR and item.pull_requests)
                    )
                ),
                key=lambda ref: (ref.id, int(ref.kind == FeedKind.PR)),
            )
            now = asked[item.id]
            if place.refresh_step is None:
                # From here it waits like the others, if this run does not come to it.
                place.refresh_step = now - 900
            elapsed = max(1, now - place.refresh_step)
            budget = refresh_budget(len(refresh), elapsed)
            remaining = [
                ref for ref in refresh if (ref.id, int(ref.kind == FeedKind.PR)) > place.rotate
            ]
            # Fill the budget across the wrap: a short tail must not add a poll.
            candidates = (remaining + refresh[: max(0, budget - len(remaining))])[:budget]
            for done, ref in enumerate(candidates):
                yield now - elapsed + elapsed * done // budget, repo, ref
                place.rotate = (ref.id, int(ref.kind == FeedKind.PR))
                # What a run leaves of its budget stays due.
                place.refresh_step = now - elapsed + elapsed * (done + 1) // budget
            # The time that this repository took itself does not count, that of others does.
            place.refresh_step = now + took[item.id]
            if budget == len(remaining):
                place.rotate = (0, 0)
            if budget >= len(remaining):
                place.rotation_start = place.refresh_step
            elif place.rotation_start is None:
                place.rotation_start = now

        order = list(self.items.values())
        ids = list(self.items)
        first = ids.index(state.turn) + 1 if state.turn is not None and state.turn in ids else 0
        order = order[first:] + order[:first]
        # The first walk through a repository can take hours: it comes after the others.
        new = [item for item in order if state.repos[item.id].since is None]
        try:
            for part in ([item for item in order if item not in new], new):
                for item in part:
                    # A run that stops here leaves the next one to the others.
                    state.turn = item.id if order[1:] else None
                    yield from repository(item)
                state.turn = None
                # Then the rotation: what is due the longest comes first, in whichever repository.
                for _, repo, ref in heapq.merge(*map(again, part), key=itemgetter(0)):
                    if low(spare + SPARE):
                        # The rest is for what the next runs find changed: they go on from here.
                        break
                    before = clock()
                    yield from pause()
                    if ref.root not in handed:
                        yield from read(repo, ref)
                    took[repo.id] += clock() - before
            # Now a conversation that GitHub denied is gone.
            state.denied = sorted(unanswered)
            histories = [item for item in order if item.history_depth or item.id in indexed_commits]
            if histories and pending:
                yield flush()
            for item in histories:
                state.turn = item.id if len(histories) > 1 else None
                yield from history(item)
            state.turn = None
        except Exception:
            if pending or state.encode() != kept:
                yield flush()
            raise
        # No envelope for an idle source with only the selected tree to check.
        if pending or state.encode() != cursor or not any(item.code_paths for item in order):
            yield flush()

    def _listing_ids(self, observed: set[int] | None = None) -> set[str]:
        self._missing_roots(observed or set())
        roots: set[str] = set()
        # Known roots that must no longer inherit the repository grant.
        self._gone: set[str] = set()
        for repo_id, item in self.items.items():
            repo = self.repos[repo_id]
            # The feed does not give the ID of a pull request: a known one is found by its
            # number, one that content has not read yet is left out.
            pulls: set[int] = set()
            for entry in listed(self.client, repo, item, None):
                ordinal = number(entry.get("number"))
                if "pull_request" in entry:
                    pulls.add(ordinal)
                else:
                    issue = ConversationRef(repo.id, FeedKind.ISSUE, object_id(entry), ordinal)
                    roots.add(issue.root)
            if item.prose or item.code or item.history_depth:
                commit = self.tree.head(repo, item)
                if item.prose or item.code:
                    roots.update(file.root for file in self.tree.files(repo, item, commit))
                roots.update(self.tree.history(repo, commit, item.history_depth))
            prefixes = (f"github:repo:{repo_id}:file:", f"github:repo:{repo_id}:commit:")
            for root in self.known:
                if root in roots:
                    continue
                if root.startswith(prefixes):
                    self._gone.add(root)
                    continue
                # A missing conversation still needs confirmation from GitHub.
                ref = ConversationRef.decode(root)
                if ref is None or ref.repo_id != item.id:
                    continue
                if not (
                    (ref.kind == FeedKind.ISSUE and item.issues)
                    or (ref.kind == FeedKind.PR and item.pull_requests)
                ):
                    self._gone.add(root)
                    continue
                if ref.number in pulls or conversation.find(self, repo, ref):
                    roots.add(root)
                else:
                    self._gone.add(root)
            current = Repository.read(self.client, repo_id)
            if current != repo:
                raise ValueError("github_repository_moved_during_listing")
            if len(roots) > MAX_ENTRIES:
                raise ValueError("document_limit")
        if inventory(self.client, self.scope) != self.installed:
            raise ValueError("github_inventory_changed_during_listing")
        return roots

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        self._open()
        yield from self.listing_batches(
            cursor, sorted(self._listing_ids()), lambda: self.context.next_revisions is not None
        )

    def permissions(self, cursor: str | None) -> Iterator[PermissionBatch]:
        if self.context.permissions == "fixed":
            return
        self._open()
        state = Cursor.decode(cursor, self.scope)
        self._missing_roots(state.observed)
        # Every required inventory, catalog, negative check and ACL read must
        # finish before the first permission batch is yielded.
        before = {repo.id: collaborators(self.client, repo) for repo in self.repos.values()}
        roots = self._listing_ids(state.observed) | set(self.known)
        access = AccessSnapshot.read(self.client, self.repos, before)
        configured = self.explicit | self.repos.keys() | state.observed
        if any(rule.pattern is not None for rule in self.scope.repositories):
            state.skipped = len(self.skipped)
        repository_ids = configured | {int(root.split(":")[2]) for root in roots}
        grants = []
        for repo_id in sorted(repository_ids):
            readers = access.readers.get(repo_id, ())
            revision = hashlib.sha256(json.dumps(readers).encode()).hexdigest()
            grants.append(
                ContainerGrant(
                    container_id=container(repo_id),
                    container_kind="github_repository",
                    permission_revision=revision,
                    readers=readers,
                )
            )
        documents = [
            DocumentPermission(
                root_id=root,
                permission_revision=hashlib.sha256(
                    (("gone:" if root in self._gone else "bind:") + root).encode()
                ).hexdigest(),
                readers=(),
                containers=() if root in self._gone else (container(int(root.split(":")[2])),),
            )
            for root in sorted(roots)
        ]
        state.observed.intersection_update(self.explicit)
        state.observed.update(self.repos)
        frontier = state.encode()
        # Every batch is cut and measured before the first is yielded: no
        # provider call follows the first yield. Grants and documents go in
        # batches of their own, grants first.
        batches: list[PermissionBatch] = []
        try:
            if grants:
                batches += self.split_batches(
                    SyncKind.PERMISSIONS,
                    cursor,
                    grants,
                    lambda part, _number, _last: PermissionBatch(
                        container_grants=part, cursor=frontier
                    ),
                )
            if documents:
                batches += self.split_batches(
                    SyncKind.PERMISSIONS,
                    frontier if batches else cursor,
                    documents,
                    lambda part, _number, _last: PermissionBatch(documents=part, cursor=frontier),
                )
        except ContractViolation as error:
            raise ValueError("github_permission_batch_limit") from error
        yield from batches or [PermissionBatch(cursor=frontier)]

    def members(self, cursor: str | None) -> Iterator[PrincipalBatch]:
        if self.context.permissions == "fixed":
            return
        self._open()
        state = Cursor.decode(cursor, self.scope)
        self._missing_roots(state.observed)
        access = AccessSnapshot.read(self.client, self.repos)
        state.observed.intersection_update(self.explicit)
        state.observed.update(self.repos)
        frontier = state.encode()
        snapshot_id = hashlib.sha256(f"{frontier}:{time.time_ns()}".encode()).hexdigest()
        # Every part is cut and measured before the first is yielded. The worker
        # uses a snapshot only once its last part arrives.
        try:
            batches = list(
                self.split_batches(
                    SyncKind.MEMBERS,
                    cursor,
                    access.users,
                    lambda users, part, last: PrincipalBatch(
                        snapshot_id=snapshot_id,
                        part=part,
                        last=last,
                        users=tuple(users),
                        cursor=frontier,
                    ),
                )
            )
        except ContractViolation as error:
            raise ValueError("github_member_batch_limit") from error
        yield from batches
