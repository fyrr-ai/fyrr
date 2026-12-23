"""Bundled GitHub provider: fixed content and deletion-safe full-ID listing."""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Iterator
from dataclasses import replace
from functools import partial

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
from ..consistency import consistent_read
from ..validate import ContractViolation
from . import conversation, render
from .auth import AppAuth
from .client import Client, ResponseLimit
from .config import RepositoryScope, Scope, Settings
from .feeds import (
    ConversationRef,
    Cursor,
    FeedKind,
    RepoCursor,
    Repository,
    comment_hints,
    conversations,
    inventory,
    refresh_budget,
)
from .permissions import AccessSnapshot, container
from .tree import Tree

QUARANTINE = (Section(text="\0"),)
_RENDERED = re.compile(r"[0-9a-f]{64}")


def _stamped(known: str, stamp: str) -> bool:
    """Whether `known` is a file's revision rendered at `stamp`."""
    return (
        known[64:65] == ":"
        and known[65:] == stamp
        and _RENDERED.fullmatch(known, 0, 64) is not None
    )


class GitHub(Connector[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _open(self):
        settings, scope = self.context.settings, self.context.scope
        assert isinstance(settings, Settings) and isinstance(scope, Scope)
        self.client = Client(settings.api_endpoint)
        self.auth = AppAuth(self.client, settings)
        self.tree = Tree(self.client)
        self.installed = inventory(self.client)
        self.scope = scope
        self.repos = {
            item.id: Repository.read(self.client, item.id)
            for item in scope.repositories
            if item.id in self.installed
        }
        if any(repo.owner_id != self.auth.installation.account_id for repo in self.repos.values()):
            raise ValueError("github_repository_account_mismatch")
        if self.context.permissions == "sync" and any(
            repo.visibility != "private" for repo in self.repos.values()
        ):
            raise ValueError("github_sync_private_only")
        self.known: dict[str, str] = {}
        # Roots without a revision: those the effective view lacks, until this
        # run upserts one, and those this run deletes.
        self.missed: set[str] = set()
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
        return self.known.get(root)

    def _missing_roots(self, observed: set[int]):
        known_repos = {ref.repo_id for root in self.known if (ref := ConversationRef.decode(root))}
        for item in self.scope.repositories:
            if item.id not in self.installed and item.id not in observed | known_repos:
                # Even a files-only source has stable repository prefixes.
                prefix = f"github:repo:{item.id}:"
                if not any(root.startswith(prefix) for root in self.known):
                    raise ValueError("github_repository_not_installed")

    def _upsert(self, root: str, rendered: render.Rendered) -> Upsert:
        return Upsert(
            root_id=root,
            source_revision=rendered.revision,
            metadata=rendered.metadata,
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
        self._open()
        state = Cursor.decode(cursor, self.scope)
        self._missing_roots(state.observed)
        state.repos = {key: value for key, value in state.repos.items() if key in self.installed}
        durable = cursor or Cursor(state.fingerprint).encode()
        pending: dict[str, Upsert | Delete] = {}
        limits = self.context.limits

        # The `batch_weight` of each pending change; their sum bounds the batch's bytes.
        weights: dict[str, int] = {}

        def flush(frontier: str) -> ContentBatch:
            batch = ContentBatch(changes=document_changes(pending.values()), cursor=frontier)
            pending.clear()
            weights.clear()
            return batch

        def hand(change: Upsert | Delete | None):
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
                yield flush(durable)
            pending[change.root_id] = change
            weights[change.root_id] = weight
            if isinstance(change, Upsert):
                self.known[change.root_id] = change.source_revision
                self.missed.discard(change.root_id)
            else:
                # Gone for the rest of the run: a later read that finds it again
                # publishes it, though the view still holds the same revision.
                self.known.pop(change.root_id, None)
                self.missed.add(change.root_id)

        for item in self.scope.repositories:
            if item.id not in self.repos:
                continue
            repo = self.repos[item.id]
            previous = state.repos.get(item.id, RepoCursor())
            frontier = self.client.server_time.isoformat()
            refs = list(conversations(self.client, repo, item, previous.since))
            if len(refs) > MAX_ENTRIES:
                raise ValueError("github_conversation_limit")
            # Hints are not deduplicated: a later canonical read can contradict an earlier one.
            for ref in refs:
                yield from hand(conversation.read(self, repo, ref))
            for ref in comment_hints(self.client, repo, item, previous.since):
                yield from hand(conversation.read(self, repo, ref))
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
            rotate = previous.rotate
            now = int(self.client.server_time.timestamp())
            elapsed = (
                max(1, now - previous.refresh_step) if previous.refresh_step is not None else 900
            )
            budget = refresh_budget(len(refresh), elapsed)
            remaining = [ref for ref in refresh if (ref.id, int(ref.kind == FeedKind.PR)) > rotate]
            # Fill the budget across the wrap: a short tail must not add a poll.
            candidates = (remaining + refresh[: max(0, budget - len(remaining))])[:budget]
            for ref in candidates:
                yield from hand(conversation.read(self, repo, ref))
            completed = budget >= len(remaining)
            next_rotate = (
                (candidates[-1].id, int(candidates[-1].kind == FeedKind.PR))
                if candidates and budget != len(remaining)
                else (0, 0)
            )
            commit = None
            if item.prose or item.code:
                # All is read at this commit: a push meanwhile is for the next run. Two answers
                # in a row must agree on it, as one can come from a replica that is behind.
                commit = consistent_read(
                    partial(self.tree.head, repo, item), error="github_branch_unstable"
                )
                files = list(self.tree.files(repo, item, commit))
                current = {ref.root for ref in files}
                repository_revision = hashlib.sha256(
                    json.dumps(
                        [render.FILE_FORMAT, repo.name, repo.visibility, repo.archived]
                    ).encode()
                ).hexdigest()[:32]
                acquired = []
                for file in files:
                    # Without the commit: a push reads again only the files it changes.
                    stamp = f"{file.blob}:{repository_revision}"
                    known = self._lookup(file.root)
                    if _stamped(known, stamp) if known else not file.size:
                        continue
                    try:
                        if file.size > limits.document_max_bytes:
                            raise render.InvalidDocument
                        body = self.tree.blob(repo, file)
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
                        change = (
                            self._upsert(file.root, rendered)
                            if rendered.sections
                            else Delete(root_id=file.root, source_revision=rendered.revision)
                        )
                        if isinstance(change, Upsert):
                            change = replace(
                                change, source_revision=change.source_revision + ":" + stamp
                            )
                    except (render.InvalidDocument, ResponseLimit):
                        change = self._bad(file.root, repo, "github-file", file.blob)
                    acquired.append(change)
                    if len(acquired) == 8:
                        repo.verify(self.client)
                        for prepared in acquired:
                            yield from hand(prepared)
                        acquired.clear()
                if acquired:
                    repo.verify(self.client)
                    for prepared in acquired:
                        yield from hand(prepared)
                repo.verify(self.client)
                for root in list(self.known):
                    if root.startswith(f"github:repo:{item.id}:file:") and root not in current:
                        yield from hand(Delete(root_id=root, source_revision=commit))
            finished = int(self.client.server_time.timestamp())
            state.repos[item.id] = RepoCursor(
                frontier,
                commit,
                next_rotate,
                finished,
                finished
                if completed
                else (previous.rotation_start if previous.rotation_start is not None else now),
            )
            state.observed.add(item.id)
        yield flush(state.encode())

    def _ids(self, repo: Repository, item: RepositoryScope, roots: set[str]):
        for ref in conversations(self.client, repo, item, None):
            # Canonical binding is checked even when no body is needed. An edit
            # during the pass lists a conversation again: its last read counts.
            if conversation.find(self, repo, ref) is not None:
                roots.add(ref.root)
            else:
                roots.discard(ref.root)
        if item.prose or item.code:
            commit = self.tree.head(repo, item)
            self._listing_heads[item.id] = commit
            roots.update(file.root for file in self.tree.files(repo, item, commit))
            if self.tree.head(repo, item) != commit:
                raise ValueError("github_branch_moved_during_listing")

    def _listing_ids(self, observed: set[int] | None = None) -> set[str]:
        self._missing_roots(observed or set())
        roots: set[str] = set()
        self._listing_heads: dict[int, str] = {}
        # Known roots this pass read and found gone.
        self._gone: set[str] = set()
        for item in self.scope.repositories:
            if item.id not in self.repos:
                continue
            repo = self.repos[item.id]
            self._ids(repo, item, roots)
            # Offset pagination can miss an old object as updates reorder it.
            for root in self.known:
                ref = ConversationRef.decode(root)
                if ref is None or ref.repo_id != item.id or root in roots:
                    continue
                if not (
                    (ref.kind == FeedKind.ISSUE and item.issues)
                    or (ref.kind == FeedKind.PR and item.pull_requests)
                ):
                    continue
                if conversation.find(self, repo, ref) is not None:
                    roots.add(root)
                else:
                    self._gone.add(root)
            current = Repository.read(self.client, item.id)
            if current != repo:
                raise ValueError("github_repository_moved_during_listing")
            if len(roots) > MAX_ENTRIES:
                raise ValueError("github_listing_limit")
        for item in self.scope.repositories:
            # Check earlier repositories again after the later ones were read.
            if (
                item.id in self.repos
                and (item.prose or item.code)
                and self.tree.head(self.repos[item.id], item) != self._listing_heads[item.id]
            ):
                raise ValueError("github_branch_moved_during_listing")
        if inventory(self.client) != self.installed:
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
        roots = self._listing_ids(state.observed) | set(self.known)
        access = AccessSnapshot.read(self.client, self.repos)
        configured = {repo.id for repo in self.scope.repositories}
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
