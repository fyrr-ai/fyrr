"""Four independent Jira feeds; safe progress comes after acknowledged batches."""

import hashlib
import json
import threading
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from functools import partial, wraps
from itertools import chain

from .._files import require_documents
from .._http import MAX_ENTRIES, MAX_RESPONSE, time
from ..arrow import Delete, Metadata, Section, Upsert, document_changes
from ..connector import (
    Connector,
    ContainerGrant,
    ContentBatch,
    ContentBatcher,
    DocumentPermission,
    PermissionBatch,
    PrincipalBatch,
    SourceGroup,
    SourceUser,
    SyncKind,
)
from ..consistency import ConfirmedFacts
from ..validate import ContractViolation
from . import issues, render
from .adf import ADFError
from .auth import Identity
from .client import ApiError, Client, number
from .comments import visibility_signature
from .config import Scope, Settings
from .feeds import BindingRevisionLimit, Cursor, IssueBinding, fingerprint, rotation
from .members import Directory, account_id, user_id
from .permissions import (
    DYNAMIC,
    PolicyGraph,
    anonymous_browse,
    browse_scheme,
    container,
    digest,
    field_id,
    policy_token,
    team_readers,
)
from .projects import Project, browseable, lead

#: Issue IDs one search reconciles (`reconcileIssues` takes at most 50).
RECONCILE_IDS = 50
#: Issues read at once, and before anything of them is handed over.
READERS = 8
READ_IDS = 100
#: Seconds between two full passes, and for a round of the rotation.
RESCAN = 43200
#: Seconds without a change after which a content batch carries the cursor alone.
CURSOR_SECONDS = 60


def _pooled(operation):
    """A sync with the threads that read its issues."""

    @wraps(operation)
    def run(self, cursor):
        self.lock = threading.Lock()
        self.pool = ThreadPoolExecutor(READERS)
        try:
            yield from operation(self, cursor)
        finally:
            self.pool.shutdown(cancel_futures=True)

    return run


def _mark(hint):
    """What a search answer says of an issue that its binding depends on."""
    fields = hint["fields"]
    return fields["updated"], *_binding(hint)


def _binding(issue):
    fields = issue["fields"]
    return number(fields["project"]["id"]), render.number_level(fields)


class Jira(Connector[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    lock: threading.Lock
    pool: ThreadPoolExecutor

    def _open(self, cursor=None, content=False, *, listing=False):
        self.settings, self.scope = self.context.settings, self.context.scope
        self.read_files = self.scope.include_attachments
        if self.read_files:
            require_documents()
        self.attached: dict[int, set[str]] = defaultdict(set)
        self.file_skips: dict[str, str] = {}
        self.proven: dict[int, dict[str, str]] = {}
        self.file_limit = min(MAX_RESPONSE, self.context.limits.document_max_bytes)
        key = hashlib.sha256(
            (
                fingerprint(self.settings, self.scope)
                + json.dumps(
                    [
                        self.context.permissions,
                        self.context.readers if self.context.permissions == "fixed" else (),
                    ]
                )
            ).encode()
        ).hexdigest()
        if listing:
            # Earlier listing cursors carry only an ID, part and optional skip counts.
            parts = cursor.split(":", 2) if cursor and self.scope.project_keys else []
            cursor = (
                parts[2]
                if len(parts) == 3 and not parts[2].startswith('{"skipped_projects"')
                else None
            )
        self.state = Cursor.decode(cursor, key)
        self.client = Client(self.settings)
        self.identity = Identity.read(self.client, self.settings)
        self.known: dict[str, str] = {}
        #: Each project as the run read it, archived ones too, with its lead; read once.
        self.read_projects = ConfirmedFacts(error="jira_project_changed_during_read")
        self.projects: dict[int, Project] = {}
        self.gone = set()
        self.skipped: dict[int, str] = {}
        self.schemes: dict[int, tuple] = {}
        self.teams: set[int] = set()
        self.graph = None
        if self.context.next_revisions:
            while page := self.context.next_revisions():
                self.known.update(page)
                if len(self.known) > MAX_ENTRIES:
                    raise ValueError("jira_revision_view_limit")
        self.ids = {}
        for key, value in self.known.items():
            identity = self._id(key)
            if identity is not None:
                self.ids[identity] = value
            elif key.startswith(f"jira:{self.identity.cloud}:attachment:"):
                self.attached[number(key.split(":")[3])].add(key)
        # Keep the configured scope intact. Only this run uses the resolved IDs.
        self.project_ids: dict[int, str | None] = dict.fromkeys(self.scope.projects)
        if self.scope.project_keys:
            self.project_ids = browseable(
                self.client,
                self.scope,
                self.context.permissions,
                self.state,
                self.ids.values(),
            )
            self.state.projects = {
                p: reason for p, reason in self.state.projects.items() if p in self.project_ids
            }
        self.in_scope = set(self.project_ids)
        if listing and self.context.permissions == "sync":
            return
        # A project lost later must not stop the others. Until a content sync has read
        # everything once, one that Jira does not show can also be a wrong ID, unless a
        # published issue is bound to it: one pass over the bindings, which ends once
        # every one is found.
        wanted = set(self.project_ids)
        bound = set() if content and not self.state.full else wanted
        for value in self.ids.values() if bound != wanted else ():
            binding = IssueBinding.from_revision(value)
            if binding and binding.project in wanted:
                bound.add(binding.project)
                if len(bound) == len(wanted):
                    break
        self.bound = bound
        if not content or self.context.permissions == "fixed":
            for identity in self.project_ids:
                self._project(identity, known=identity in bound)
            if (
                self.scope.project_keys == ("*",)
                and self.context.permissions == "fixed"
                and not self.projects
            ):
                raise ValueError("jira_project_list_empty")

    def _root(self, identity):
        return f"jira:{self.identity.cloud}:issue:{identity}"

    def _id(self, key):
        prefix = f"jira:{self.identity.cloud}:issue:"
        if key.startswith(prefix):
            try:
                return number(key[len(prefix) :])
            except ValueError:
                return None
        return None

    def _project(self, identity, known=False, *, browse=False):
        try:
            project = self._read_projects(identity)[0]
        except ApiError as error:
            if not error.gone or not known:
                raise
            self.gone.add(identity)
            return None
        if project.archived:
            self.gone.add(identity)
            return None
        # Project search can omit projectTypeKey. Check the confirmed details too.
        if project.kind == "service_desk" and (
            self.context.permissions == "sync" or self.scope.project_keys == ("*",)
        ):
            self.skipped[identity] = "service"
        elif self.context.permissions == "sync":
            if project.kind not in ("software", "business"):
                raise ValueError("jira_sync_company_managed_only")
            if project.simplified:
                if identity not in self.teams and identity not in self.skipped:
                    if anonymous_browse(self.client, identity):
                        self.skipped[identity] = "public_browse"
                    else:
                        self.teams.add(identity)
            elif browse and identity not in self.schemes:
                scheme = browse_scheme(self.client, identity)
                self.schemes[identity] = scheme
                if any(h["type"] in ("anyone", "public") for h in scheme[1]):
                    self.skipped[identity] = "public_browse"
        if identity in self.skipped:
            self.gone.add(identity)
            self.projects.pop(identity, None)
            return None
        self.projects[identity] = project
        return project

    def _skipped(self):
        # A published binding can name a project outside the current JQL.
        # Reading it to revoke grants never brings it back into scope.
        projects = self.state.projects
        if self.context.permissions == "fixed":
            projects.clear()
            return None
        for project in self.in_scope:
            if project in self.skipped:
                projects[project] = self.skipped[project]
            elif project in self.gone:
                projects.pop(project, None)
            elif project in self.schemes or project in self.teams:
                projects[project] = ""
            elif project in self.projects:
                projects.setdefault(project, "")
        counts = Counter(projects.values())
        # Beyond the cursor limit keep the last complete counts as a floor.
        counts |= self.state.counts
        if counts.total() == counts[""]:
            if self.scope.projects:
                projects.clear()
            return None
        return {
            "team_managed": counts["team_managed"],
            "service": counts["service"],
            "public_browse": counts["public_browse"],
            "configuration_error": not counts[""],
        }

    def _read_project(self, identity):
        body = self.client.call(f"/project/{identity}")
        project = Project.parse(body, identity)
        if self.scope.project_keys and project.key != self.project_ids.get(identity):
            raise ValueError("jira_project_changed_during_read")
        return project, lead(body)

    def _read_projects(self, identity) -> tuple[Project, str | None]:
        """The project and its lead as the run first read them."""
        return self.read_projects.get(identity, lambda: self._read_project(identity))

    def _projects_held(self):
        """Read every project the run read again. When one moved since, the
        run forgets them all and the caller must not hand over what it
        built from them."""
        try:
            held = self.read_projects.held()
        except ApiError as error:
            if not error.gone:
                raise
            held = False
        if not held:
            self.read_projects.forget()
            self.projects.clear()
            self.gone.clear()
            self.skipped.clear()
            self.schemes.clear()
            self.teams.clear()
        return held

    def _confirm(self):
        """Before anything built in this run is handed over: the projects and
        the catalog answers it reused are unchanged."""
        if not self._projects_held():
            raise ValueError("jira_project_changed_during_read")
        if self.graph is not None:
            self.graph.confirm()

    def _restrictions_changed(self, identity, comments):
        """Whether the indexed text of the issue was read with other comment
        restrictions: it may show a comment to readers it is now hidden from."""
        revision = self.known.get(self._root(identity))
        if self.context.permissions == "fixed" or revision is None:
            return False
        binding = IssueBinding.from_revision(revision)
        if binding is None:
            return True
        if binding.visibility is None:
            return bool(binding.targets) or any(c.restricted for c in comments)
        return binding.visibility != visibility_signature(comments)

    def _readings(self, hints, lower, observed, expected):
        """Each issue of `hints` and its comments, read by the pool, in the order of `hints`."""

        def read(item):
            identity, hint = item
            project = number(hint["fields"]["project"]["id"]) if hint else None
            return identity, hint, *issues.canonical(self, identity, project)

        items = list(hints.items())
        for offset in range(0, len(items), READ_IDS):
            for identity, hint, issue, comments, files in self.pool.map(
                read, items[offset : offset + READ_IDS]
            ):
                # Rotation and policy reads can predate the search window. A missing
                # hint for an issue already read is the canonical recheck itself.
                current = issue or hint
                in_window = current and issues.moved(current, lower)
                if issue and in_window and (hint or identity not in observed):
                    expected.add(identity)
                else:
                    expected.discard(identity)
                if current:
                    observed[identity] = current["fields"]["updated"]
                else:
                    observed.pop(identity, None)
                yield identity, issue, comments, files

    def _change(self, issue, comments):
        identity = number(issue["id"])
        project = self.projects[number(issue["fields"]["project"]["id"])]
        targets: tuple[tuple, ...] = ()
        dynamic = False
        groups = ()
        changed = self._restrictions_changed(identity, comments)
        fits = True
        if self.context.permissions == "sync":
            targets, dynamic, groups = self._content_binding(issue, comments)
        rendered = (self.identity, project, issue, comments, self.context)
        accounts = ()
        if project.id in self.teams and targets:
            directory = self._graph().directory
            accounts = tuple(sorted(u for u in directory.accounts if directory.active(u)))
        try:
            try:
                revision, meta, sections = render.document(
                    *rendered, targets, dynamic, groups, accounts
                )
            except BindingRevisionLimit:
                # Too many audiences for one revision: nobody reads the restricted comments.
                revision, meta, sections = render.document(*rendered, (), dynamic, groups)
            # Keep unchanged legacy issues until their next edit. New revisions
            # track account changes even when names and timestamps stay the same.
            if (
                self.context.permissions == "sync"
                and self.known.get(self._root(identity)) != revision
            ):
                content, binding = revision.split(":", 1)
                revision = f"{digest([content, meta.connector_map])}:{binding}"
            change = Upsert(
                root_id=self._root(identity),
                # Use the separator as a transient marker. A binding can
                # already occupy every byte of the revision.
                source_revision=revision.replace(":", "!", 1) if changed else revision,
                # A first version handed over in this run is absent from
                # the writer's initial revision view.
                expected_prior_revision=(
                    self.known[self._root(identity)]
                    if changed and identity not in self.ids
                    else None
                ),
                metadata=meta,
                sections=sections,
                attributes=render.issue_attributes(issue),
                readers=self.context.readers if self.context.permissions == "fixed" else (),
            )
            encoded = ContentBatcher.encode(change)
        except (ADFError, ContractViolation, BindingRevisionLimit):
            fits = False
            binding = IssueBinding(
                project.id,
                render.number_level(issue["fields"]),
                dynamic,
                tuple(sorted({tuple(t[1:]) for t in targets})),
                groups,
                visibility_signature(comments) if self.context.permissions == "sync" else None,
            )
            bad = "bad:" + self._root(identity)
            try:
                revision = binding.revision(hashlib.sha256(bad.encode()).hexdigest())
            except BindingRevisionLimit:
                revision = IssueBinding(project.id).revision(
                    hashlib.sha256((bad + ":" + binding.suffix()).encode()).hexdigest()
                )
            meta = Metadata(
                source_uri=self.identity.site + "/browse/" + issue["key"], source_type="jira-issue"
            )
            sections = (Section(text="\0"),)
            change = Upsert(
                root_id=self._root(identity),
                source_revision=revision,
                metadata=meta,
                sections=sections,
                readers=self.context.readers if self.context.permissions == "fixed" else (),
            )
            encoded = ContentBatcher.encode(change)
        if encoded.rows.get_total_buffer_size() > self.context.limits.max_bytes:
            fits = False
            change = replace(
                change,
                source_revision=IssueBinding(project.id).revision(
                    hashlib.sha256(("envelope_bad:" + revision).encode()).hexdigest()
                ),
                sections=(Section(text="\0"),),
                metadata=Metadata(source_uri=self.identity.site, source_type="jira-issue"),
            )
            encoded = ContentBatcher.encode(change)
        if encoded.rows.get_total_buffer_size() > self.context.limits.max_bytes:
            raise ValueError("jira_batch_limit")
        if not fits and changed:
            # Quarantine would keep the indexed text, which no permission or
            # member read may go past while its restrictions are the old ones.
            return ContentBatcher.encode(
                Delete(
                    root_id=change.root_id,
                    source_revision="restrictions_changed",
                    # The writer does not know it for a text this run handed over first.
                    expected_prior_revision=self.known[change.root_id],
                )
            )
        return encoded

    def _without_text(self):
        return sum(reason == "without_text" for reason in self.file_skips.values())

    def _file_changes(self, readings):
        readers = self.context.readers if self.context.permissions == "fixed" else ()
        limits = self.context.limits
        for identity, (_, _, files) in readings.items():
            previous = self.attached.get(identity, set())
            current = set()
            for root, file in files.items():
                self.file_skips.pop(root, None)
                if file.size is None:
                    self.file_skips[root] = "unsupported_type"
                    continue
                if file.size > self.file_limit:
                    self.file_skips[root] = "too_large"
                    continue
                # Jira's permission feed sees published issues only. Both
                # feeds can identify an immutable upload before its first commit.
                revision = file.stamp(readers, limits)
                if not self.context.full and self.known.get(root) == revision:
                    current.add(root)
                    continue
                change = file.render(readers, limits)
                if change is None:
                    self.file_skips[root] = "without_text"
                    continue
                current.add(root)
                if change.sections[0].text != "\0":
                    change = replace(change, source_revision=revision)
                if self.context.permissions == "sync":
                    change = replace(change, permission_revision="fyrr:require-proof:v1")
                yield ContentBatcher.encode(change)
            for root in sorted(previous - current):
                yield ContentBatcher.encode(Delete(root_id=root, source_revision="out_of_scope"))
            if current or previous:
                self.attached[identity] = current

    @_pooled
    def content(self, cursor):
        self._open(cursor, content=True)
        state = self.state
        durable = cursor or Cursor(state.scope, pins=state.pins).encode()
        upper = self.client.now
        # An unfinished pass goes on behind the last issue it handed over.
        began, reached = (state.start, state.position) if state.position else (upper, 0)
        full = began if not state.full or began - state.full >= RESCAN else 0
        # Jira does not promise a new issue timestamp for every file change.
        lower = 0 if full or self.read_files else state.updated
        found = issues.candidates(self, lower, upper)
        if full and not reached:
            state.projects.clear()
            state.counts.clear()
        self.in_scope.update(state.projects)
        if self.context.permissions == "sync":
            # Projects without a match supply no text to confirm. Check their
            # metadata and Browse once at the end of a full read.
            matching = {_binding(h)[0] for h in found.values()} if full else self.in_scope
            for project in self.project_ids:
                if project in matching:
                    self._project(project, known=project in self.bound)
        # Handed over by an earlier run of this pass. One that is not published has returned since.
        passed = {identity for identity in found if identity <= reached and identity in self.ids}
        candidates = {identity: hint for identity, hint in found.items() if identity not in passed}
        turned = state.step or began - 900
        rotated = rotation(self.ids, state.marker, upper - turned)
        rechecked = [identity for identity in rotated if identity not in found]
        rechecked.extend(sorted(self.attached.keys() - found.keys() - set(rechecked)))
        parts = [sorted(candidates) + rechecked]
        # Permissions fail on a restricted comment that went silently after an earlier run
        # read its issue. What a stopped run leaves of these is the rotation's.
        again = [i for i in sorted(passed) if self._restrictions_changed(i, ())]
        if again:
            parts = [sorted(candidates), again, rechecked]
        last = max(candidates, default=0)
        observed: dict[int, str] = {}
        expected: set[int] = set()
        width = min(READ_IDS, self.context.limits.max_rows)
        batcher = ContentBatcher(self.context.limits, max_rows=width)
        handed, sent = time.monotonic(), None
        for sweep in range(3):
            for chunk in (
                part[n : n + width] for part in parts for n in range(0, len(part), width)
            ):
                hints = {identity: candidates.get(identity) for identity in chunk}
                readings = {}
                for _ in range(3):
                    for identity, issue, comments, files in self._readings(
                        hints, lower, observed, expected
                    ):
                        readings[identity] = (issue, comments, files)
                    catchup = issues.candidates(
                        self,
                        lower,
                        self.client.now,
                        extra="id in (" + ",".join(map(str, chunk)) + ")",
                    )
                    hints = {
                        identity: item
                        for identity, item in catchup.items()
                        if observed.get(identity) != item["fields"]["updated"]
                    }
                    hints.update((i, None) for i in chunk if i in expected and i not in catchup)
                    if not hints:
                        break
                else:
                    raise ValueError("jira_discovery_did_not_converge")
                changes = [
                    self._change(issue, comments)
                    if issue
                    else ContentBatcher.encode(
                        Delete(root_id=self._root(identity), source_revision="out_of_scope")
                    )
                    for identity, (issue, comments, _) in readings.items()
                    if issue
                    or self._root(identity) in self.known
                    or not (
                        candidates.get(identity)
                        and _binding(candidates[identity])[0] in self.skipped
                    )
                ]
                for encoded in chain(changes, self._file_changes(readings)):
                    change = encoded.change
                    if (
                        isinstance(change, Upsert)
                        and self.known.get(change.root_id) == change.source_revision
                    ):
                        continue
                    if batcher.full or not batcher.fits(encoded):
                        self._confirm()
                        yield ContentBatch(changes=batcher.take()[1], cursor=durable)
                    batcher.add(encoded)
                    # A later read of the run is compared with what is handed over now.
                    if isinstance(change, Delete):
                        self.known.pop(change.root_id, None)
                    elif change.sections[0].text != "\0":
                        self.known[change.root_id] = change.source_revision.replace("!", ":", 1)
                        if self.read_files and len(self.known) > MAX_ENTRIES:
                            raise ValueError("jira_revision_view_limit")
                due = False
                # What changes meanwhile is left to the next pass, with a place of its own.
                if not sweep:
                    due = time.monotonic() - handed >= CURSOR_SECONDS
                    if chunk[-1] in candidates and chunk[-1] < last:
                        state.start, state.position = began, max(reached, chunk[-1])
                    else:
                        # No issue read again may keep the pass from ending.
                        due = due or (len(parts) > 1 and chunk[-1] == last)
                        state.updated, state.start, state.position = began, 0, 0
                        state.full = full or state.full
                    if chunk[-1] in rechecked and chunk[-1] in rotated:
                        turn = rotated.index(chunk[-1]) + 1
                        state.marker = chunk[-1]
                        state.step = turned + (upper - turned) * turn // len(rotated)
                    durable = state.encode(self._skipped())
                if batcher or due:
                    self._confirm()
                    yield ContentBatch(changes=batcher.take()[1], cursor=durable)
                    handed, sent = time.monotonic(), durable
            catchup = issues.candidates(self, lower, self.client.now)
            candidates = {
                identity: item
                for identity, item in catchup.items()
                if observed.get(identity) != item["fields"]["updated"]
                and (identity not in passed or issues.moved(item, began))
            }
            candidates.update(dict.fromkeys(expected - catchup.keys()))
            if not candidates:
                break
            parts = [sorted(candidates)]
        else:
            raise ValueError("jira_discovery_did_not_converge")
        state.updated, state.start, state.position = upper, 0, 0
        state.full = full or state.full
        state.marker, state.step = rotated[-1] if rotated else 0, self.client.now
        # Unchanged issues were passed over on the cached reads too.
        self._confirm()
        if full and self.context.permissions == "sync":
            for project in self.project_ids:
                if project not in self.schemes and project not in self.gone:
                    self._project(project, known=project in self.bound, browse=True)
        end = state.encode(self._skipped())
        # A catch-up sweep may see a file twice.
        counts = Counter(self.file_skips.values())
        self._too_large = counts["too_large"]
        self._unsupported_type = counts["unsupported_type"]
        if end != sent:
            yield ContentBatch(changes=document_changes([]), cursor=end)

    @_pooled
    def listing(self, cursor):
        synced = self.context.permissions == "sync"
        self._open(cursor, listing=True)
        previous = None
        # What the pass before read for each issue, by the search hint it read it for.
        before: dict[int, tuple[tuple, tuple]] = {}
        roots = set()
        for _ in range(3):
            census = issues.candidates(self, upper=self.client.now)
            hints = {identity: _mark(hint) for identity, hint in census.items()}
            # Search can lag. An issue whose hint did not move since the pass
            # before read it is taken as it was only when a search reconciled
            # for its ID shows it unchanged too.
            same = [i for i, mark in hints.items() if i in before and before[i][0] == mark]
            unchanged = set()
            for offset in range(0, len(same), RECONCILE_IDS):
                ids = same[offset : offset + RECONCILE_IDS]
                query = issues.query(self, extra="id in (" + ",".join(map(str, ids)) + ")")
                for item in self.client.search(query, reconcile=ids):
                    identity = number(item["id"])
                    if identity in before and before[identity][0] == _mark(item):
                        unchanged.add(identity)
            bindings = {identity: before[identity][1] for identity in unchanged}
            found = [identity for identity in census if identity not in unchanged]
            projects = [number(census[identity]["fields"]["project"]["id"]) for identity in found]
            reads = self.pool.map(partial(issues.fetch, self), found, projects)
            for identity, issue in zip(found, reads, strict=True):
                if issue:
                    bindings[identity] = _binding(issue)
            # With sync, read project details after the first census, then confirm
            # them alongside Browse on the settled listing. This keeps the same
            # three requests per project and still sees a mid-census archive.
            if synced and previous is None:
                for project in self.project_ids:
                    self._project(project, known=True)
            bindings = {
                identity: binding
                for identity, binding in bindings.items()
                if self._project(binding[0], known=identity in self.ids)
            }
            # Independently check every missing acknowledged/pending root.
            missing = sorted(self.ids.keys() - bindings.keys())
            for identity, issue in zip(
                missing, self.pool.map(self._unlisted, missing), strict=True
            ):
                if issue:
                    bindings[identity] = _binding(issue)
            # A project that moved during the pass leaves nothing of it to reuse.
            if synced and bindings == previous:
                for project in sorted(self.projects):
                    self._project(project, browse=True)
            held = (synced and previous is None) or self._projects_held()
            if held and bindings == previous:
                roots = {
                    self._root(identity)
                    for identity, (project, _) in bindings.items()
                    if project not in self.skipped
                }
                break
            previous = bindings if held else None
            before = {i: (hints[i], b) for i, b in bindings.items() if i in hints} if held else {}
        else:
            raise ValueError("jira_listing_did_not_converge")
        if self.read_files:
            for identity, (project, _) in bindings.items():
                if self._root(identity) not in roots:
                    continue
                issue, _, files = issues.canonical(self, identity, project)
                if not issue or _binding(issue) != bindings[identity]:
                    raise ValueError("jira_listing_membership_unproven")
                roots.update(
                    root
                    for root, file in files.items()
                    if file.size is not None and file.size <= self.file_limit
                )
            self._confirm()
        self.in_scope.update(self.projects)
        self.in_scope.update(self.skipped)
        skipped = self._skipped()
        suffix = ":" + json.dumps({"skipped_projects": skipped}) if skipped else ""
        if self.state.pins:
            suffix = ":" + Cursor(self.state.scope, pins=self.state.pins).encode(skipped)
        yield from self.listing_batches(
            cursor,
            sorted(roots),
            lambda: self.context.next_revisions is not None,
            suffix=suffix,
        )

    def _unlisted(self, identity):
        """The issue that a search did not find, if it is in the source after all."""
        issue = issues.fetch(self, identity)
        if issue is None:
            return None
        with self.lock:
            if self._project(_binding(issue)[0], known=True) is None:
                return None
        query = issues.query(self, extra=f"id = {identity}")
        if list(self.client.search(query, reconcile=(identity,))):
            return issue
        # Enhanced search reconciles this specific ID, and a direct read
        # answers for an archived issue too; verify the canonical binding
        # did not change around the negative answer.
        if issues.fetch(self, identity) != issue:
            raise ValueError("jira_listing_membership_unproven")
        return None

    def _graph(self):
        if self.graph is None:
            self.graph = PolicyGraph(
                self.client,
                self.settings,
                Directory.read(self.client),
                lambda project: self._read_projects(project)[1],
            )
        return self.graph

    def _content_binding(self, issue, comments):
        graph = self._graph()
        project = number(issue["fields"]["project"]["id"])
        if project in self.teams:
            targets = []
            for comment in comments:
                if comment.restricted:
                    target = graph.team_target(project, comment.body["visibility"])
                    if target:
                        targets.append((comment.id, *target))
            return tuple(targets), False, ()
        graph.project(project, self.schemes[project])
        level = render.number_level(issue["fields"])
        holders = graph.rules[project] + graph.levels[project].get(level, [])
        dynamic = False
        groups: set[str] = set()
        for holder in holders:
            kind = holder["type"]
            if kind not in DYNAMIC:
                continue
            key = kind if kind in ("reporter", "assignee") else field_id(holder)
            body = issue["fields"].get(key)
            if body:
                dynamic = True
            if kind == "groupCF" and body:
                entries = body if isinstance(body, list) else [body]
                for entry in entries:
                    group = account_id(entry.get("groupId") if isinstance(entry, dict) else None)
                    graph.group(group)
                    groups.add(group)
        targets = []
        for comment in comments:
            if not comment.restricted:
                continue
            target = graph.target(project, comment.body["visibility"])
            if target:
                graph.audience(project, level, target)
                targets.append((comment.id, *target))
        return tuple(targets), dynamic, tuple(sorted(groups))

    def _access(self, cursor, members=False):
        self._open(cursor)
        self.read_files = self.scope.include_attachments and not members
        graph = self._graph()
        descriptors = {
            identity: IssueBinding.from_revision(revision)
            for identity, revision in self.ids.items()
        }
        projects, before_hash, holder_types = self._access_projects(graph, descriptors)
        upper = self.client.now
        full = not self.state.full or upper - self.state.full >= RESCAN
        since = self.state.updated
        lower = 0 if full or self.read_files else since
        if full:
            self.state.projects.clear()
            self.state.counts.clear()
        self.in_scope.update(self.state.projects)

        def due(identity, hint):
            # The groups of a published issue come from its binding, which content keeps.
            # Permissions read all: one that returned with an old `updated` has no reader yet.
            return not members or identity not in self.ids or issues.moved(hint, since)

        found = issues.candidates(self, lower, upper)
        self.in_scope.update(_binding(h)[0] for h in found.values())
        candidates = {
            identity: hint
            for identity, hint in found.items()
            if due(identity, hint) or _binding(hint)[0] not in projects
        }
        if not members:
            for identity in self.attached:
                candidates.setdefault(identity, None)
        if self.state.refresh_moves and not full:
            # More moves than the cursor could hold. Rebind the published
            # issues once, independently of the search window.
            for identity in self.ids:
                candidates.setdefault(identity, None)
        self.state.refresh_moves = False
        rotated = rotation(
            self.ids, self.state.marker, upper - self.state.step if self.state.step else 900
        )
        for identity in rotated:
            candidates.setdefault(identity, None)
        # A policy change must revoke direct users now, not on the next rotation.
        if self.state.policies != before_hash or self.state.holder_types != holder_types:
            self._access_revoked(graph, descriptors, projects, candidates, holder_types)
        # Recheck the destination until content binds a move to or from a team project.
        for identity, project in self.state.moves.items():
            previous = descriptors.get(identity)
            if project in self.teams or (previous and previous.project in self.teams):
                candidates.setdefault(identity, None)
        teams = {
            i: b
            for i, b in descriptors.items()
            if b and b.project in self.teams and (members or not full)
        }
        documents = self._access_documents(
            graph, candidates, lower, due, descriptors, teams, members
        )
        # A team comment's role change must not trigger company policy scans.
        self.state.policies = graph.membership_hash()
        if self.teams:
            self._team_documents(graph, teams, documents)
        skipped = self._skipped()
        if not members:
            # A full read has no previous permission cursor to rely on.
            # Account for every published issue, even outside the new JQL.
            all_skipped = full and skipped and skipped["configuration_error"]
            for identity, binding in descriptors.items():
                if (
                    all_skipped
                    or (full and identity not in documents)
                    or (binding and binding.project in self.gone)
                    or self.state.moves.get(identity) in self.gone
                ):
                    documents[identity] = self._revoked(identity)
                    self.state.moves.pop(identity, None)
        # A project that answers again after a 404 is not gone.
        if not self._projects_held() or self.gone & self.projects.keys():
            raise ValueError("jira_project_changed_during_read")
        groups = graph.finish()
        grants = self._access_grants(graph, projects)
        self.state.updated = upper
        if full:
            self.state.full = upper
        self.state.marker = rotated[-1] if rotated else 0
        self.state.step = self.client.now
        self.state.holder_types = (
            graph.holder_type_hash() if self.scope.project_keys else holder_types
        )
        self.end = self.state.encode(skipped)
        return (
            tuple(documents.values()),
            tuple(grants),
            groups,
            graph.directory.users(self.settings),
        )

    def _access_projects(self, graph, descriptors):
        """The projects of the scope and of what is published, with their policies
        and the audiences of the published bindings in `graph`; the ones gone are
        noted."""
        bound = {b.project for b in descriptors.values() if b}
        self.state.moves = {i: p for i, p in self.state.moves.items() if i in descriptors}
        bound.update(self.state.moves.values())
        projects = self.project_ids.keys() | bound
        if self.scope.jql:
            # Also check a destination which content has not bound yet.
            projects.update(p for p, reason in self.state.projects.items() if not reason)
        else:
            self.gone.update(projects - self.project_ids.keys())
        # Compare policies over the projects of the previous run. A new project
        # alone must not trigger the policy-change scan of every indexed issue.
        added = set()
        if self.scope.project_keys and self.state.projects:
            added = self.in_scope - self.state.projects.keys()
        self._load_policies(graph, projects - added, bound, descriptors)
        before_hash, holder_types = graph.membership_hash(), graph.holder_type_hash()
        if added:
            self._load_policies(graph, added, bound, descriptors)
        return projects, before_hash, holder_types

    def _load_policies(self, graph, projects, bound, descriptors):
        for project in sorted(projects):
            if project in self.gone:
                continue
            current = self._project(
                project, known=project in bound or project in self.state.projects, browse=True
            )
            if current is None or current.simplified:
                continue
            graph.project(project, self.schemes[project])
            graph.audience(project)
        for binding in descriptors.values():
            if not binding or binding.project not in projects or binding.project not in graph.rules:
                continue
            for group in binding.groups:
                graph.group(group)
            graph.audience(binding.project, binding.level)
            for target in binding.targets:
                graph.audience(binding.project, binding.level, target)

    def _access_revoked(self, graph, descriptors, projects, candidates, holder_types):
        """Adds to `candidates` every issue a changed policy may revoke a reader
        of: a policy change must revoke direct users now, not on the next rotation."""
        for project in sorted(projects - self.gone - self.teams):
            if self.state.holder_types != holder_types:
                candidates.update(issues.candidates(self, extra=f"project = {project}"))
                continue
            levels = set(graph.levels[project]) | {
                b.level
                for b in descriptors.values()
                if b and b.project == project and b.level is not None
            }
            for level in levels:
                candidates.update(
                    issues.candidates(self, extra=f"project = {project} AND level = {level}")
                )
            # Previously dynamic bindings also need a record when their holder disappears.
            old = [
                identity
                for identity, b in descriptors.items()
                if b and b.project == project and b.dynamic and b.level is None
            ]
            for offset in range(0, len(old), 100):
                values = old[offset : offset + 100]
                candidates.update(
                    issues.candidates(
                        self,
                        extra="project = "
                        + str(project)
                        + " AND id in ("
                        + ",".join(map(str, values))
                        + ")",
                    )
                )
            terms = []
            for holder in graph.rules[project]:
                kind = holder["type"]
                if kind in ("reporter", "assignee"):
                    terms.append(kind + " IS NOT EMPTY")
                elif kind in ("userCF", "groupCF"):
                    value = field_id(holder)
                    terms.append("cf[" + value[12:] + "] IS NOT EMPTY")
            if terms:
                candidates.update(
                    issues.candidates(
                        self,
                        extra=f"project = {project} AND level IS EMPTY AND ("
                        + " OR ".join(terms)
                        + ")",
                    )
                )

    def _revoked(self, identity):
        return DocumentPermission(
            root_id=self._root(identity),
            permission_revision=digest(["gone"]),
            readers=(),
            containers=(),
        )

    def _team_documents(self, graph, teams, documents):
        # A permission answer has no parent IDs. Reconcile each issue with its
        # project and scope before pairing the two independent Browse answers.
        ids = sorted(teams)
        for start in range(0, len(ids), RECONCILE_IDS):
            chunk = ids[start : start + RECONCILE_IDS]
            query = issues.query(self, extra="id in (" + ",".join(map(str, chunk)) + ")")
            parents = {
                number(item["id"]): _binding(item)[0]
                for item in self.client.search(query, reconcile=chunk)
            }
            for identity in chunk:
                if parents.get(identity) != teams[identity].project:
                    del teams[identity]
                    documents[identity] = self._revoked(identity)
        for identity, tokens in team_readers(graph, self.teams, teams).items():
            readers = tuple(sorted(tokens))
            documents[identity] = DocumentPermission(
                root_id=self._root(identity),
                permission_revision=digest(readers),
                readers=readers,
                containers=(),
            )

    def _access_documents(self, graph, candidates, lower, due, descriptors, teams, members):
        """The permissions of the issues of `candidates`, each read canonically,
        and of those changed meanwhile, until a read finds none changed."""
        observed: dict[int, str] = {}
        expected: set[int] = set()
        documents = {}
        for _ in range(3):
            for identity, issue, comments, files in self._readings(
                candidates, lower, observed, expected
            ):
                self.state.moves.pop(identity, None)
                teams.pop(identity, None)
                if issue:
                    if self._restrictions_changed(identity, comments):
                        if self.read_files:
                            documents[identity] = self._revoked(identity)
                            continue
                        raise ValueError("jira_published_visibility_stale")
                    if files or identity in self.proven:
                        self.proven[identity] = {
                            root: file.stamp((), self.context.limits)
                            for root, file in files.items()
                            if file.size is not None and file.size <= self.file_limit
                        }
                    targets, dynamic, _groups = self._content_binding(issue, comments)
                    project = number(issue["fields"]["project"]["id"])
                    # Content may still name the previous project when permissions
                    # follow a move. Its new readers belong to the destination.
                    binding = descriptors.get(identity)
                    if (
                        identity in descriptors
                        and (not binding or binding.project != project)
                        and (
                            not members
                            or project in self.teams
                            or (binding and binding.project in self.teams)
                        )
                    ):
                        self.state.moves[identity] = project
                    if project in self.teams:
                        teams[identity] = IssueBinding(
                            project, targets=tuple(sorted({t[1:] for t in targets}))
                        )
                        documents.pop(identity, None)
                        continue
                    level = render.number_level(issue["fields"])
                    graph.audience(project, level)
                    tokens = {policy_token(self.identity.cloud, project, level)}
                    tokens.update(
                        policy_token(self.identity.cloud, project, level, tuple(t[1:]))
                        for t in targets
                    )
                    tokens.update(
                        "usr:" + user_id(self.identity.cloud, u) for u in graph.issue_readers(issue)
                    )
                    containers: tuple[str, ...] = ()
                    if level is None and not dynamic:
                        tokens.discard(policy_token(self.identity.cloud, project))
                        containers = (container(self.identity.cloud, project),)
                    readers = tuple(sorted(tokens))
                    revision = digest([project, level, readers, containers])
                    documents[identity] = DocumentPermission(
                        root_id=self._root(identity),
                        permission_revision=revision,
                        readers=readers,
                        containers=containers,
                    )
                else:
                    documents[identity] = self._revoked(identity)
            catchup = issues.candidates(self, lower, self.client.now)
            late = {
                identity: item
                for identity, item in catchup.items()
                if observed.get(identity) != item["fields"]["updated"]
                and (identity in observed or due(identity, item))
            }
            late.update(dict.fromkeys(expected - catchup.keys()))
            if not late:
                break
            candidates = late
        else:
            raise ValueError("jira_permission_discovery_did_not_converge")
        return documents

    def _access_grants(self, graph, projects):
        """The grant of each project: its policy, or nobody once it is gone."""
        grants = []
        for project in sorted(projects | set(graph.rules) | self.teams):
            readers = (
                ()
                if project in self.gone or project in self.teams
                else (policy_token(self.identity.cloud, project),)
            )
            grants.append(
                ContainerGrant(
                    container_id=container(self.identity.cloud, project),
                    container_kind="jira_project",
                    permission_revision=digest(readers),
                    readers=readers,
                )
            )
        return grants

    @_pooled
    def permissions(self, cursor):
        if self.context.permissions == "fixed":
            return
        documents, grants, _, _ = self._access(cursor)
        files = []
        for parent in documents:
            identity = self._id(parent.root_id)
            proven = self.proven.get(identity, {})
            for root in sorted(self.attached.get(identity, set()) | proven.keys()):
                if root in proven and (parent.readers or parent.containers):
                    proof = f"fyrr:proof:v1:{proven[root]}:{parent.permission_revision}"
                    files.append(replace(parent, root_id=root, permission_revision=proof))
                else:
                    files.append(replace(self._revoked(identity), root_id=root))
        safe, end = cursor or Cursor(self.state.scope, pins=self.state.pins).encode(), self.end

        def part(entries, number, last):
            return PermissionBatch(
                documents=[e for e in entries if isinstance(e, DocumentPermission)],
                container_grants=[e for e in entries if isinstance(e, ContainerGrant)],
                cursor=end if last else safe,
            )

        # Whole documents and grants, within the writer's rows and the
        # negotiated header size, all cut before the first part is handed off.
        try:
            batches = list(
                self.split_batches(
                    SyncKind.PERMISSIONS, cursor, [*documents, *files, *grants], part
                )
            )
        except ContractViolation as error:
            raise ValueError("jira_snapshot_envelope_limit") from error
        yield from batches

    @_pooled
    def members(self, cursor):
        if self.context.permissions == "fixed":
            return
        _, _, groups, users = self._access(cursor, members=True)
        snapshot = digest([self.end, [g.__dict__ for g in groups], [u.__dict__ for u in users]])
        start, end = cursor or self.end, self.end

        def part(entries, number, last):
            return PrincipalBatch(
                snapshot_id=snapshot,
                part=number,
                last=last,
                users=[entry for entry in entries if isinstance(entry, SourceUser)],
                groups=[entry for entry in entries if isinstance(entry, SourceGroup)],
                cursor=end if last else start,
            )

        # Whole users and groups, within the writer's rows and the negotiated
        # header size, all cut and measured before the first part is handed off.
        try:
            batches = list(self.split_batches(SyncKind.MEMBERS, cursor, [*users, *groups], part))
        except ContractViolation as error:
            raise ValueError("jira_snapshot_envelope_limit") from error
        yield from batches
