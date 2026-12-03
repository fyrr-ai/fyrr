"""Four independent Jira feeds; safe progress comes after acknowledged batches."""

import hashlib
import json
from dataclasses import replace
from datetime import UTC, datetime

from .._http import MAX_ENTRIES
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
from . import render
from .adf import ADFError
from .auth import Identity
from .client import ApiError, Client, number
from .comments import Comment, visibility_signature
from .config import Scope, Settings
from .feeds import Cursor, IssueBinding, fingerprint, rotation, stamp
from .members import Directory, account_id, user_id
from .permissions import DYNAMIC, PolicyGraph, container, digest, field_id, policy_token
from .projects import Project, lead

#: Issue IDs one search reconciles (`reconcileIssues` takes at most 50).
RECONCILE_IDS = 50


def _dynamic(holders):
    """Whether `holders` grant per issue: a reporter, assignee or picker field."""
    return any(holder.get("type") in DYNAMIC for holder in holders)


def _mark(hint):
    """What a search answer says of an issue that its binding depends on."""
    fields = hint["fields"]
    return fields["updated"], number(fields["project"]["id"]), render.number_level(fields)


class Jira(Connector[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _open(self, cursor=None):
        self.settings, self.scope = self.context.settings, self.context.scope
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
        self.state = Cursor.decode(cursor, key)
        self.client = Client(self.settings)
        self.identity = Identity.read(self.client, self.settings)
        self.known: dict[str, str] = {}
        #: Each project as the run read it, archived ones too, with its lead; read once.
        self.read_projects = ConfirmedFacts(error="jira_project_changed_during_read")
        self.projects = {}
        self.gone = set()
        self.graph = None
        if self.context.next_revisions:
            while page := self.context.next_revisions():
                self.known.update(page)
                if len(self.known) > MAX_ENTRIES:
                    raise ValueError("jira_revision_view_limit")
        self.ids = {
            self._id(key): value for key, value in self.known.items() if self._id(key) is not None
        }
        for identity in self.scope.projects:
            self._project(
                identity,
                known=any(
                    (b := IssueBinding.from_revision(v)) and b.project == identity
                    for v in self.ids.values()
                ),
            )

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

    def _project(self, identity, known=False):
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
        if self.context.permissions == "sync" and (
            project.simplified or project.kind not in ("software", "business")
        ):
            raise ValueError("jira_sync_company_managed_only")
        self.projects[identity] = project
        return project

    def _read_project(self, identity):
        body = self.client.call(f"/project/{identity}")
        return Project.parse(body, identity), lead(body)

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
        return held

    def _confirm(self):
        """Before anything built in this run is handed over: the projects and
        the catalog answers it reused are unchanged."""
        if not self._projects_held():
            raise ValueError("jira_project_changed_during_read")
        if self.graph is not None:
            self.graph.confirm()

    def _fetch(self, identity, queued_project=None):
        try:
            issue = self.client.call(f"/issue/{identity}")
        except ApiError as error:
            if not error.gone or identity not in self.ids:
                raise
            return None
        if (
            not isinstance(issue, dict)
            or number(issue.get("id")) != identity
            or not isinstance(issue.get("fields"), dict)
        ):
            raise ValueError("jira_issue_identity_mismatch")
        project_id = number(issue["fields"].get("project", {}).get("id"))
        if queued_project is not None and project_id != queued_project:
            raise ValueError("jira_issue_project_changed")
        if (
            not isinstance(issue.get("key"), str)
            or not issue["key"]
            or len(issue["key"].encode()) > 256
        ):
            raise ValueError("jira_issue_key_invalid")
        if not self.scope.matches(issue):
            return None
        if self.scope.jql:
            matches = list(
                self.client.search(self._query(extra=f"id = {identity}"), reconcile=(identity,))
            )
            if not matches:
                # A negative enhanced-search answer must surround a stable canonical read.
                try:
                    after = self.client.call(f"/issue/{identity}")
                except ApiError as error:
                    if error.gone:
                        return None
                    raise
                if after != issue:
                    raise ValueError("jira_scope_changed_during_read")
                return None
            if (
                len(matches) != 1
                or number(matches[0]["id"]) != identity
                or number(matches[0]["fields"]["project"]["id"]) != project_id
                or matches[0]["fields"]["updated"] != issue["fields"]["updated"]
            ):
                raise ValueError("jira_scope_membership_unproven")
        project = self._project(project_id, known=identity in self.ids)
        if project is None:
            return None
        return issue

    def _canonical(self, identity, queued_project=None):
        before = self._fetch(identity, queued_project)
        if before is None:
            return None, ()
        comments = Comment.read(self.client, identity, self.scope.skip_comment_authors)
        after = self._fetch(identity, number(before["fields"]["project"]["id"]))
        if after != before:
            raise ValueError("jira_issue_changed_during_read")
        return after, comments

    def _query(self, lower=0, upper=None, extra=""):
        query = "(" + self.scope.query() + ")"
        if self.scope.issue_types:
            query += " AND issuetype in (" + ",".join(map(str, self.scope.issue_types)) + ")"
        if self.scope.labels:
            query += " AND labels in (" + ",".join(json.dumps(v) for v in self.scope.labels) + ")"
        # Explicit UTC literals; overlap accounts for Jira JQL minute precision.
        if lower:
            query += (
                ' AND updated >= "'
                + datetime.fromtimestamp(max(0, lower - 120), UTC).strftime("%Y-%m-%d %H:%M")
                + '"'
            )
        if upper is not None:
            query += (
                ' AND updated <= "'
                + datetime.fromtimestamp(upper + 60, UTC).strftime("%Y-%m-%d %H:%M")
                + '"'
            )
        if extra:
            query += " AND " + extra
        return query

    def _candidates(self, lower=0, upper=None, extra=""):
        return {
            number(item["id"]): item
            for item in self.client.search(self._query(lower, upper, extra))
        }

    def _change(self, issue, comments):
        identity = number(issue["id"])
        project = self.projects[number(issue["fields"]["project"]["id"])]
        targets: tuple[tuple, ...] = ()
        dynamic = False
        groups = ()
        if self.context.permissions == "sync":
            targets, dynamic, groups = self._content_binding(issue, comments)
        try:
            revision, meta, sections = render.document(
                self.identity, project, issue, comments, self.context, targets, dynamic, groups
            )
            change = Upsert(
                root_id=self._root(identity),
                source_revision=revision,
                metadata=meta,
                sections=sections,
                attributes=("jira.key=" + issue["key"],),
                readers=self.context.readers if self.context.permissions == "fixed" else (),
            )
            encoded = ContentBatcher.encode(change)
        except (ADFError, ContractViolation):
            revision = IssueBinding(
                project.id,
                render.number_level(issue["fields"]),
                dynamic,
                tuple(sorted({tuple(t[1:]) for t in targets})),
                groups,
                visibility_signature(comments) if self.context.permissions == "sync" else None,
            ).revision(hashlib.sha256(("bad:" + self._root(identity)).encode()).hexdigest())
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
        return encoded

    def content(self, cursor):
        self._open(cursor)
        durable = cursor or Cursor(self.state.scope).encode()
        upper = self.client.now
        rotated, marker, complete = rotation(
            self.ids, self.state.marker, upper - self.state.step if self.state.step else 900
        )
        full = not self.state.full or upper - self.state.full >= 43200
        lower = 0 if full else self.state.updated
        candidates = self._candidates(lower, upper)
        if full:
            candidates = self._rescanned(candidates)
        for identity in rotated:
            candidates.setdefault(identity, None)
        observed = {}
        width = min(100, self.context.limits.max_rows)
        batcher = ContentBatcher(self.context.limits, max_rows=width)
        for _ in range(3):
            identities = sorted(candidates)
            for offset in range(0, len(identities), width):
                chunk = identities[offset : offset + width]
                hints = {identity: candidates[identity] for identity in chunk}
                readings = {}
                for _ in range(3):
                    for identity, hint in hints.items():
                        issue, comments = self._canonical(
                            identity, number(hint["fields"]["project"]["id"]) if hint else None
                        )
                        readings[identity] = (issue, comments)
                        if issue or hint:
                            updated = (issue or hint)["fields"]["updated"]
                            stamp(updated)
                            observed[identity] = updated
                    catchup = self._candidates(
                        lower,
                        self.client.now,
                        extra="id in (" + ",".join(map(str, chunk)) + ")",
                    )
                    hints = {
                        identity: item
                        for identity, item in catchup.items()
                        if observed.get(identity) != item["fields"]["updated"]
                    }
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
                    for identity, (issue, comments) in readings.items()
                ]
                for encoded in changes:
                    change = encoded.change
                    if (
                        isinstance(change, Upsert)
                        and self.known.get(change.root_id) == change.source_revision
                    ):
                        continue
                    if not batcher.fits(encoded):
                        self._confirm()
                        yield ContentBatch(changes=batcher.take()[1], cursor=durable)
                    batcher.add(encoded)
                if batcher:
                    self._confirm()
                    yield ContentBatch(changes=batcher.take()[1], cursor=durable)
            catchup = self._candidates(lower, self.client.now)
            if full:
                catchup = self._rescanned(catchup)
            candidates = {
                identity: item
                for identity, item in catchup.items()
                if observed.get(identity) != item["fields"]["updated"]
            }
            if not candidates:
                break
        else:
            raise ValueError("jira_discovery_did_not_converge")
        if full:
            self.state.full = upper
        self.state.updated = upper
        self.state.marker = marker
        self.state.step = self.client.now
        if complete:
            self.state.start = self.client.now
        elif not self.state.start:
            self.state.start = upper
        # Unchanged issues were passed over on the cached reads too.
        self._confirm()
        yield ContentBatch(changes=document_changes([]), cursor=self.state.encode())

    def listing(self, cursor):
        self._open()
        previous = None
        # What the pass before read for each issue, by the search hint it read it for.
        before: dict[int, tuple[tuple, tuple]] = {}
        roots = set()
        for _ in range(3):
            census = self._candidates(upper=self.client.now)
            bindings = {}
            hints = {identity: _mark(hint) for identity, hint in census.items()}
            # Search can lag. An issue whose hint did not move since the pass
            # before read it is taken as it was only when a search reconciled
            # for its ID shows it unchanged too.
            same = [i for i, mark in hints.items() if i in before and before[i][0] == mark]
            unchanged = set()
            for offset in range(0, len(same), RECONCILE_IDS):
                ids = same[offset : offset + RECONCILE_IDS]
                query = self._query(extra="id in (" + ",".join(map(str, ids)) + ")")
                for item in self.client.search(query, reconcile=ids):
                    identity = number(item["id"])
                    if identity in before and before[identity][0] == _mark(item):
                        unchanged.add(identity)
            for identity, hint in census.items():
                if identity in unchanged:
                    bindings[identity] = before[identity][1]
                    continue
                issue = self._fetch(identity, number(hint["fields"]["project"]["id"]))
                if issue:
                    bindings[identity] = (
                        number(issue["fields"]["project"]["id"]),
                        render.number_level(issue["fields"]),
                    )
            # Independently check every missing acknowledged/pending root.
            for identity in self.ids.keys() - bindings.keys():
                issue = self._fetch(identity)
                if issue:
                    match = list(
                        self.client.search(
                            self._query(extra=f"id = {identity}"), reconcile=(identity,)
                        )
                    )
                    if match:
                        bindings[identity] = (
                            number(issue["fields"]["project"]["id"]),
                            render.number_level(issue["fields"]),
                        )
                    # Enhanced search reconciles this specific ID, and a direct read
                    # answers for an archived issue too; verify the canonical binding
                    # did not change around the negative answer.
                    elif self._fetch(identity) != issue:
                        raise ValueError("jira_listing_membership_unproven")
            # A project that moved during the pass leaves nothing of it to reuse.
            held = self._projects_held()
            if held and bindings == previous:
                roots = {self._root(identity) for identity in bindings}
                break
            previous = bindings if held else None
            before = {i: (hints[i], b) for i, b in bindings.items() if i in hints} if held else {}
        else:
            raise ValueError("jira_listing_did_not_converge")
        yield from self.listing_batches(
            cursor, sorted(roots), lambda: self.context.next_revisions is not None
        )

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
        graph.project(project)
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

    def _bound(self, identity, hint):
        """Whether the search places the issue where its published binding
        does: the same project and security level."""
        revision = self.ids.get(identity)
        binding = IssueBinding.from_revision(revision) if revision else None
        return binding is not None and (binding.project, binding.level) == (
            number(hint["fields"]["project"]["id"]),
            render.number_level(hint["fields"]),
        )

    def _rescanned(self, candidates):
        """What a content rescan reads: a known issue whose hint predates the
        window of the last pass and places it where its published binding
        does is left to the rotation, which reads every known issue within
        12 hours. The window starts at the minute the incremental search
        starts at."""
        if not self.state.updated:
            return candidates
        window = (self.state.updated - 120) // 60 * 60
        return {
            identity: hint
            for identity, hint in candidates.items()
            if stamp(hint["fields"]["updated"]) >= window or not self._bound(identity, hint)
        }

    def _warm(self, cursor):
        """The policy graph with the audiences of every project and every
        published binding, and those bindings and projects."""
        self._open(cursor)
        graph = self._graph()
        descriptors = {
            identity: IssueBinding.from_revision(revision)
            for identity, revision in self.ids.items()
        }
        projects = set(self.scope.projects) | {b.project for b in descriptors.values() if b}
        if self.scope.projects:
            self.gone.update(projects - set(self.scope.projects))
        for project in sorted(projects):
            if project in self.gone:
                continue
            current = self._project(
                project, known=any(b and b.project == project for b in descriptors.values())
            )
            if current is None:
                continue
            graph.project(project)
            graph.audience(project)
        for binding in descriptors.values():
            if not binding or binding.project in self.gone:
                continue
            for group in binding.groups:
                graph.group(group)
            graph.audience(binding.project, binding.level)
            for target in binding.targets:
                graph.audience(binding.project, binding.level, target)
        return graph, descriptors, projects

    def _access(self, cursor, members=False):
        """The permissions of every candidate issue, or with `members` only
        the check that no published visibility is stale: members publishes
        the groups of the projects and published bindings, and must not
        widen one while a published copy is out of date."""
        graph, descriptors, projects = self._warm(cursor)
        before_hash = graph.membership_hash()
        holder_types = graph.holder_type_hash()
        upper = self.client.now
        lower = 0 if not self.state.full or upper - self.state.full >= 43200 else self.state.updated
        # The permission side has no view of the binding its last grant
        # applied, so its rescan reads every issue.
        candidates = self._candidates(lower, upper)
        rotated, marker, complete = rotation(
            self.ids, self.state.marker, upper - self.state.step if self.state.step else 900
        )
        for identity in rotated:
            candidates.setdefault(identity, None)
        # A policy change must revoke direct users now, not on the next rotation.
        if self.state.policies != before_hash or self.state.holder_types != holder_types:
            for project in sorted(projects - self.gone):
                graph.project(project)
                if self.state.holder_types != holder_types:
                    candidates.update(self._candidates(extra=f"project = {project}"))
                    continue
                levels = set(graph.levels[project]) | {
                    b.level
                    for b in descriptors.values()
                    if b and b.project == project and b.level is not None
                }
                for level in levels:
                    found = self._candidates(extra=f"project = {project} AND level = {level}")
                    if (
                        members
                        or _dynamic(graph.rules[project])
                        or _dynamic(graph.levels[project].get(level, []))
                    ):
                        candidates.update(found)
                        continue
                    # Static holders only: an issue's readers are policy
                    # groups, which the members read rewrites. Read again an
                    # issue the search places elsewhere than its binding.
                    candidates.update(
                        {i: hint for i, hint in found.items() if not self._bound(i, hint)}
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
                        self._candidates(
                            extra="project = "
                            + str(project)
                            + " AND id in ("
                            + ",".join(map(str, values))
                            + ")"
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
                        self._candidates(
                            extra=f"project = {project} AND level IS EMPTY AND ("
                            + " OR ".join(terms)
                            + ")"
                        )
                    )
        observed = {}
        documents = {}
        for _ in range(3):
            for identity, hint in candidates.items():
                issue, comments = self._canonical(
                    identity, number(hint["fields"]["project"]["id"]) if hint else None
                )
                if issue:
                    binding = descriptors.get(identity)
                    if identity in self.ids and (
                        binding is None
                        or (
                            binding.visibility is not None
                            and binding.visibility != visibility_signature(comments)
                        )
                        or (
                            binding.visibility is None
                            and (binding.targets or any(c.restricted for c in comments))
                        )
                    ):
                        raise ValueError("jira_published_visibility_stale")
                    if members:
                        stamp(issue["fields"]["updated"])
                        observed[identity] = issue["fields"]["updated"]
                        continue
                    targets, dynamic, groups = self._content_binding(issue, comments)
                    project = number(issue["fields"]["project"]["id"])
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
                    stamp(issue["fields"]["updated"])
                    observed[identity] = issue["fields"]["updated"]
                else:
                    documents[identity] = DocumentPermission(
                        root_id=self._root(identity),
                        permission_revision=digest(["gone"]),
                        readers=(),
                        containers=(),
                    )
                    if hint:
                        stamp(hint["fields"]["updated"])
                        observed[identity] = hint["fields"]["updated"]
            catchup = self._candidates(lower, self.client.now)
            late = {
                identity: item
                for identity, item in catchup.items()
                if identity not in observed or observed[identity] != item["fields"]["updated"]
            }
            if not late:
                break
            candidates = late
        else:
            raise ValueError("jira_permission_discovery_did_not_converge")
        for identity, binding in descriptors.items():
            if binding and binding.project in self.gone:
                documents[identity] = DocumentPermission(
                    root_id=self._root(identity),
                    permission_revision=digest(["gone"]),
                    readers=(),
                    containers=(),
                )
        if not self._projects_held():
            raise ValueError("jira_project_changed_during_read")
        groups = graph.finish()
        grants = []
        for project in sorted(projects | set(graph.rules)):
            readers = () if project in self.gone else (policy_token(self.identity.cloud, project),)
            grants.append(
                ContainerGrant(
                    container_id=container(self.identity.cloud, project),
                    container_kind="jira_project",
                    permission_revision=digest(readers),
                    readers=readers,
                )
            )
        self.state.updated = upper
        if lower == 0:
            self.state.full = upper
        self.state.marker = marker
        self.state.step = self.client.now
        if complete or not self.state.start:
            self.state.start = self.client.now
        self.state.policies = graph.membership_hash()
        self.state.holder_types = holder_types
        return (
            tuple(documents.values()),
            tuple(grants),
            groups,
            graph.directory.users(self.settings),
        )

    def permissions(self, cursor):
        if self.context.permissions == "fixed":
            return
        documents, grants, _, _ = self._access(cursor)
        safe, end = cursor or Cursor(self.state.scope).encode(), self.state.encode()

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
                self.split_batches(SyncKind.PERMISSIONS, cursor, [*documents, *grants], part)
            )
        except ContractViolation as error:
            raise ValueError("jira_snapshot_envelope_limit") from error
        yield from batches

    def members(self, cursor):
        if self.context.permissions == "fixed":
            return
        # The audiences of every project and published binding. A comment
        # target or level no published issue carries yet gets its members on
        # the members read after content publishes it.
        _, _, groups, users = self._access(cursor, members=True)
        snapshot = digest(
            [self.state.encode(), [g.__dict__ for g in groups], [u.__dict__ for u in users]]
        )
        start, end = cursor or self.state.encode(), self.state.encode()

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
