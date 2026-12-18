"""Browse/security/section policy algebra, flattened into stable audience groups."""

import hashlib
import json
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit

from .._http import MAX_ENTRIES
from ..connector import SourceGroup
from ..consistency import ConfirmedFacts
from .client import ApiError, Client, number
from .config import Settings
from .members import Directory, account_id, user_id
from .projects import Project

DYNAMIC = {"reporter", "assignee", "userCF", "groupCF"}


def field_id(holder):
    value = holder.get("value") or holder.get("parameter")
    if isinstance(value, str) and value.isdigit():
        value = "customfield_" + value
    if not isinstance(value, str) or not re.fullmatch(r"customfield_\d+", value):
        raise ValueError("jira_custom_field_holder_invalid")
    return value


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def container(cloud, project):
    return f"jira:{cloud}:project:{project}"


def policy_id(cloud, project, level=None, target=None):
    suffix = digest([target]) if target else "none"
    return f"atlassian.net:{cloud}:policy:{project}:{level or 'none'}:{suffix}"


def policy_token(cloud, project, level=None, target=None):
    return "grp:" + policy_id(cloud, project, level, target)


@dataclass
class PolicyGraph:
    client: Client
    settings: Settings
    directory: Directory
    #: The lead of a project, as the run read the project.
    lead: Callable[[int], str | None] = lambda _project: None
    rules: dict = field(default_factory=dict)
    levels: dict = field(default_factory=dict)
    static: dict = field(default_factory=dict)
    level_static: dict = field(default_factory=dict)
    groups: dict = field(default_factory=dict)
    roles: dict = field(default_factory=dict)
    associations: dict = field(default_factory=dict)
    audiences: dict = field(default_factory=dict)
    #: Catalog answers read once per run; `confirm` reads each again.
    lookups: ConfirmedFacts = field(
        default_factory=lambda: ConfirmedFacts(error="jira_policy_catalog_changed")
    )
    edges: int = 0

    def _read(self, key):
        kind, *arguments = key
        if kind == "applications":
            return _applications(self.client.call("/applicationrole"))
        if kind == "groups":
            return self.client.snapshot("/group/bulk", "values", params=dict(arguments))
        return self.client.call(f"/project/{arguments[0]}/role")

    def _lookup(self, *key):
        return self.lookups.get(key, lambda: self._read(key))

    def confirm(self):
        """Read each catalog answer the run reused again: one that moved
        since fails the run, so nothing built on the old answer is handed over."""
        self.lookups.confirm()

    def group(self, identity):
        identity = account_id(identity)
        if identity not in self.groups:
            items = self.client.snapshot(
                "/group/member",
                "values",
                params={"groupId": identity, "includeInactiveUsers": "true"},
            )
            seen = set()
            for item in items:
                user = account_id(item.get("accountId"))
                if user in seen:
                    raise ValueError("jira_group_members_changed")
                seen.add(user)
                if user not in self.directory.accounts:
                    raise ValueError("jira_group_directory_incomplete")
            self.edges += len(seen)
            if self.edges > MAX_ENTRIES:
                raise ValueError("jira_permission_edge_limit")
            self.groups[identity] = {u for u in seen if self.directory.active(u)}
        return self.groups[identity]

    def resolve_group(self, value, name=False):
        if name:
            if (
                not isinstance(value, str)
                or not value
                or len(value.encode()) > 256
                or any(ord(c) < 32 for c in value)
            ):
                raise ValueError("jira_group_name_invalid")
            identity = value
        else:
            identity = account_id(value)
        items = self._lookup("groups", ("groupName" if name else "groupId", identity))
        matching = [
            item
            for item in items
            if (item.get("name") == value if name else item.get("groupId") == identity)
        ]
        if len(matching) != 1:
            raise ValueError("jira_group_identity_unproven")
        return account_id(matching[0].get("groupId"))

    def role(self, project, identity):
        identity = number(identity)
        key = (project, identity)
        if key not in self.roles:
            body = self.client.call(f"/project/{project}/role/{identity}")
            if number(body.get("id")) != identity or not isinstance(body.get("actors"), list):
                raise ValueError("jira_role_identity_mismatch")
            self.edges += len(body["actors"])
            if self.edges > MAX_ENTRIES:
                raise ValueError("jira_permission_edge_limit")
            members = set()
            for actor in body["actors"]:
                if actor.get("type") == "atlassian-user-role-actor":
                    user = account_id(actor.get("actorUser", {}).get("accountId"))
                    if user not in self.directory.accounts:
                        raise ValueError("jira_role_directory_incomplete")
                    if self.directory.active(user):
                        members.add(user)
                elif actor.get("type") == "atlassian-group-role-actor":
                    group = actor.get("actorGroup", {})
                    identity_group = group.get("groupId")
                    if not identity_group:
                        identity_group = self.resolve_group(group.get("name"), True)
                    members.update(self.group(identity_group))
                else:
                    raise ValueError("jira_role_actor_unknown")
            self.roles[key] = members
        return self.roles[key]

    def logged_in(self, application=None):
        roles = self._lookup("applications")
        if application and application not in roles:
            raise ValueError("jira_application_identity_unproven")
        values = set()
        for groups in roles.values() if not application else [roles[application]]:
            if groups is None:
                raise ValueError("jira_application_groups_unproven")
            for group in sorted(groups):
                values.update(self.group(group))
        if application is None:
            self.audiences["atlassian.net:" + self.settings.cloud_id + ":licensed"] = set(values)
        return values

    def holders(self, project, holders, issue=None):
        if not isinstance(holders, list) or len(holders) > MAX_ENTRIES:
            raise ValueError("jira_holders_invalid")
        values = set()
        for holder in holders:
            if not isinstance(holder, dict) or not isinstance(holder.get("type"), str):
                raise ValueError("jira_holder_invalid")
            kind = holder["type"]
            parameter = holder.get("value") or holder.get("parameter")
            if kind == "user":
                user = account_id(parameter)
                if self.directory.active(user):
                    values.add(user)
            elif kind == "group":
                identity = holder.get("value") or self.resolve_group(holder.get("parameter"), True)
                values.update(self.group(identity))
            elif kind == "projectRole":
                values.update(self.role(project, parameter))
            elif kind == "projectLead":
                lead = self.lead(project)
                if lead and self.directory.active(lead):
                    values.add(lead)
            elif kind == "applicationRole":
                if parameter in ("", None):
                    values.update(self.logged_in())
                else:
                    values.update(self.logged_in(parameter))
            elif kind in ("anyone", "public"):
                if issue is None and holders is self.rules.get(project):
                    raise ValueError("jira_public_browse_refused")
            elif kind in DYNAMIC:
                if issue is None:
                    continue
                fields = issue["fields"]
                if kind in ("reporter", "assignee"):
                    body = fields.get(kind)
                    entries = [body] if body else []
                else:
                    body = fields.get(field_id(holder))
                    entries = body if isinstance(body, list) else [body] if body else []
                for item in entries:
                    if not isinstance(item, dict):
                        raise ValueError("jira_dynamic_holder_invalid")
                    if kind == "groupCF":
                        values.update(self.group(item.get("groupId")))
                    else:
                        user = account_id(item.get("accountId"))
                        if self.directory.active(user):
                            values.add(user)
            # Unsupported legitimate holder kinds contribute nobody.
        return values

    def project(self, project):
        if project in self.rules:
            return
        scheme = self.client.call(
            f"/project/{project}/permissionscheme", params={"expand": "permissions"}
        )
        security_id, raw_levels = _security_scheme(self.client, project)
        scheme_id = number(scheme.get("id"))
        grants = scheme.get("permissions")
        if not isinstance(grants, list):
            raise ValueError("jira_policy_catalog_invalid")
        rules = [g["holder"] for g in grants if g.get("permission") == "BROWSE_PROJECTS"]
        self.rules[project] = rules
        self.static[project] = self.holders(project, rules)
        levels: dict[int, list[dict[str, Any]]] = {
            number(item.get("id")): [] for item in raw_levels
        }
        # scheme and level filters are inclusive, not an intersection: query one scheme.
        items = (
            self.client.snapshot(
                "/issuesecurityschemes/level/member",
                "values",
                params={"schemeId": security_id, "expand": "holder"},
            )
            if levels
            else []
        )
        for item in items:
            if number(item.get("issueSecuritySchemeId")) != security_id:
                raise ValueError("jira_security_scheme_mismatch")
            level = number(item.get("issueSecurityLevelId"))
            if level not in levels:
                raise ValueError("jira_security_level_mismatch")
            levels[level].append(item["holder"])
        self.levels[project] = levels
        for level, holders in levels.items():
            self.level_static[(project, level)] = self.holders(project, holders)
        self.associations[project] = (scheme_id, security_id)

    def target(self, project, visibility):
        if not isinstance(visibility, dict):
            return None
        kind = visibility.get("type")
        identity = visibility.get("identifier")
        if kind == "group":
            return (
                "group",
                self.resolve_group(identity)
                if identity
                else self.resolve_group(visibility.get("value"), True),
            )
        if kind == "role":
            if identity:
                return ("role", str(number(identity)))
            catalog = self._lookup("roles", project)
            url = catalog.get(visibility.get("value")) if isinstance(catalog, dict) else None
            path = urlsplit(url or "").path
            match = re.fullmatch(r"/rest/api/3/project/" + str(project) + r"/role/(\d+)", path)
            if not match:
                raise ValueError("jira_role_identity_unproven")
            return ("role", str(number(match.group(1))))
        return None

    def audience(self, project, level=None, target=None):
        key = policy_id(self.settings.cloud_id, project, level, target)
        if key in self.audiences:
            return self.audiences[key]
        self.project(project)
        values = set(self.static[project])
        if level is not None:
            values.intersection_update(self.level_static.get((project, level), set()))
        if target:
            kind, identity = target
            values.intersection_update(
                self.group(identity) if kind == "group" else self.role(project, identity)
            )
        self.audiences[key] = values
        return values

    def issue_readers(self, issue):
        project = number(issue["fields"]["project"]["id"])
        self.project(project)
        browse = self.holders(project, self.rules[project], issue)
        security = issue["fields"].get("security")
        level = number(security["id"]) if security else None
        if level is not None:
            browse.intersection_update(
                self.holders(project, self.levels[project].get(level, []), issue)
            )
        static = self.audience(project, level)
        return browse - static

    def holder_type_hash(self):
        # Custom-field selectors are part of the dynamic holder's definition.
        # One constant-size hash avoids trusting content descriptors on changes.
        def types(holders):
            return sorted(
                {
                    (h["type"], field_id(h) if h["type"] in ("userCF", "groupCF") else "")
                    for h in holders
                    if h["type"] in DYNAMIC
                }
            )

        return digest(
            [
                sorted((p, types(holders)) for p, holders in self.rules.items()),
                sorted(
                    (p, level, types(holders))
                    for p, levels in self.levels.items()
                    for level, holders in levels.items()
                ),
            ]
        )

    def membership_hash(self):
        return digest(
            [
                sorted((p, sorted(v)) for p, v in self.static.items()),
                sorted((str(k), sorted(v)) for k, v in self.level_static.items()),
                sorted((str(k), sorted(v)) for k, v in self.groups.items()),
                sorted((str(k), sorted(v)) for k, v in self.roles.items()),
                self.rules,
                self.levels,
            ]
        )

    def finish(self):
        for project, (scheme, security) in self.associations.items():
            fresh_scheme = self.client.call(
                f"/project/{project}/permissionscheme", params={"expand": "permissions"}
            )
            fresh_security_id, fresh_levels = _security_scheme(self.client, project)
            if (
                number(fresh_scheme.get("id")) != scheme
                or fresh_security_id != security
                or [
                    g["holder"]
                    for g in fresh_scheme.get("permissions", [])
                    if g.get("permission") == "BROWSE_PROJECTS"
                ]
                != self.rules[project]
                or {number(i.get("id")) for i in fresh_levels} != set(self.levels[project])
            ):
                raise ValueError("jira_policy_association_changed")
        self.confirm()
        # A subject in more groups than `identity.max_tokens_per_user` allows
        # is refused by the reader alone; no limit is applied here.
        groups = []
        edges = 0
        for identity, values in sorted(self.audiences.items()):
            if len(values) > 16384:
                raise ValueError("jira_policy_member_limit")
            edges += len(values)
            if edges > MAX_ENTRIES:
                raise ValueError("jira_policy_edge_limit")
            groups.append(
                SourceGroup(
                    id=identity,
                    members=tuple(
                        "usr:" + user_id(self.settings.cloud_id, u) for u in sorted(values)
                    ),
                )
            )
        return tuple(groups)


def _security_scheme(client: Client, project: int) -> tuple[int | None, list[dict[str, Any]]]:
    """Read a project's issue security scheme, returning `(None, [])` when none is assigned."""
    try:
        body = client.call(f"/project/{project}/issuesecuritylevelscheme")
    except ApiError as error:
        if error.gone:
            # 404 can also mean the project was deleted or became inaccessible;
            # re-read it so access loss fails closed instead of masking it.
            if Project.parse(client.call(f"/project/{project}"), project).archived:
                raise ValueError("jira_policy_association_changed") from None
            return None, []
        raise
    if not isinstance(body, dict):
        raise ValueError("jira_policy_catalog_invalid")
    raw_id = body.get("id")
    raw_levels = body.get("levels")
    if raw_id is None:
        if raw_levels is None or raw_levels == []:
            return None, []
        raise ValueError("jira_policy_catalog_invalid")
    security_id = number(raw_id)
    if not isinstance(raw_levels, list) or not all(isinstance(item, dict) for item in raw_levels):
        raise ValueError("jira_policy_catalog_invalid")
    return security_id, raw_levels


def _applications(answer):
    """Each application role's key and the IDs of its default groups, the way
    `logged_in` uses them: None for a role whose groups Jira does not list.
    Seat counts and the order of roles and groups are left out, so they
    never read as a change."""
    if not isinstance(answer, list) or not all(isinstance(app, dict) for app in answer):
        raise ValueError("jira_application_roles_invalid")
    roles: dict[str | None, frozenset | None] = {}
    for app in answer:
        key = app.get("key") if isinstance(app.get("key"), str) else None
        groups = app.get("groupDetails")
        ids = None
        if isinstance(groups, list) and all(
            isinstance(group, dict) and isinstance(group.get("groupId"), str) for group in groups
        ):
            ids = frozenset(group["groupId"] for group in groups)
        if key in roles:
            known = roles[key]
            ids = None if known is None or ids is None else known | ids
        roles[key] = ids
    return roles
