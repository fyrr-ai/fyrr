"""Stable numeric project identity and authoritative per-container scope loss."""

from dataclasses import dataclass

from .client import number
from .feeds import IssueBinding


@dataclass(frozen=True)
class Project:
    id: int
    key: str
    name: str
    archived: bool
    kind: str
    simplified: bool

    @classmethod
    def parse(cls, body, identity):
        if not isinstance(body, dict) or number(body.get("id")) != identity:
            raise ValueError("jira_project_identity_mismatch")
        if (
            not all(
                isinstance(body.get(key), str) and body[key] and len(body[key].encode()) <= 256
                for key in ("key", "projectTypeKey")
            )
            or not isinstance(body.get("name"), str)
            or not isinstance(body.get("archived", False), bool)
            or not isinstance(body.get("simplified", False), bool)
        ):
            raise ValueError("jira_project_invalid")
        return cls(
            identity,
            body["key"],
            body["name"],
            body.get("archived", False),
            body["projectTypeKey"],
            body.get("simplified", False) or body.get("style") == "next-gen",
        )


def _catalog(client):
    """Live projects by key. Duplicate rows can hide a missing project across pages."""
    rows = client.snapshot(
        "/project/search", "values", params={"action": "browse", "status": "live"}
    )
    keys = set()
    live = {}
    service = set()
    seen = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("jira_project_invalid")
        identity = number(row.get("id"))
        key = row.get("key")
        if (
            not isinstance(key, str)
            or not key
            or len(key.encode()) > 256
            or key in keys
            or identity in seen
            or not isinstance(row.get("archived", False), bool)
            or not isinstance(row.get("deleted", False), bool)
        ):
            raise ValueError("jira_project_invalid")
        seen.add(identity)
        keys.add(key)
        if row.get("archived") or row.get("deleted"):
            continue
        live[key] = identity
        if row.get("projectTypeKey") == "service_desk":
            service.add(identity)
    if not live:
        raise ValueError("jira_project_list_empty")
    return live, service


def browseable(client, scope, permissions, state, revisions):
    live, service = _catalog(client)
    all_projects = scope.project_keys == ("*",)
    pins = state.pins
    # Each feed has its own cursor. Before its first listing or permissions
    # read, a published issue can also prove which ID a named key selected.
    names = scope.exclude if all_projects else scope.project_keys
    if not all_projects and not pins:
        positions = {key: i for i, key in enumerate(names, 1)}
        for revision in revisions:
            binding = IssueBinding.from_revision(revision)
            if binding and binding.project_key in positions:
                index = positions[binding.project_key]
                if pins.setdefault(index, binding.project) != binding.project:
                    raise ValueError("jira_project_key_unknown")
    live_ids = set(live.values())
    for index, key in enumerate(names, 1):
        previous = pins.get(index)
        current = live.get(key)
        if current is None:
            if previous is None or previous in live_ids:
                raise ValueError("jira_project_key_unknown")
        elif previous is not None and current != previous:
            raise ValueError("jira_project_key_unknown")
        else:
            pins[index] = current
    # Confirm loss with a second complete catalog before removing a project.
    missing = bool((state.projects.keys() | set(pins.values())) - live_ids)
    if all_projects and not state.projects and not missing:
        missing = any(
            (binding := IssueBinding.from_revision(value)) and binding.project not in live_ids
            for value in revisions
        )
    if missing and _catalog(client) != (live, service):
        raise ValueError("jira_project_changed_during_read")

    if not all_projects:
        return {live[key]: key for key in names if key in live}
    excluded = set(scope.exclude)
    projects = {
        identity: key
        for key, identity in live.items()
        if key not in excluded and (permissions == "sync" or identity not in service)
    }
    if not projects:
        raise ValueError("jira_project_list_empty")
    return projects


def lead(body):
    """The account ID of the project's lead; None when Jira names none."""
    value = body.get("lead")
    return value.get("accountId") if isinstance(value, dict) else None
