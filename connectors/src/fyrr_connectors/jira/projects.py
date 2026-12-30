"""Stable numeric project identity and authoritative per-container scope loss."""

from dataclasses import dataclass

from .client import number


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
            body.get("simplified", False),
        )


def browseable(client, scope, permissions, *, known):
    """Live projects by key. Duplicate rows can hide a missing project across pages."""
    rows = client.snapshot(
        "/project/search", "values", params={"action": "browse", "status": "live"}
    )
    projects = {}
    keys = set()
    live = False
    all_projects = scope.project_keys == ("*",)
    wanted = set(scope.project_keys)
    excluded = set(scope.exclude)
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
        live = True
        if all_projects:
            if key in excluded or (
                permissions == "fixed" and row.get("projectTypeKey") == "service_desk"
            ):
                continue
        elif key not in wanted:
            continue
        projects[identity] = key
    if not live:
        raise ValueError("jira_project_list_empty")
    if not known and (excluded - keys or (not all_projects and len(projects) != len(wanted))):
        raise ValueError("jira_project_key_unknown")
    return projects


def lead(body):
    """The account ID of the project's lead; None when Jira names none."""
    value = body.get("lead")
    return value.get("accountId") if isinstance(value, dict) else None
