"""Reading the issues of a Jira source: one issue, checked against its scope and
read twice around its comments, and the enhanced-search queries that find them."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from .attachments import files
from .client import ApiError, number
from .comments import Comment
from .feeds import stamp

if TYPE_CHECKING:
    from .connector import Jira


def fetch(connector: Jira, identity, queued_project=None):
    try:
        issue = connector.client.call(f"/issue/{identity}")
    except ApiError as error:
        if not error.gone or (identity not in connector.ids and identity not in connector.attached):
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
    if not connector.scope.matches(issue, connector.project_ids):
        return None
    if connector.scope.jql:
        matches = list(
            connector.client.search(
                query(connector, extra=f"id = {identity}"), reconcile=(identity,)
            )
        )
        if not matches:
            # A negative enhanced-search answer must surround a stable canonical read.
            try:
                after = connector.client.call(f"/issue/{identity}")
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
    return issue


def canonical(connector: Jira, identity, queued_project=None):
    if queued_project is None and identity in connector.attached:
        before = connector._unlisted(identity)
    else:
        before = fetch(connector, identity, queued_project)
    if before is None:
        return None, (), {}
    # Several issues are read at once: one of the readers reads their project.
    project = number(before["fields"]["project"]["id"])
    with connector.lock:
        connector.in_scope.add(project)
        if connector._project(project, known=identity in connector.ids, browse=True) is None:
            return None, (), {}
    comments = Comment.read(connector.client, identity, connector.scope)
    after = fetch(connector, identity, project)
    if after != before:
        raise ValueError("jira_issue_changed_during_read")
    attached = files(connector, after, comments) if connector.read_files else {}
    return after, tuple(c for c in comments if not c.omitted), attached


def _since(lower):
    """The start of a search for what changed since `lower`: whole minutes that
    overlap the previous pass."""
    return max(0, lower - 120) // 60 * 60


def moved(hint, lower):
    """Whether a search for the changes since `lower` finds the issue of `hint`."""
    return stamp(hint["fields"]["updated"]) >= _since(lower)


def query(connector: Jira, lower=0, upper=None, extra=""):
    query = "(" + connector.scope.query(connector.project_ids) + ")"
    if connector.scope.issue_types:
        query += " AND issuetype in (" + ",".join(map(str, connector.scope.issue_types)) + ")"
    if connector.scope.labels:
        query += " AND labels in (" + ",".join(json.dumps(v) for v in connector.scope.labels) + ")"
    # Milliseconds since the epoch: Jira reads a quoted date in the account's time zone.
    if lower:
        query += f" AND updated >= {_since(lower) * 1000}"
    if upper is not None:
        query += f" AND updated <= {(upper + 60) // 60 * 60000}"
    if extra:
        query += " AND " + extra
    return query


def candidates(connector: Jira, lower=0, upper=None, extra=""):
    if not connector.scope.jql and not connector.project_ids:
        return {}
    return {
        number(item["id"]): item
        for item in connector.client.search(query(connector, lower, upper, extra))
    }
