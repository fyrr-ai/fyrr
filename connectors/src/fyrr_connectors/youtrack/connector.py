"""Reported YouTrack issues with unrestricted visibility in one project."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from urllib.parse import quote

from .._delegated import DelegatedSnapshot
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import DATABASE_ID, Scope, Settings

_FIELDS = "id,idReadable,summary,description,updated,project(id,name),isDraft,visibility"
_TOP = 100


def _issue(item, origin: str, project_id: str) -> Document | None:
    project = item.get("project")
    if not isinstance(project, dict) or project.get("id") != project_id:
        raise ValueError("youtrack_project_mismatch")
    visibility = item.get("visibility")
    if item.get("isDraft") is True or (
        isinstance(visibility, dict) and visibility.get("$type") == "LimitedVisibility"
    ):
        return None
    if item.get("isDraft") is not False or visibility != {"$type": "UnlimitedVisibility"}:
        raise ValueError("youtrack_visibility_invalid")

    match item:
        case {
            "idReadable": str(key),
            "summary": (str() | None) as summary,
            "description": (str() | None) as description,
            "updated": updated,
            "project": {"name": str(name)},
        }:
            if not re.fullmatch(r"[\w.-]+-[0-9]+", key) or not name.strip():
                raise ValueError("youtrack_issue_invalid")
        case _:
            raise ValueError("youtrack_issue_invalid")
    if type(updated) is not int or updated < 0:
        raise ValueError("youtrack_timestamp_invalid")
    try:
        stamp = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=updated)
    except OverflowError:
        raise ValueError("youtrack_timestamp_invalid") from None
    return Document(
        root_id=f"youtrack:issue:{item['id']}",
        source_type="youtrack-issue",
        source_uri=f"{origin}/issue/{quote(key)}",
        title=f"{key} {summary}" if summary else key,
        text=description or "",
        project=name,
        updated_at=stamp,
    )


class YouTrack(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        project = self.context.scope.project_id
        settings = self.context.settings
        seen: set[str] = set()
        headers = {
            "Authorization": f"Bearer {settings.token.reveal()}",
            "Accept": "application/json",
        }
        with client(settings.api_endpoint, headers) as api:
            while True:
                data = api.get(
                    f"/api/admin/projects/{project}/issues",
                    params={"fields": _FIELDS, "$top": _TOP, "$skip": len(seen)},
                )
                issues = entries(data, ValueError("youtrack_page_invalid"))
                if not issues:
                    return
                if len(issues) > _TOP:
                    raise ValueError("youtrack_page_invalid")
                if len(seen) + len(issues) > MAX_ENTRIES:
                    raise ValueError("document_limit")
                # Count even restricted issues. A short page can have a successor.
                for item in issues:
                    issue_id = item.get("id")
                    if not isinstance(issue_id, str) or not re.fullmatch(DATABASE_ID, issue_id):
                        raise ValueError("youtrack_issue_invalid")
                    if issue_id in seen:
                        raise ValueError("youtrack_page_invalid")
                    seen.add(issue_id)
                    if doc := _issue(item, api.origin, project):
                        yield doc
