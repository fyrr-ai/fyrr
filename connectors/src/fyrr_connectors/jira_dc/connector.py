"""Jira Data Center issue search using a fixed project selector."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime

from .._delegated import DelegatedSnapshot
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings

_PAGE_FIELDS = {
    "expand",
    "names",
    "schema",
    "startAt",
    "maxResults",
    "total",
    "issues",
    "warningMessages",
    "errorMessages",
    "errors",
}


def _valid_id(value) -> bool:
    return (
        isinstance(value, str)
        and re.fullmatch(r"[1-9][0-9]{0,18}", value) is not None
        and int(value) < 2**63
    )


def _created_after(item, began: str) -> bool:
    try:
        created = datetime.fromisoformat(item["fields"]["created"])
        # The header has whole seconds: the first total can count an issue
        # created later in that second.
        return created >= parsedate_to_datetime(began) + timedelta(seconds=1)
    except (TypeError, KeyError, ValueError, OverflowError):
        return False


def _document(item, site: str, project: str) -> Document | None:
    try:
        fields = item["fields"]
        if fields["project"]["id"] != project:
            raise ValueError
        # Never index an issue that shows a level, even if the query let it through.
        security = fields.get("security")
        if security is not None:
            if not isinstance(security, dict) or not _valid_id(security.get("id")):
                raise ValueError
            return None
        # A project can hide the description, and Jira then leaves the field out.
        title, body = fields["summary"], fields.get("description")
        key, status = item["key"], fields["status"]["name"]
        updated = datetime.fromisoformat(fields["updated"])
        if (
            not re.fullmatch(r"[A-Z][A-Z0-9_]*-[1-9][0-9]*", key)
            or not isinstance(title, str)
            or not title.strip()
            or not isinstance(body, str | None)
            or not isinstance(status, str)
            or not status.strip()
            or updated.tzinfo is None
        ):
            raise ValueError
        # A profile's UTC offset must not change the document revision.
        updated = updated.astimezone(UTC)
    except (TypeError, KeyError, ValueError, OverflowError):
        raise ValueError("jira_dc_issue_invalid") from None
    return Document(
        f"jira-dc:issue:{item['id']}",
        "jira-dc-issue",
        f"{site}/browse/{key}",
        f"{key} {title}",
        body or "",
        project=project,
        status=status,
        updated_at=updated,
    )


class JiraDC(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        project = str(self.context.scope.project_id)
        params = {
            # Jira omits "security" both without a level and when the field is hidden.
            # The order is by creation, since a new project key changes the issue keys.
            "jql": f"project = {project} AND level is EMPTY ORDER BY created ASC, key ASC",
            "fields": "summary,description,project,status,created,updated,security",
            # 50 new issues and the last one of the page before.
            "maxResults": 51,
        }
        seen: set[str] = set()
        first = total = 0
        began, last = "", None
        error = ValueError("jira_dc_search_invalid")
        headers = {
            "Authorization": f"Bearer {settings.api_token.reveal()}",
            "Accept": "application/json",
        }
        with client(settings.api_endpoint, headers) as api:
            site = api.origin + settings.context_path
            while True:
                start = max(0, len(seen) - 1)
                data, response_headers = api.get_with_headers(
                    settings.context_path + "/rest/api/2/search",
                    params={**params, "startAt": start},
                )
                if not isinstance(data, dict) or data.keys() - _PAGE_FIELDS:
                    raise error
                issues = entries(data.get("issues"), error)
                size, limit = data.get("total"), data.get("maxResults")
                if (
                    not isinstance(data.get("names"), dict | None)
                    or not isinstance(data.get("schema"), dict | None)
                    or type(data.get("startAt")) is not int
                    or data["startAt"] != start
                    or type(limit) is not int
                    or not 1 <= limit <= 51
                    or type(size) is not int
                    or size < 0
                    or size < total
                    or len(issues) != min(limit, size - start)
                    or data.get("warningMessages") not in (None, [])
                    or data.get("errorMessages", []) != []
                    or data.get("errors", {}) != {}
                ):
                    raise error
                if size > MAX_ENTRIES:
                    raise ValueError("document_limit")
                if last is None:
                    first, began = size, response_headers.get("Date", "")
                total = size
                # One issue that leaves the result and one that joins it keep the total, but
                # can hide a third one. They also move the last issue read, unless the third
                # one gets in front of it at the same time.
                if last and (issues.pop(0) != last or not issues):
                    raise error
                for item in issues:
                    identity = item.get("id")
                    if not _valid_id(identity) or identity in seen:
                        raise error
                    # New issues join at the end. Older ones that make the total grow come from
                    # an index that Jira is still filling, and more can be missing.
                    if len(seen) >= first and not _created_after(item, began):
                        raise error
                    seen.add(identity)
                    if doc := _document(item, site, project):
                        yield doc
                if len(seen) == total:
                    return
                last = issues[-1]
