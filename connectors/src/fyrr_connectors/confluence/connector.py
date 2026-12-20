"""Current Confluence Cloud pages, through the scoped-token gateway."""

import json
import re
from collections.abc import Iterator
from datetime import datetime
from urllib.parse import parse_qs

from .. import _http
from .._snapshot import Document, Grant, SyncedSnapshot
from .._snapshot_http import client
from ..jira import adf
from ..jira.members import user_id
from .config import Scope, Settings

_PARAMS = {"status": "current", "body-format": "atlas_doc_format", "limit": "25"}


def _cursor(links, headers, path) -> str | None:
    # Only the cursor crosses the response boundary. Rebuild the scoped request locally.
    targets = [links["next"]] if "next" in links else []
    if "Link" in headers:
        # Gateways include rel="base" even on the last page. A malformed
        # next link must never turn a partial scan into a complete one.
        seen = set()
        for part in re.split(r",\s*(?=<)", headers["Link"]):
            match = re.fullmatch(
                r'<([^<>\s]+)>;\s*rel=(?:"(next|prev|base)"|(next|prev|base))', part.strip()
            )
            if not match:
                raise ValueError("confluence_link_invalid")
            target, quoted, plain = match.groups()
            rel = quoted or plain
            if rel in seen or (rel == "base" and target != links["base"]):
                raise ValueError("confluence_link_invalid")
            seen.add(rel)
            if rel == "next":
                targets.append(target)
    cursor = None
    for target in targets:
        if (
            not isinstance(target, str)
            or not target.startswith(path + "?")
            or re.search(r"#|%(?![\da-fA-F]{2})", target)
        ):
            raise ValueError("confluence_link_invalid")
        try:
            query = parse_qs(
                target.split("?", 1)[1],
                keep_blank_values=True,
                strict_parsing=True,
                errors="strict",
                max_num_fields=16,
            )
        except ValueError:
            raise ValueError("confluence_link_invalid") from None
        values = query.get("cursor", [])
        if (
            len(values) != 1
            or not re.fullmatch(r"[!-~]{1,4096}", values[0])
            or any(query.get(k, [v]) != [v] for k, v in _PARAMS.items())
            or (cursor is not None and cursor != values[0])
        ):
            raise ValueError("confluence_link_invalid")
        cursor = values[0]
    return cursor


def _document(page, settings, space) -> Document:
    if page.get("spaceId") != str(space) or page.get("status") != "current":
        raise ValueError("confluence_page_out_of_scope")
    try:
        page_id = page["id"]
        title = page["title"]
        updated = datetime.fromisoformat(page["version"]["createdAt"])
        body = json.loads(page["body"]["atlas_doc_format"]["value"])
        if (
            not re.fullmatch(r"[1-9][0-9]{0,18}", page_id)
            or not isinstance(title, str)
            or not title.strip()
            or updated.tzinfo is None
            or not isinstance(body, dict)
            or not isinstance(body.get("content"), list)
        ):
            raise ValueError
        text = adf.text(body)
    except (KeyError, TypeError, ValueError, RecursionError):
        raise ValueError("confluence_page_invalid") from None
    return Document(
        f"confluence:{settings.cloud_id}:page:{page_id}",
        "confluence-page",
        f"{settings.site_url}/wiki/pages/viewpage.action?pageId={page_id}",
        title,
        text,
        project=str(space),
        status="current",
        updated_at=updated,
    )


class PermissionCheckLimit(ValueError):
    """The eligible pages and accounts require more checks than a pass allows."""


class Confluence(SyncedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _client(self):
        settings = self.context.settings
        return client(
            settings.api_endpoint, {"Authorization": f"Bearer {settings.api_token.reveal()}"}
        )

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        with self._client() as api:
            for space in self.context.scope.spaces:
                path = f"/wiki/api/v2/spaces/{space}/pages"
                params = _PARAMS.copy()
                seen: set[str] = set()
                while True:
                    data, response_headers = api.get_with_headers(
                        f"/ex/confluence/{settings.cloud_id}{path}", params=params
                    )
                    links = data.get("_links") if isinstance(data, dict) else None
                    if (
                        not isinstance(links, dict)
                        or links.get("base") != settings.site_url + "/wiki"
                    ):
                        raise ValueError("confluence_site_mismatch")
                    cursor = _cursor(links, response_headers, path)
                    if cursor in seen:
                        raise ValueError("confluence_cursor_repeated")
                    pages = _http.entries(
                        data.get("results"), ValueError("confluence_pages_invalid")
                    )
                    if (
                        "error" in data
                        or data.get("errors", []) != []
                        or len(pages) > int(_PARAMS["limit"])
                    ):
                        raise ValueError("confluence_pages_invalid")
                    for page in pages:
                        yield _document(page, settings, space)
                    if cursor is None:
                        break
                    seen.add(cursor)
                    params["cursor"] = cursor

    def access(self) -> dict[str, Grant]:
        settings = self.context.settings
        accounts = sorted(self.context.scope.account_ids)
        if not accounts:
            return {}
        # Do not spend permission checks on versions the writer cannot serve.
        eligible = {
            root: revision
            for root, revision in self._access_revisions().items()
            if self._known.get(root) == revision
        }
        if len(eligible) * len(accounts) > _http.MAX_PAGES:
            raise PermissionCheckLimit("confluence_permission_limit")
        result = {}
        with self._client() as api:
            for root, revision in eligible.items():
                page = root.rsplit(":", 1)[1]
                path = f"/ex/confluence/{settings.cloud_id}/wiki/rest/api/content/{page}"
                readers = []
                for account in accounts:
                    # An allowlist alone never grants access. Ask about effective
                    # read permission, including restrictions inherited from ancestors.
                    check = api.post_read(
                        path + "/permission/check",
                        json={
                            "subject": {"type": "user", "identifier": account},
                            "operation": "read",
                        },
                    )
                    if (
                        not isinstance(check, dict)
                        or "error" in check
                        or type(check.get("hasPermission")) is not bool
                        or (check["hasPermission"] and check.get("errors", []) != [])
                    ):
                        raise ValueError("confluence_permission_invalid")
                    if check["hasPermission"]:
                        readers.append("usr:" + user_id(settings.cloud_id, account))
                result[root] = Grant(revision, tuple(readers))
        return result
