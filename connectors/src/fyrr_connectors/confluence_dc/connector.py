"""Rendered current pages in a Confluence Data Center space."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime
from urllib.parse import parse_qs

from .._delegated import DelegatedSnapshot
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
from ._html import text
from .config import Scope, Settings


def _document(page, site: str, space: str) -> Document:
    try:
        identity, title = page["id"], page["title"]
        rendered = page["body"]["view"]
        updated = datetime.fromisoformat(page["version"]["when"])
        if (
            page["space"]["key"] != space
            or page["type"] != "page"
            or page["status"] != "current"
            or not re.fullmatch(r"[1-9][0-9]{0,18}", identity)
            or int(identity) >= 2**63
            or not isinstance(title, str)
            or not title.strip()
            or rendered["representation"] != "view"
            or not isinstance(rendered["value"], str)
            or updated.tzinfo is None
        ):
            raise ValueError
        updated = updated.astimezone(UTC)
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("confluence_dc_page_invalid") from None
    try:
        body = text(rendered["value"])
    except (ValueError, AssertionError):
        # Keep the root in the listing but never prove access to a partial render.
        body = "\0"
    return Document(
        f"confluence-dc:page:{identity}",
        "confluence-dc-page",
        f"{site}/pages/viewpage.action?pageId={identity}",
        title,
        body,
        project=space,
        status="current",
        updated_at=updated,
    )


class ConfluenceDC(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        space = self.context.scope.space_key
        path = f"/rest/api/space/{space}/content/page"
        params = {"depth": "all", "limit": "25", "expand": "space,version,body.view"}
        start = 0
        total = None
        error = ValueError("confluence_dc_pagination_invalid")
        headers = {
            "Authorization": f"Bearer {settings.api_token.reveal()}",
            "Accept": "application/json",
        }
        with client(settings.api_endpoint, headers) as api:
            site = api.origin + settings.context_path
            while True:
                limit = int(params["limit"])
                try:
                    data, response_headers = api.get_with_headers(
                        settings.context_path + path, params={**params, "start": start}
                    )
                except ValueError as exc:
                    if exc.args != ("response_limit",) or limit == 1:
                        raise
                    params["limit"] = str(limit // 2)
                    continue
                links = data.get("_links") if isinstance(data, dict) else None
                if (
                    not isinstance(links, dict)
                    or links.get("base") != site
                    or links.keys() - {"base", "context", "self", "prev", "next"}
                    or data.keys() - {"results", "start", "limit", "size", "totalCount", "_links"}
                    or "Link" in response_headers
                ):
                    raise error
                pages = entries(data.get("results"), error)
                if (
                    type(data.get("start")) is not int
                    or data["start"] != start
                    or type(data.get("limit")) is not int
                    or data["limit"] != limit
                    or type(data.get("size")) is not int
                    or data["size"] != len(pages)
                    or len(pages) > limit
                    or (start and not pages)
                ):
                    raise error
                if start == 0:
                    total = data.get("totalCount")
                start += len(pages)
                if (
                    ("totalCount" in data and type(data["totalCount"]) is not int)
                    or data.get("totalCount") != total
                    or (
                        total is not None
                        and (start > total or ("next" in links) != (start < total))
                    )
                ):
                    raise error
                if "next" in links:
                    link = links["next"]
                    if not pages or not isinstance(link, str):
                        raise error
                    base, _, query = link.partition("?")
                    if base not in (path, settings.context_path + path, site + path):
                        raise error
                    try:
                        values = parse_qs(
                            query, keep_blank_values=True, strict_parsing=True, max_num_fields=4
                        )
                    except ValueError:
                        raise error from None
                    if values.pop("start", []) != [str(start)] or any(
                        value != [params.get(key)] for key, value in values.items()
                    ):
                        raise error
                for page in pages:
                    yield _document(page, site, space)
                if "next" not in links:
                    return
