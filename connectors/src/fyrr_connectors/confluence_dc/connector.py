"""Rendered current pages in Confluence Data Center spaces."""

import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from urllib.parse import parse_qs

from .._delegated import DelegatedSnapshot
from .._html import text
from .._http import entries
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document, Grant
from .._snapshot_http import client
from ..arrow import Upsert
from ..connector import ListingBatch
from .config import SPACE_KEY, Scope, Settings


@dataclass(frozen=True)
class _Page(Document):
    space_id: str | None = None

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        change = super().upsert(readers, limit)
        if self.space_id is None:
            return change
        # Page IDs survive moves. Remember the indexed space for partial walks.
        return replace(change, source_revision=f"{self.space_id}-{change.source_revision}")


def _document(page, site: str, space: str, space_id: str | None) -> Document:
    try:
        identity, title = page["id"], page["title"]
        rendered = page["body"]["view"]
        updated = datetime.fromisoformat(page["version"]["when"])
        if (
            page["space"]["key"] != space
            or (
                space_id is not None
                and "id" in page["space"]
                and str(page["space"]["id"]) != space_id
            )
            or page["type"] != "page"
            or page["status"] != "current"
            or not re.fullmatch(r"[1-9][0-9]{0,18}", identity)
            or int(identity) >= 2**63
            or not isinstance(title, str)
            or not title.strip()
            or not isinstance(rendered["value"], str)
            or updated.tzinfo is None
        ):
            raise ValueError
        updated = updated.astimezone(UTC)
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("confluence_dc_page_invalid") from None
    return _Page(
        f"confluence-dc:page:{identity}",
        "confluence-dc-page",
        f"{site}/pages/viewpage.action?pageId={identity}",
        title,
        text(rendered["value"]),
        project=space,
        space_id=space_id,
        status="current",
        updated_at=updated,
    )


class ConfluenceDC(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _primary_spaces: dict[str, str] | None = None

    def _client(self):
        settings = self.context.settings
        headers = {
            "Authorization": f"Bearer {settings.api_token.reveal()}",
            "Accept": "application/json",
        }
        return client(settings.api_endpoint, headers)

    def _items(self, api, path: str, params: dict[str, str]) -> Iterator[dict]:
        settings = self.context.settings
        site = api.origin + settings.context_path
        start = 0
        total = None
        error = ValueError("confluence_dc_pagination_invalid")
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
                or (self.context.scope.space_keys and "Content-Range" in response_headers)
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
                or (total is not None and (start > total or ("next" in links) != (start < total)))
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
            yield from pages
            if "next" not in links:
                return

    def _spaces(self, api) -> dict[str, str]:
        scope = self.context.scope
        params = {"type": "global", "status": "current", "limit": "25"}
        live = {}
        keys, ids = set(), set()
        for space in self._items(api, "/rest/api/space", params):
            key, identity = space.get("key"), space.get("id")
            kind, status = space.get("type"), space.get("status")
            if (
                not isinstance(key, str)
                or not key
                or key in keys
                or type(identity) is not int
                or not 0 < identity < 2**63
                or identity in ids
                or kind not in ("global", "personal")
                or status not in ("current", "archived")
                or (kind == "global" and not SPACE_KEY.fullmatch(key))
            ):
                raise ValueError("confluence_dc_space_invalid")
            keys.add(key)
            ids.add(identity)
            if kind == "global" and status == "current":
                live[key] = str(identity)
        primary = self._primary_spaces
        if primary is not None:
            # A reader need not see all configured spaces or exclusions.
            return {k: v for k, v in live.items() if primary.get(k) == v}
        wanted = set(scope.space_keys or ())
        excluded = set(scope.exclude or ())
        if "*" in wanted:
            wanted = set(live)
        if (wanted | excluded) - live.keys() or not (wanted - excluded):
            raise ValueError("confluence_dc_space_invalid")
        return {k: v for k, v in live.items() if k in wanted and k not in excluded}

    def _pages(self, api, space: str, identity: str | None) -> Iterator[Document]:
        path = f"/rest/api/space/{space}/content/page"
        params = {"depth": "all", "limit": "25", "expand": "space,version,body.view"}
        site = api.origin + self.context.settings.context_path
        try:
            for page in self._items(api, path, params):
                yield _document(page, site, space, identity)
        except ValueError as error:
            status = getattr(error, "status", None)
            if identity is None or status not in (400, 403, 404, 500):
                raise
            if status in (403, 404):
                self._unread_parts[identity] = "forbidden" if status == 403 else "not_found"
            else:
                self._unread_parts.setdefault(identity, "transient_failure")

    def documents(self) -> Iterator[Document]:
        with self._client() as api:
            if space := self.context.scope.space_key:
                yield from self._pages(api, space, None)
                return
            self._selected = self._spaces(api)
            for key, identity in self._selected.items():
                yield from self._pages(api, key, identity)

    def access(self) -> dict[str, Grant]:
        # Clearing all readers also requires a complete space list.
        if self.context.scope.space_keys and not self.context.settings.profiles:
            with self._client() as api:
                self._spaces(api)
        return super().access()

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if self.context.scope.space_key:
            return super()._visible(profile, current)
        reader = self._delegate(profile)
        reader._primary_spaces = {
            k: v for k, v in self._selected.items() if v not in self._unread_parts
        }
        visible = {
            doc.root_id
            for doc in reader._scan(set())
            if doc.root_id in current
            and reader._document_change(doc).source_revision == current[doc.root_id]
        }
        # A denial on the last page invalidates the whole personal space walk.
        reader._known = current
        return {root for root in visible if not reader._unread_reason(root)}

    def _unread_reason(self, root: str) -> str | None:
        if root not in self._known:
            return None
        identity, sep, _ = self._known[root].partition("-")
        if sep:
            return self._unread_parts.get(identity)
        # A legacy revision has no space ID. Retain its text until a clean walk
        # and honor definite refusals even during the switch to space_keys.
        return next(
            (v for v in self._unread_parts.values() if v != "transient_failure"),
            "transient_failure",
        )

    def _confirm_roots(self, known: dict[str, str], missing: set[str]) -> set[str]:
        self._known = known
        return super()._confirm_roots(known, missing)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        if self.context.scope.space_key:
            yield from super().listing(cursor)
            return
        roots = self._roots({}) | self._roots({})
        if self._unread_parts:
            self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
            roots.update(root for root in self._known if self._unread_reason(root))
        complete = not self._unread_parts or self.context.next_revisions is not None
        yield from self.listing_batches(cursor, sorted(roots), lambda: complete)
