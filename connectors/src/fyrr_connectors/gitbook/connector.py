"""GitBook pages from the active revision of each space."""

import hashlib
import json
import re
from collections import defaultdict, deque
from collections.abc import Iterator
from datetime import datetime

from .._delegated import DelegatedSnapshot
from .._http import MAX_ENTRIES, entries
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document, Grant
from .._snapshot_http import client
from ..arrow import Upsert, document_changes
from ..config import ConfigError
from ..connector import ContentBatch, ListingBatch
from ..validate import MAX_CURSOR_BYTES
from .config import ENTITY_ID, Scope, Settings


def _identity(value) -> str:
    if not isinstance(value, str) or not re.fullmatch(ENTITY_ID, value):
        raise ValueError("gitbook_id_invalid")
    return value


def _validate(item, space: str, revision: str) -> None:
    if (
        not isinstance(item, dict)
        or item.get("space", space) != space
        or item.get("revision", revision) != revision
        or item.get("draft", False) is not False
        or item.get("truncated", False) is not False
        or item.keys() & {"deletedAt", "error", "errors", "next", "partial"}
    ):
        raise ValueError("gitbook_revision_invalid")


def _children(item) -> list:
    return entries(item.get("pages"), ValueError("gitbook_tree_invalid"))


def _pages(tree, space: str, revision: str) -> Iterator[dict]:
    _validate(tree, space, revision)
    pending = deque(_children(tree))
    seen: set[str] = set()
    while pending:
        page = pending.popleft()
        _validate(page, space, revision)
        identity = _identity(page.get("id"))
        if identity in seen:
            raise ValueError("gitbook_tree_invalid")
        if len(seen) >= MAX_ENTRIES:
            raise ValueError("document_limit")
        seen.add(identity)
        kind = page.get("type")
        if kind == "link" and "pages" not in page:
            continue
        if kind not in ("group", "document"):
            raise ValueError("gitbook_tree_invalid")
        pending.extend(_children(page))
        if kind == "document":
            yield page


def _document(page, detail, space: str, revision: str) -> Document:
    _validate(detail, space, revision)
    children = [_identity(p.get("id")) for p in page["pages"]]
    fields = ("id", "type", "title", "documentId", "description", "urls")
    if any(detail.get(key) != page.get(key) for key in fields) or children != [
        p.get("id") for p in _children(detail)
    ]:
        raise ValueError("gitbook_page_mismatch")

    title = detail.get("title")
    description = detail.get("description", "")
    markdown = detail.get("markdown")
    urls = detail.get("urls")
    url = urls.get("app") if isinstance(urls, dict) else None
    if (
        not isinstance(title, str)
        or not title.strip()
        or not isinstance(description, str)
        or not isinstance(markdown, str)
        or not isinstance(url, str)
        or not re.match(rf"https://app\.gitbook\.com/(?:o/[\w-]+/)?s/{space}(?:/|$)", url)
    ):
        raise ValueError("gitbook_page_invalid")
    updated = None
    if "updatedAt" in detail:
        try:
            updated = datetime.fromisoformat(detail["updatedAt"])
        except (TypeError, ValueError):
            raise ValueError("gitbook_timestamp_invalid") from None
        if updated.tzinfo is None:
            raise ValueError("gitbook_timestamp_invalid")
    return Document(
        f"gitbook:{space}:{page['id']}",
        "gitbook-page",
        url,
        title,
        "\n\n".join(filter(None, (description, markdown))),
        project=space,
        updated_at=updated,
    )


def _spaces(api, scope: Scope, *, personal: bool = False) -> list[dict]:
    if scope.space_id is not None:
        info = api.get(f"/v1/spaces/{scope.space_id}", params={})
        if (
            not isinstance(info, dict)
            or info.get("object") != "space"
            or info.get("id") != scope.space_id
        ):
            raise ValueError("gitbook_space_invalid")
        return [info]

    path = f"/v1/orgs/{scope.organization_id}/spaces"
    params: dict = {"limit": 1000}
    cursors: set[str] = set()
    seen: set[str] = set()
    wanted, excluded = set(scope.spaces or ()), set(scope.exclude or ())
    # Validate the whole selection before any page can reach a content batch.
    selected = []
    total = None
    while True:
        data, headers = api.get_with_headers(path, params=params)
        if (
            not isinstance(data, dict)
            or data.keys() & {"error", "errors", "partial", "truncated"}
            or "Link" in headers
        ):
            raise ValueError("invalid_page")
        if "count" in data:
            count = data["count"]
            if type(count) is not int or count < 0 or (total is not None and count != total):
                raise ValueError("invalid_page")
            total = count
        items = entries(data.get("items"), ValueError("invalid_page"))
        for info in items:
            space = _identity(info.get("id"))
            if (
                space in seen
                or info.get("object") != "space"
                or info.get("organization", scope.organization_id) != scope.organization_id
                or info.get("type") not in (None, "styleguide")
            ):
                raise ValueError("gitbook_space_invalid")
            if len(seen) >= MAX_ENTRIES:
                raise ValueError("document_limit")
            seen.add(space)
            if info.get("type") == "styleguide" or space in excluded:
                continue
            if "*" in wanted or space in wanted:
                selected.append(info)
        if "next" not in data:
            if total is not None and len(seen) != total:
                raise ValueError("invalid_page")
            if not personal and (not selected or (wanted - {"*"}) - seen or excluded - seen):
                raise ValueError("gitbook_space_invalid")
            return selected
        link = data["next"]
        page = link.get("page") if isinstance(link, dict) else None
        if not items or not isinstance(page, str) or not page.strip() or page in cursors:
            raise ValueError("invalid_page")
        cursors.add(page)
        params["page"] = page


def _read(api, space: str, revision: str) -> Iterator[Document]:
    # Pin both the tree and every body to the active revision.
    base = f"/v1/spaces/{space}/revisions/{revision}"
    tree, headers = api.get_with_headers(f"{base}/pages", params={})
    if "Link" in headers:
        raise ValueError("gitbook_tree_invalid")
    for page in _pages(tree, space, revision):
        detail = api.get(
            f"{base}/page/{page['id']}",
            params={"format": "markdown", "dereferenced": "false"},
        )
        yield _document(page, detail, space, revision)


def _space(root: str) -> str:
    return root.partition(":")[2].partition(":")[0]


class GitBook(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _saved: set[str] | None = None
    _personal = False

    def _unread_reason(self, root: str) -> str | None:
        return self._unread_parts.get(_space(root))

    def _stamp(self, info: dict, indexed: dict[str, str]) -> str:
        # A partial publication, a changed audience or a lost root must force a reread.
        fields = [info.get(k) for k in ("id", "revision", "title", "visibility", "permissions")]
        data = [
            self.context.settings.api_endpoint,
            self.context.scope.organization_id,
            fields,
            self._fixed_readers,
            self.context.limits.document_max_bytes,
            indexed if self.context.next_revisions else None,
        ]
        return hashlib.blake2b(
            json.dumps(data, sort_keys=True).encode(), digest_size=16
        ).hexdigest()

    def _restore(self, cursor: str | None) -> None:
        self._saved = set()
        if cursor and not self.context.full:
            self._saved.update(cursor.partition("gitbook:")[2].split(","))

    def _checkpoint(self) -> str:
        # Leave room for the listing ID and part. Uncached spaces are read next time.
        return "gitbook:" + ",".join(sorted(self._completed)[: (MAX_CURSOR_BYTES - 64) // 33])

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        if self.context.scope.space_id is not None:
            yield from super().content(cursor)
            return
        self._restore(cursor)
        for batch in super().content(cursor):
            cursor = batch.cursor
            yield batch
        checkpoint = self._checkpoint()
        if checkpoint != cursor:
            yield ContentBatch(changes=document_changes([]), cursor=checkpoint)

    def _upserts(self, known: dict[str, str], seen: set[str]) -> Iterator[Upsert]:
        if self._saved is None:
            yield from super()._upserts(known, seen)
            return
        self._indexed: dict[str, dict[str, str]] = defaultdict(dict)
        for root, revision in known.items():
            self._indexed[_space(root)][root] = revision
        # A cache hit contributes the indexed IDs directly to this walk. Otherwise
        # rebuild the space's stamp from the revisions actually rendered below.
        self._seen = seen
        self._completed: set[str] = set()
        for doc in self._scan(seen):
            change = self._document_change(doc)
            self._indexed[_space(doc.root_id)][doc.root_id] = change.source_revision
            if known.get(doc.root_id) != change.source_revision:
                yield change
        seen.update(root for root in known if self._unread_reason(root))

    def _roots(self, known: dict[str, str]) -> set[str]:
        if self._saved is None:
            return super()._roots(known)
        roots: set[str] = set()
        for _ in self._upserts(known, roots):
            pass
        return roots

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        if self.context.scope.space_id is not None:
            yield from super().listing(cursor)
            return
        # A cursor alone cannot supply the IDs for a complete listing.
        self._restore(cursor if self.context.next_revisions else None)
        known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        roots = self._roots(known) | self._roots(known)
        complete = not self._unread_parts or self.context.next_revisions is not None
        yield from self.listing_batches(
            cursor, sorted(roots), lambda: complete, ":" + self._checkpoint()
        )

    def _access_revisions(self) -> dict[str, str]:
        # A content checkpoint never proves that an account still has access.
        self._saved = None
        return super()._access_revisions()

    def access(self) -> dict[str, Grant]:
        # Clearing all profiles still requires a valid organization selection.
        if self.context.scope.organization_id and not self.context.settings.profiles:
            with self._client() as api:
                _spaces(api, self.context.scope)
        return super().access()

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if self.context.scope.space_id is not None:
            return super()._visible(profile, current)
        reader = self._delegate(profile)
        reader._personal = True
        return {
            root
            for root, revision in reader._access_revisions().items()
            if current.get(root) == revision and not reader._unread_reason(root)
        }

    def _client(self):
        settings = self.context.settings
        token = settings.access_token.reveal()
        if not token.isascii() or not token.isprintable() or " " in token:
            raise ConfigError("settings.access_token", "invalid GitBook token")
        return client(settings.api_endpoint, {"Authorization": f"Bearer {token}"})

    def documents(self) -> Iterator[Document]:
        with self._client() as api:
            for info in _spaces(api, self.context.scope, personal=self._personal):
                space = info["id"]
                revision = _identity(info.get("revision"))
                _validate(info, space, revision)
                if self.context.scope.space_id is not None:
                    yield from _read(api, space, revision)
                    continue
                if "permissions" in info:
                    permissions = info["permissions"]
                    if (
                        not isinstance(permissions, dict)
                        or type(permissions.get("view")) is not bool
                    ):
                        raise ValueError("gitbook_space_invalid")
                    if not permissions["view"]:
                        self._unread_parts[space] = "forbidden"
                        continue
                if self._saved is not None:
                    indexed = self._indexed[space]
                    if (stamp := self._stamp(info, indexed)) in self._saved:
                        self._seen.update(indexed)
                        if len(self._seen) > MAX_ENTRIES:
                            raise ValueError("document_limit")
                        self._completed.add(stamp)
                        continue
                    indexed.clear()
                try:
                    yield from _read(api, space, revision)
                except ValueError as error:
                    status = getattr(error, "status", None)
                    if status in (403, 404):
                        self._unread_parts[space] = "forbidden" if status == 403 else "not_found"
                    elif status == 500:
                        self._unread_parts.setdefault(space, "transient_failure")
                    else:
                        raise
                else:
                    if self._saved is not None:
                        self._completed.add(self._stamp(info, self._indexed[space]))
