"""Current Confluence Cloud pages, through the scoped-token gateway."""

import codecs
import hashlib
import json
import re
from collections import deque
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import datetime
from urllib.parse import parse_qs, unquote

from .. import _http
from .._files import require_documents
from .._filters import attributes, name
from .._snapshot import MAX_ENTRIES, MAX_KNOWN, Document, File, Grant, SyncedSnapshot
from .._snapshot_http import _Client, client
from ..arrow import Location, Section, Upsert
from ..connector import ListingBatch
from ..jira import adf
from ..jira.members import account_id, actor_id, user_id
from .attachments import attachment
from .config import Scope, Settings, valid_space_key

_SPACES = "/wiki/api/v2/spaces"
_PARAMS = {"status": "current", "body-format": "atlas_doc_format", "limit": "25"}


def _cursor(links, headers, path, expected) -> str | None:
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
            or any(query.get(k, [v]) != [v] for k, v in expected.items())
            or (cursor is not None and cursor != values[0])
        ):
            raise ValueError("confluence_link_invalid")
        cursor = values[0]
    return cursor


def _results(api, settings, path, *, children=False):
    expected = {"limit": "250"} if path == _SPACES else _PARAMS
    params = expected.copy()
    if path.endswith("/attachments"):
        del params["body-format"]
    if children:
        # The children endpoint does not accept a status filter.
        del params["status"]
    seen: set[str] = set()
    while True:
        data, headers = api.get_with_headers(
            f"/ex/confluence/{settings.cloud_id}{path}", params=params
        )
        links = data.get("_links") if isinstance(data, dict) else None
        if not isinstance(links, dict) or links.get("base") != settings.site_url + "/wiki":
            raise ValueError("confluence_site_mismatch")
        cursor = _cursor(links, headers, path, expected)
        if cursor in seen:
            raise ValueError("confluence_cursor_repeated")
        rows = _http.entries(data.get("results"), ValueError("confluence_pages_invalid"))
        if "error" in data or data.get("errors", []) != [] or len(rows) > int(expected["limit"]):
            raise ValueError("confluence_pages_invalid")
        if path == _SPACES and (
            "Content-Range" in headers
            or data.get("partial", False) is not False
            or data.get("truncated", False) is not False
            or (not rows and (seen or cursor))
        ):
            raise ValueError("invalid_page")
        yield from rows
        if cursor is None:
            break
        seen.add(cursor)
        params["cursor"] = cursor


def _spaces(api, settings: Settings, scope: Scope) -> list[int]:
    if scope.spaces:
        return scope.spaces
    wanted, excluded = set(scope.space_keys or ()), set(scope.exclude or ())
    wildcard = "*" in wanted
    wanted.discard("*")
    keys: set[str] = set()
    ids: set[str] = set()
    selected = []
    for row in _results(api, settings, _SPACES):
        key, identity = row.get("key"), row.get("id")
        kind, status = row.get("type"), row.get("status")
        if (
            not isinstance(key, str)
            or not valid_space_key(key, personal=kind == "personal")
            or key in keys
            or not isinstance(identity, str)
            or not re.fullmatch(r"[1-9][0-9]{0,18}", identity)
            or int(identity) >= 2**63
            or identity in ids
            or not isinstance(kind, str)
            or not kind
            or not isinstance(status, str)
            or not status
        ):
            raise ValueError("invalid_page")
        if len(keys) >= MAX_ENTRIES:
            raise ValueError("document_limit")
        keys.add(key)
        ids.add(identity)
        if status != "current" or key in excluded:
            continue
        team = kind in ("global", "collaboration", "knowledge_base")
        if (team and (wildcard or key in wanted)) or (kind == "personal" and key in wanted):
            selected.append(int(identity))
    if not selected or wanted - keys or excluded - keys:
        raise ValueError("invalid_page")
    return selected


def _text(row) -> str:
    body = json.loads(row["body"]["atlas_doc_format"]["value"])
    if not isinstance(body, dict) or not isinstance(body.get("content"), list):
        raise ValueError
    return adf.text(body)


def _byline(api, settings, identity, version):
    # A space admin can edit another person's comment. Only version one
    # identifies the original author and posting date.
    number = version.get("number") if isinstance(version, dict) else None
    if type(number) is not int or number < 1:
        raise ValueError("confluence_comment_invalid")
    if number > 1:
        version = api.get(
            f"/ex/confluence/{settings.cloud_id}/wiki/api/v2/footer-comments/{identity}/versions/1",
            params={},
        )
        if (
            not isinstance(version, dict)
            or version.get("number") != 1
            or "error" in version
            or version.get("errors", []) != []
        ):
            raise ValueError("confluence_comment_invalid")
    try:
        author = version.get("authorId")
        author = "unknown" if author in (None, "") else account_id(author)
        date = datetime.fromisoformat(version["createdAt"])
        if date.tzinfo is None:
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ValueError("confluence_comment_invalid") from None
    return f"{author} ({date.isoformat().replace('+00:00', 'Z')}):"


def _parts(byline: str, text: str, link: str) -> Iterator[Section]:
    # The writer splits at 16 KiB. Keep the byline and link in every search hit.
    room = 16_384 - len(f"{byline}\n\n{link}".encode())
    remaining = memoryview(text.encode())
    multiple = len(remaining) > room
    index = 0
    while True:
        # Leave an incomplete trailing code point for the next part.
        body, used = codecs.utf_8_decode(remaining[:room])
        # Move a trailing word to the next part, keeping the whitespace here.
        if used < len(remaining) and (word := re.search(r"\s(\S+)\Z", body)):
            used -= len(word[1].encode())
            body = body[: word.start(1)]
        yield Section(
            text=f"{byline}\n{body}\n{link}",
            location=Location(kind="comment", label=link, index=index if multiple else None),
        )
        if used == len(remaining):
            return
        remaining = remaining[used:]
        index += 1


def _comments(api, settings, page_id, uri):
    # The page lists only roots. Each child list names its parent, not the page.
    parents: deque[str | None] = deque([None])
    seen: set[str] = set()
    while parents:
        parent = parents.popleft()
        path = (
            f"/wiki/api/v2/footer-comments/{parent}/children"
            if parent
            else f"/wiki/api/v2/pages/{page_id}/footer-comments"
        )
        for row in _results(api, settings, path, children=parent is not None):
            if not isinstance(row.get("status"), str):
                raise ValueError("confluence_comment_invalid")
            if (
                row["status"] != "current"
                or "restrictions" in row
                or "visibility" in row
                or row.get("restricted", False) is not False
            ):
                continue
            try:
                identity = row["id"]
                if (
                    not re.fullmatch(r"[1-9][0-9]{0,18}", identity)
                    or identity in seen
                    or row.get("pageId", page_id if parent else None) != page_id
                    or row.get("parentCommentId") != parent
                ):
                    raise ValueError
                text = _text(row)
            except (KeyError, TypeError, ValueError, RecursionError):
                raise ValueError("confluence_comment_invalid") from None
            seen.add(identity)
            parents.append(identity)
            byline = _byline(api, settings, identity, row.get("version"))
            yield from _parts(byline, text, f"{uri}&focusedCommentId={identity}")


@dataclass(frozen=True)
class _Page(Document):
    space_name: str | None
    space_id: str | None
    api: _Client | None
    settings: Settings

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        change = self._with_comments(readers, limit)
        if self.space_id is None:
            return change
        # Page IDs survive moves. Keep the indexed space on the durable revision.
        return replace(change, source_revision=f"{change.source_revision}-{self.space_id}")

    def _with_comments(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # Content and both access passes need the same discussion. Root listings do not.
        change = super().upsert(readers, limit)
        if self.api is None or change.sections[0].text == "\0":
            return change
        sections = list(change.sections)
        size = len(sections[0].text.encode())
        revision = hashlib.sha256(change.source_revision.encode())
        page_id = self.root_id.rsplit(":", 1)[1]
        for section in _comments(self.api, self.settings, page_id, self.source_uri):
            size += len(section.text.encode())
            revision.update(json.dumps(section.text, ensure_ascii=False).encode())
            if size > limit:
                return replace(
                    change,
                    sections=[Section(text="\0")],
                    source_revision="bad:" + revision.hexdigest(),
                )
            sections.append(section)
        if len(sections) == 1:
            return change
        return replace(change, sections=sections, source_revision=revision.hexdigest())


def _document(page, settings, space, api, space_name, sync, discovered) -> _Page:
    if page.get("spaceId") != str(space) or page.get("status") != "current":
        raise ValueError("confluence_page_out_of_scope")
    try:
        page_id = page["id"]
        title = page["title"]
        updated = datetime.fromisoformat(page["version"]["createdAt"])
        if (
            not re.fullmatch(r"[1-9][0-9]{0,18}", page_id)
            or not isinstance(title, str)
            or not title.strip()
            or updated.tzinfo is None
        ):
            raise ValueError
        text = _text(page)
    except (KeyError, TypeError, ValueError, RecursionError):
        raise ValueError("confluence_page_invalid") from None
    # The v2 page list gives the space key in the link, but no display name.
    webui = name(page.get("_links"), "webui")
    if not space_name and webui and (match := re.match(r"^/(?:wiki/)?spaces/([^/?#]+)/", webui)):
        space_name = unquote(match[1])
    return _Page(
        f"confluence:{settings.cloud_id}:page:{page_id}",
        "confluence-page",
        f"{settings.site_url}/wiki/pages/viewpage.action?pageId={page_id}",
        title,
        text,
        api=api,
        settings=settings,
        space_name=space_name,
        space_id=str(space) if discovered else None,
        project=str(space),
        author=name(page, "authorId"),
        author_account=actor_id(settings.cloud_id, page.get("authorId")) if sync else None,
        attributes=attributes(project_name=space_name),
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

    _reconcile_revisions = True

    def _confirm_roots(self, known, missing):
        self._known = known
        # A deletion only needs a second read of the missing roots.
        candidates = {root: "" if self.context.full else known[root] for root in missing}
        return self._walk(lambda: candidates, indexed_only=True)

    def _unread_reason(self, root: str) -> str | None:
        if root not in self._known:
            return None
        _, sep, space = self._known[root].rpartition("-")
        if sep:
            return self._unread_parts.get(space)
        # Numeric scopes have no space stamp. Keep those roots until a clean scan.
        return next(
            (v for v in self._unread_parts.values() if v != "transient_failure"),
            "transient_failure",
        )

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        if self.context.scope.spaces:
            yield from super().listing(cursor)
            return
        self._listing_blanks = set()
        self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        indexed = not self.context.full and self.context.next_revisions is not None
        walked = self._known.copy() if indexed else {}
        roots = self._walk(lambda: walked, indexed_only=indexed) | self._walk(
            lambda: walked, indexed_only=indexed
        )
        if self._unread_parts:
            roots.update(root for root in self._known if self._unread_reason(root))
        self._listing_blanks.difference_update(roots)
        complete = not self._unread_parts or self.context.next_revisions is not None
        yield from self.listing_batches(cursor, sorted(roots), lambda: complete)

    def _pages(self, api, settings, space):
        try:
            yield from _results(api, settings, f"/wiki/api/v2/spaces/{space}/pages")
        except ValueError as error:
            status = getattr(error, "status", None)
            if self.context.scope.spaces or status not in (403, 404, 500):
                raise
            if status == 500:
                self._unread_parts.setdefault(str(space), "transient_failure")
            else:
                self._unread_parts[str(space)] = "forbidden" if status == 403 else "not_found"

    def documents(self) -> Iterator[Document | File]:
        self._parents: dict[str, str] = {}
        if self.context.scope.include_attachments:
            require_documents()
        limit = min(_http.MAX_RESPONSE, self.context.limits.document_max_bytes)
        settings = self.context.settings
        with self._client() as api:
            names = {s.id: s.name for s in self.context.scope.space_names}
            for space in _spaces(api, settings, self.context.scope):
                for page in self._pages(api, settings, space):
                    parent = _document(
                        page,
                        settings,
                        space,
                        api if self.context.scope.comments else None,
                        names.get(space),
                        self.context.permissions == "sync",
                        self.context.scope.space_keys is not None,
                    )
                    yield parent
                    if not self.context.scope.include_attachments:
                        continue
                    files = f"/wiki/api/v2/pages/{page['id']}/attachments"
                    for row in _results(api, settings, files):
                        doc = attachment(api, parent, row)
                        if doc is None:
                            continue
                        if doc.root_id in self._parents:
                            raise ValueError("invalid_snapshot")
                        if len(self._parents) >= MAX_ENTRIES:
                            raise ValueError("document_limit")
                        self._parents[doc.root_id] = parent.root_id
                        if doc.size is not None and doc.size <= limit:
                            yield doc
                        elif self._listing_blanks is not None:
                            # Include skipped IDs only in the count of items found.
                            self._listing_blanks.add(doc.root_id)
                        elif self._first_walk is None:
                            if doc.size is None:
                                self._unsupported_type += 1
                            else:
                                self._too_large += 1

    def access(self) -> dict[str, Grant]:
        settings = self.context.settings
        accounts = sorted(self.context.scope.account_ids)
        if not accounts:
            if self.context.scope.space_keys:
                with self._client() as api:
                    _spaces(api, settings, self.context.scope)
            return {}
        # Do not spend permission checks on versions the writer cannot serve.
        eligible = {
            root: revision
            for root, revision in self._access_revisions().items()
            if self._known.get(root) == revision
        }
        pages = [root for root in eligible if root not in self._parents]
        if len(pages) * len(accounts) > _http.MAX_PAGES:
            raise PermissionCheckLimit("request_limit")
        result = {}
        with self._client() as api:
            for root in pages:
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
                result[root] = Grant(eligible[root], tuple(readers))
        for root, parent in self._parents.items():
            if root in eligible and parent in result:
                result[root] = Grant(eligible[root], result[parent].readers)
        return result
