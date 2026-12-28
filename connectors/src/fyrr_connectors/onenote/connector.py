"""OneNote section pages from Microsoft Graph."""

import hashlib
import re
from collections.abc import Iterator
from datetime import UTC, datetime
from html.parser import HTMLParser
from urllib.parse import quote

from .. import _http
from .._graph import pages
from .._graph_access import GraphSnapshot
from .._html import text
from .._snapshot import Document
from .._snapshot_http import client
from ..validate import MAX_ID_BYTES
from .config import ID, Scope, Settings

_PARENT = {"$expand": "parentSection"}


def _metadata(page, section: str) -> tuple[str, str, datetime | None, bool]:
    try:
        if not isinstance(page, dict) or page.keys() & {"error", "partial", "truncated"}:
            raise ValueError
        parent = (page.get("parentSection") or {}).get("id")
        identity = page["id"]
        title = "" if page.get("title") is None else page["title"]
        modified = page.get("lastModifiedDateTime")
        if modified is not None:
            modified = datetime.fromisoformat(modified)
            if modified.tzinfo is None:
                raise ValueError
            modified = modified.astimezone(UTC)
        if (
            parent not in (None, section)
            or not re.fullmatch(ID, identity)
            or not isinstance(title, str)
        ):
            raise ValueError
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("onenote_page_invalid") from None
    return identity, title, modified, parent is not None


class _Page(HTMLParser):
    # A comment or script in the head can contain a literal <body>.
    start: tuple[int, int] | None = None

    def handle_starttag(self, tag, attrs):
        if tag == "body":
            if self.start is not None:
                raise ValueError("onenote_content_invalid")
            self.start = self.getpos()


def _body(raw: bytes, headers) -> str:
    media = headers.get("Content-Type", "").partition(";")[0].strip().lower()
    if media not in ("text/html", "application/xhtml+xml") or "Content-Range" in headers:
        raise ValueError("onenote_content_invalid")
    # Graph returns a complete HTML document. Keep the title in metadata only once.
    try:
        html = raw.decode("utf-8-sig")
        page = _Page()
        page.feed(html)
        page.close()
    except (ValueError, AssertionError):
        raise ValueError("onenote_content_invalid") from None
    if not page.start or not re.search(r"</body>\s*</html>\s*\Z", html, re.I):
        raise ValueError("onenote_content_invalid")
    line, column = page.start
    return text(html.split("\n", line - 1)[-1][column:])


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(api, path, *, _retry):
    api.count_request()
    with _http.response(api.session, "GET", api.origin + path) as response:
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        raw = _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit"))
        return _body(raw, response.headers)


def _ignore_location(response, **kwargs):
    # Even with redirects disabled, Requests parses Location to prepare the next request.
    # Graph redirects are errors. Classify them by status before parsing any target.
    if response.is_redirect:
        del response.headers["Location"]


class OneNote(GraphSnapshot[Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        owner = self.context.scope.owner_id
        section = self.context.scope.section_id
        base = f"/v1.0/users/{owner}/onenote"
        path = f"{base}/sections/{quote(section, safe='')}/pages"
        settings = self.context.settings
        readable: bool | None = None
        failure = ValueError("no_readable_items")
        with client(settings.api_endpoint, settings.headers()) as api:
            api.session.hooks["response"].append(_ignore_location)
            for page in pages(
                api, path, params=_PARENT, entry_limit_error=ValueError("document_limit")
            ):
                identity, title, modified, placed = _metadata(page, section)
                detail = f"{base}/pages/{quote(identity, safe='')}"
                try:
                    if not placed:
                        raise ValueError("onenote_page_invalid")
                    body = _download(api, detail + "/content")
                    # The content endpoint is page-scoped. Reject a move or edit mid-read.
                    current = api.get(detail, params=_PARENT)
                    if _metadata(current, section) != (identity, title, modified, True):
                        raise ValueError("onenote_page_changed")
                except ValueError as error:
                    if getattr(error, "transient", False) or (
                        getattr(error, "status", None)
                        not in (204, 206, 301, 302, 303, 307, 308, 403, 404, 410)
                        and str(error)
                        not in (
                            "response_limit",
                            "response_invalid",
                            "onenote_content_invalid",
                            "onenote_page_invalid",
                            "onenote_page_changed",
                        )
                    ):
                        raise
                    failure = error.with_traceback(None)
                    body = "\0"
                root = f"onenote:page:{owner}:{identity}"
                if len(root) > MAX_ID_BYTES:  # Both IDs are ASCII.
                    digest = hashlib.sha256(identity.encode()).hexdigest()
                    root = f"onenote:page:{owner}:sha256:{digest}"
                doc = Document(
                    root,
                    "onenote-page",
                    api.origin + detail,
                    title.strip() or "(Untitled)",
                    body,
                    project=section,
                    updated_at=modified,
                )
                readable = readable or self._readable(doc)
                yield doc
        # A permissions pass must still revoke every unproved revision.
        if readable is False and not hasattr(self, "_known"):
            raise failure
