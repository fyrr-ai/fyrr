"""Anonymous snapshots of selected HTML pages."""

import hashlib
import re
import time
from collections.abc import Iterator
from contextlib import closing
from dataclasses import dataclass, replace
from functools import cached_property
from io import StringIO

from .._delegated import PublicSnapshot
from .._html import _Article
from .._snapshot import Document
from ..arrow import document_changes
from ..connector import ContentBatch
from .config import Scope, Settings
from .site import Site, blocked, check_type, encoded

_VOID = {
    "area",
    "base",
    "br",
    "col",
    "embed",
    "hr",
    "img",
    "input",
    "link",
    "meta",
    "param",
    "source",
    "track",
    "wbr",
}
_HIDDEN_STYLE = re.compile(
    r"(?:^|;)\s*(?:display\s*:\s*none|visibility\s*:\s*(?:hidden|collapse))\b", re.I
)


class _Page(_Article):
    def __init__(self, skip_head):
        super().__init__()
        self.title = StringIO()
        self.skip_head = skip_head
        self.in_title = self.in_head = self.blocked = False

    def handle_startendtag(self, tag, attrs):
        # A slash on an HTML start tag cannot close a hidden subtree.
        if tag != "svg":
            self.handle_starttag(tag, attrs)

    def handle_starttag(self, tag, attrs):
        # The first occurrence of an HTML attribute wins.
        fields = {key: value or "" for key, value in reversed(attrs)}
        if tag == "meta":
            content = fields.get("content", "")
            if fields.get("name", "").strip().lower() in ("robots", "fyrrbot"):
                self.blocked |= blocked(content)
            if fields.get("charset", "utf-8").lower() != "utf-8":
                raise ValueError("web_charset_invalid")
            if fields.get("http-equiv", "").strip().lower() == "content-type":
                check_type(content)

        if self.hidden:
            # Nested elements with the same tag must not end the outer suppression.
            if tag == self.hidden[-1]:
                self.hidden.append(tag)
        elif tag not in _VOID and (
            tag == "svg"
            or "hidden" in fields
            or "data-nosnippet" in fields
            or fields.get("aria-hidden", "").strip().lower() == "true"
            or _HIDDEN_STYLE.search(fields.get("style", ""))
        ):
            self.hidden.append(tag)
        elif tag == "title":
            self.in_title = True
        elif tag in ("head", "body"):
            self.in_head = self.skip_head and tag == "head"
        else:
            super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if not self.hidden and tag == "title":
            self.in_title = False
        elif not self.hidden and tag == "head":
            self.in_head = False
        else:
            super().handle_endtag(tag)

    def handle_data(self, data):
        if not self.hidden and self.in_title:
            self.title.write(data)
        elif not self.in_head:
            super().handle_data(data)


@dataclass(frozen=True)
class _WebDocument(Document):
    validator: str

    def upsert(self, readers, limit):
        row = super().upsert(readers, limit)
        if self.validator:
            return replace(row, source_revision=f"{row.source_revision}:{self.validator}")
        return row


def _validator(headers) -> str:
    # Leave room for both the content hash and the permission proof.
    tag = headers.get("ETag", "")
    if re.fullmatch(r'(?:W/)?"[!#-~]{0,96}"', tag):
        return tag
    date = headers.get("Last-Modified", "")
    return (
        date
        if re.fullmatch(r"[A-Za-z]{3}, [0-9]{2} [A-Za-z]{3} [0-9]{4} [0-9:]{8} GMT", date)
        else ""
    )


class Web(PublicSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _since: int | None = None

    @cached_property
    def _site(self):
        return Site(self.context.settings.api_endpoint, self.context.scope)

    def content(self, cursor):
        if not self.context.scope.sitemap:
            yield from super().content(cursor)
            return
        # A date belongs to a complete walk with the same site, scope and audience.
        context = self.context
        key = (context.settings, context.scope, context.permissions, context.readers)
        prefix = hashlib.sha256(repr(key).encode()).hexdigest() + ":"
        now = int(time.time())
        stamp = re.fullmatch(prefix + r"([0-9]{10}):([0-9]{10})", cursor or "")
        full = now
        if stamp and now - 86400 < int(stamp[1]) <= int(stamp[2]) <= now:
            full = int(stamp[1])
            self._since = int(stamp[2])
        changed = False
        try:
            for batch in super().content(cursor):
                changed = True
                yield batch
            # Only a complete walk can acknowledge a newer lastmod with unchanged text.
            if changed or not self._since or self._site.earliest_checked < now:
                yield ContentBatch(changes=document_changes([]), cursor=f"{prefix}{full}:{now}")
        finally:
            self._since = None

    def _upserts(self, known, seen):
        self._known = known
        yield from super()._upserts(known, seen)

    def _scan(self, seen):
        self._seen = seen
        yield from super()._scan(seen)

    def documents(self) -> Iterator[Document]:
        with closing(self._site.pages(self._known if self._since else {}, self._since)) as pages:
            for path, status, headers, data in pages:
                if data is None or status in (404, 410):
                    continue
                if status == 304:
                    self._seen.add("web:" + path)
                    continue
                url = self.context.settings.api_endpoint + encoded(path)
                if b"\0" in data:
                    raise ValueError("web_page_invalid")
                try:
                    html = data.decode("utf-8-sig")
                    # HTML may leave out </head> and <body>: then the head holds the text.
                    for skip_head in (True, False):
                        page = _Page(skip_head)
                        page.feed(html)
                        page.close()
                        if not page.in_head:
                            break
                except UnicodeDecodeError:
                    raise ValueError("web_charset_invalid") from None
                except AssertionError:
                    raise ValueError("web_page_invalid") from None
                if page.blocked:
                    continue
                body = "\n".join(
                    line.strip() for line in page.out.getvalue().splitlines() if line.strip()
                )
                if page.hidden or page.in_title or not body:
                    raise ValueError("web_page_invalid")
                yield _WebDocument(
                    validator=_validator(headers) if self.context.scope.sitemap else "",
                    root_id="web:" + path,
                    source_type="web-page",
                    source_uri=url,
                    title=" ".join(page.title.getvalue().split()) or path,
                    text=body,
                )
