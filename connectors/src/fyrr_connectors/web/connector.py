"""Anonymous snapshots of selected HTML pages."""

import hashlib
import re
import time
from collections.abc import Iterator
from contextlib import closing
from functools import cached_property
from io import StringIO

from .._delegated import PublicSnapshot
from .._html import _Article
from .._snapshot import MAX_KNOWN, Document
from ..arrow import document_changes
from ..connector import ContentBatch
from ..validate import MAX_CURSOR_BYTES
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


_TAG = re.compile(r'(?:W/)?"[!#-~]{0,96}"')
_DATE = re.compile(r"[A-Za-z]{3}, [0-9]{2} [A-Za-z]{3} [0-9]{4} [0-9:]{8} GMT")


def _checkpoint(stamp, validators):
    # Neither paths nor validators can contain tabs or newlines. Excess pages
    # fall back to the scan date, just like pages without a validator.
    remaining = MAX_CURSOR_BYTES - len(stamp)
    lines = [stamp]
    # Reserve space for required retries before optional validators.
    for path, value in sorted(validators.items(), key=lambda item: bool(item[1])):
        line = f"\n{path}\t{value}"
        size = len(line.encode())
        if size > remaining and not value:
            # No room to record a required retry. Keep the partial cursor for a full read.
            return None
        if size <= remaining:
            lines.append(line)
            remaining -= size
    return "".join(lines)


def _parse(path: str, data: bytes) -> tuple[str, str] | None:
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
        return None
    body = "\n".join(line.strip() for line in page.out.getvalue().splitlines() if line.strip())
    if page.hidden or page.in_title or not body:
        raise ValueError("web_page_invalid")
    return " ".join(page.title.getvalue().split()) or path, body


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
        date, *lines = (cursor or "").split("\n")
        stamp = re.fullmatch(prefix + r"([0-9]{10}):([0-9]{10})", date)
        full = now
        self._site.validators.clear()
        if stamp and now - 86400 < int(stamp[1]) <= int(stamp[2]) <= now:
            full = int(stamp[1])
            self._since = int(stamp[2])
            for line in lines:
                path, sep, value = line.partition("\t")
                if sep and (not value or _TAG.fullmatch(value) or _DATE.fullmatch(value)):
                    self._site.validators[path] = value
        changed = False
        try:
            # A partial upsert invalidates the previous walk's validators and dates.
            for batch in super().content(None):
                changed = True
                yield batch
            # A missing destination may need a full read when its alias recovers.
            if self._unresolved and self._known.keys() - self._seen:
                return
            # Only a complete walk can acknowledge a newer lastmod with unchanged text.
            advance = changed or not self._since or self._site.earliest_checked < now
            updated = _checkpoint(f"{prefix}{full}:{now}" if advance else date, self._updated)
            if updated is not None and (changed or updated != cursor):
                yield ContentBatch(changes=document_changes([]), cursor=updated)
        finally:
            self._since = None

    def _upserts(self, known, seen):
        self._unresolved = False
        self._known = known
        yield from super()._upserts(known, seen)
        # A second walk for deletes can see newer text than the upsert walk.
        self._updated = self._checked

    def _deletes(self, known, seen):
        missed = known.keys() - seen
        # Even an indexed path may have redirected to a missing root.
        if self._unresolved:
            known = {root: known[root] for root in self._gone & known.keys()}
        yield from super()._deletes(known, seen)
        # Only the confirming walk read these. It publishes no edit: read them in full next time.
        for root in missed & self._seen:
            self._updated.setdefault(root.removeprefix("web:"), "")

    def _deletable(self, missing):
        # The confirmation walk can lose a redirect too.
        yield from super()._deletable(missing & self._gone if self._unresolved else missing)

    def listing(self, cursor):
        self._unresolved = False
        roots = self._roots({}) | self._roots({})
        yield from self.listing_batches(cursor, sorted(roots), lambda: not self._unresolved)

    def _scan(self, seen):
        self._seen = seen
        self._gone: set[str] = set()
        self._checked: dict[str, str] = {}
        yield from super()._scan(seen)

    def _hold_redirects(self, chain):
        if len(chain) == 1:
            return
        # Reconcile only needs the revision view on a failed redirect.
        if not hasattr(self, "_known"):
            self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        for hop in chain[:-1]:
            self._checked[hop] = ""
            if "web:" + hop in self._known:
                self._seen.add("web:" + hop)

    def documents(self) -> Iterator[Document]:
        readable: bool | None = None
        failure = ValueError("no_readable_items")
        with closing(self._site.pages(self._known if self._since else {}, self._since)) as pages:
            for chain, status, headers, data in pages:
                path = chain[-1]
                if status is None:
                    if self._checked.get(path) == "":
                        self._hold_redirects(chain)
                    continue
                if data is None or status in (404, 410):
                    self._gone.add("web:" + path)
                    continue
                if status == 304:
                    readable = True
                    self._seen.add("web:" + path)
                    if path in self._site.validators:
                        self._checked[path] = self._site.validators[path]
                    continue
                url = self.context.settings.api_endpoint + encoded(path)
                try:
                    if isinstance(data, ValueError):
                        raise data
                    parsed = _parse(path, data)
                except ValueError as error:
                    failure = error.with_traceback(None)
                    parsed = path, "\0"
                if parsed is None:
                    self._gone.add("web:" + path)
                    continue
                title, body = parsed
                doc = Document("web:" + path, "web-page", url, title, body)
                valid = self._readable(doc)
                readable = readable or valid
                if valid:
                    if _TAG.fullmatch(tag := headers.get("ETag", "")):
                        self._checked[path] = tag
                    elif _DATE.fullmatch(date := headers.get("Last-Modified", "")):
                        self._checked[path] = date
                else:
                    # An empty validator forces a fresh read even with an old lastmod.
                    self._checked[path] = ""
                    if self.context.scope.sitemap:
                        # Only an address without an answer can hide a redirect to another page.
                        self._unresolved |= status != 200
                        self._hold_redirects(chain)
                yield doc
        if readable is False:
            raise failure
