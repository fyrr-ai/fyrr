"""Read the current feed window without visiting article or enclosure URLs."""

import hashlib
import re
from collections.abc import Iterator
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from http.cookiejar import DefaultCookiePolicy
from urllib.parse import urljoin, urlsplit
from xml.etree import ElementTree as ET

from .. import _http
from .._delegated import PublicSnapshot
from .._html import text
from .._item_scan import ItemError, ItemScan
from .._snapshot import Document, Grant
from .._snapshot_http import client
from .._xml import parse
from ..validate import MAX_ID_BYTES, MAX_URI_BYTES, ContractViolation, check_text
from .config import Scope, Settings

_ATOM = "{http://www.w3.org/2005/Atom}"
_ENCODED = "{http://purl.org/rss/1.0/modules/content/}encoded"
_BASE = "{http://www.w3.org/XML/1998/namespace}base"
#: A date with the zone `-0000` right behind its time; a comment may follow.
_UTC = re.compile(r"[^(]*:\d\d\s*-0000(\s*\(.*\))?")


def _atom_text(entry: ET.Element, field: str) -> str:
    node = entry.find(_ATOM + field)
    if node is None or "src" in node.attrib:
        return ""
    kind = node.get("type", "text")
    if kind in ("text", "text/plain"):
        return (node.text or "").strip()
    if kind in ("html", "text/html"):
        return text(node.text or "")
    if kind == "xhtml":
        # Drop XML namespaces and attributes so the HTML extractor recognizes blocks
        # and skips script and style contents. The entry is used only once.
        node.tail = None
        for child in node.iter():
            child.tag = child.tag.rsplit("}", 1)[-1]
            child.attrib.clear()
        return text(ET.tostring(node, encoding="unicode", short_empty_elements=False))
    return ""


def _atom_link(entry: ET.Element, base: str) -> str:
    for node in entry.findall(_ATOM + "link"):
        if node.get("rel", "alternate") == "alternate":
            href = node.get("href")
            if not href:
                raise ValueError("rss_item_invalid")
            base = urljoin(base, entry.get(_BASE, ""))
            return urljoin(urljoin(base, node.get(_BASE, "")), href)
    return ""


def _root_id(identity: str) -> str:
    root = f"rss:{identity}"
    try:
        check_text("root_id", root, MAX_ID_BYTES)
    except ContractViolation:
        # Not under `rss:`, where a feed's own item ID could have this form.
        return "rss-sha256:" + hashlib.sha256(identity.encode()).hexdigest()
    return root


def _date(value: str, rss: bool) -> datetime | None:
    """The date in UTC, or None when it is unusable, as many feeds' dates are."""
    try:
        stamp = parsedate_to_datetime(value) if rss else datetime.fromisoformat(value)
        if stamp.tzinfo is None:
            # `-0000` is UTC without a known local zone (RFC 5322). Other zones are names
            # such as CET, which RFC 5322 does not define.
            return stamp.replace(tzinfo=UTC) if _UTC.fullmatch(value) else None
        return stamp.astimezone(UTC)
    except (ValueError, OverflowError):
        return None


def _document(item: ET.Element, feed: str, base: str, identity: str) -> Document:
    if item.tag == _ATOM + "entry":
        title = _atom_text(item, "title")
        body = _atom_text(item, "content") or _atom_text(item, "summary")
        date = item.findtext(_ATOM + "updated", "").strip()
        link = _atom_link(item, base)
    else:
        link = item.findtext("link", "").strip()
        title = item.findtext("title", "").strip()
        body = text(item.findtext(_ENCODED, "")) or text(item.findtext("description", ""))
        date = item.findtext("pubDate", "").strip()

    if not (title or body):
        raise ValueError("rss_item_invalid")
    uri = link or feed
    target = urlsplit(uri)
    if target.scheme not in ("http", "https") or not target.hostname or target.username is not None:
        raise ValueError("rss_item_invalid")
    if len(uri.encode()) > MAX_URI_BYTES:
        uri = feed
    check_text("source_uri", uri, MAX_URI_BYTES)
    updated = _date(date, item.tag == "item")
    root = _root_id(identity)
    return Document(root, "rss-item", uri, title or identity, body, updated_at=updated)


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(session, url, *, _retry):
    with _http.response(session, "GET", url) as response:
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        if "Content-Range" in response.headers:
            raise ValueError("rss_feed_invalid")
        return _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit"))


class RSS(PublicSnapshot[Settings, Scope], ItemScan[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def access(self) -> dict[str, Grant]:
        grants = super().access()
        # A missing ID in the only feed is not proof that public access ended.
        if self._skipped:
            raise self._skipped
        return grants

    def _items(self) -> Iterator[Document]:
        path = self.context.scope.feed_path
        with client(self.context.settings.api_endpoint, {}) as api:
            feed = api.origin + path
            check_text("feed", feed, MAX_URI_BYTES)
            api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            data = _download(api.session, feed)
        root = parse(data, "rss")

        if (
            root.tag == "rss"
            and root.get("version") == "2.0"
            and len(root) == 1
            and root[0].tag == "channel"
        ):
            container, tag, required = root[0], "item", ("title", "link", "description")
        elif root.tag == _ATOM + "feed":
            container, tag, required = (
                root,
                _ATOM + "entry",
                (_ATOM + "title", _ATOM + "id", _ATOM + "updated"),
            )
        else:
            raise ValueError("rss_feed_invalid")

        items = container.findall(tag)
        # A wrapper, misplaced item or wrong namespace must not turn a failed
        # read into an empty window that deletes the previous documents.
        if not items and any(container.find(key) is None for key in required):
            raise ValueError("rss_feed_invalid")
        count = sum(node.tag.rsplit("}", 1)[-1] in ("item", "entry") for node in container.iter())
        if count != len(items):
            raise ValueError("rss_feed_invalid")
        base = urljoin(feed, root.get(_BASE, "")) if container is root else feed
        check_text("feed_base", base, MAX_URI_BYTES)
        for item in items:
            ids = item.findall("guid" if item.tag == "item" else _ATOM + "id")
            if len(ids) > 1 or (ids and len(ids[0])):
                raise ValueError("rss_item_invalid")
            identity = (ids[0].text or "").strip() if ids else ""
            if not identity and item.tag == "item":
                identity = item.findtext("link", "").strip()
            if not identity:
                self._skipped = ValueError("rss_item_invalid")
                continue
            try:
                document = _document(item, feed, base, identity)
            except ValueError:
                self._failure = ItemError("rss_item_invalid")
                document = Document(_root_id(identity), "rss-item", feed, "", "\0")
            yield document
