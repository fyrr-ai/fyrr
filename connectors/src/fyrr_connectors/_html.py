"""Extract article text without loading embedded or linked resources."""

import re
from html.parser import HTMLParser
from io import StringIO

_BLOCKS = frozenset(
    [
        "address",
        "article",
        "aside",
        "blockquote",
        "br",
        "caption",
        "dd",
        "div",
        "dl",
        "dt",
        "figcaption",
        "figure",
        "footer",
        "h1",
        "h2",
        "h3",
        "h4",
        "h5",
        "h6",
        "header",
        "hr",
        "li",
        "main",
        "nav",
        "ol",
        "p",
        "pre",
        "section",
        "table",
        "td",
        "th",
        "tr",
        "ul",
    ]
)
_SKIP = {"script", "style", "template", "iframe", "noscript"}


class _Article(HTMLParser):
    _blocks = _BLOCKS

    def __init__(self):
        super().__init__()
        self.out = StringIO()
        self.hidden: list[str] = []

    def handle_starttag(self, tag, attrs):
        if tag in _SKIP:
            self.hidden.append(tag)
        elif not self.hidden and tag in self._blocks:
            self.out.write("\n")

    def handle_startendtag(self, tag, attrs):
        # A trailing slash does not close these non-void HTML elements.
        if tag in _SKIP:
            self.handle_starttag(tag, attrs)
        else:
            super().handle_startendtag(tag, attrs)

    def handle_endtag(self, tag):
        if self.hidden:
            if tag == self.hidden[-1]:
                self.hidden.pop()
        elif tag in self._blocks:
            self.out.write("\n")

    def handle_data(self, data):
        if not self.hidden:
            self.out.write(data)


def text(html: str) -> str:
    parser = _Article()
    # Keep the root in the listing but never prove access to a partial render.
    try:
        parser.feed(html)
        parser.close()
    except (ValueError, AssertionError):
        return "\0"
    if parser.hidden:
        return "\0"
    return "\n".join(
        line.rstrip() for line in parser.out.getvalue().splitlines() if line.strip()
    ).strip()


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


class _VisibleArticle(_Article):
    def handle_startendtag(self, tag, attrs):
        # A slash on an HTML start tag cannot close a hidden subtree.
        if tag != "svg":
            self.handle_starttag(tag, attrs)

    def _hide(self, tag, fields) -> bool:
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
        return bool(self.hidden)


_HEADINGS = {"h1", "h2", "h3", "h4", "h5", "h6"}
_CLOSES_P = (_BLOCKS - {"br"}) | {
    "center",
    "details",
    "dialog",
    "fieldset",
    "form",
    "hgroup",
    "menu",
    "search",
}
_P_SCOPE = _SKIP | {"button"}
_REQUIRES_P_END = {"a", "audio", "del", "ins", "map", "noscript", "video"}
_OPTIONAL_ITEMS = {"li", "dt", "dd", "th", "td", "tr", "thead", "tbody", "tfoot", "option"}
_ITEM_CONTAINERS = {"ul", "ol", "menu", "dl", "table", "select", "tbody", "thead", "tfoot", "tr"}
MAX_HTML_SECTIONS = 10_000


class _FileArticle(_VisibleArticle):
    _blocks = _BLOCKS | _CLOSES_P | {"summary", "option", "button", "label", "input"}

    def __init__(self):
        super().__init__()
        self.parts: list[tuple[str | None, str]] = []
        self.parents: list[str] = []
        self.heading = self.has_text = False
        self.sections = 0

    def flush(self) -> None:
        from .local_files import _fit

        lines = (line.strip() for line in self.out.getvalue().splitlines())
        body = "\n".join(line for line in lines if line)
        if not self.parts:
            body = body.lstrip("\ufeff").lstrip()
        if body:
            # Bound section count before passing the parsed file to the connector.
            if self.heading or not self.parts:
                self.sections += 1
                if self.sections > MAX_HTML_SECTIONS:
                    raise ValueError
            if self.heading:
                body = " ".join(body.split())
            self.parts.append((_fit(body) if self.heading else None, body))
        self.out = StringIO()
        self.heading = self.has_text = False

    def handle_starttag(self, tag, attrs):
        # A block closes a hidden paragraph, except inside a button or skipped content.
        if self.hidden and self.hidden[-1] == "p":
            if tag in _CLOSES_P:
                self.hidden.pop()
            elif tag in _P_SCOPE or (self.parents and self.parents[-1] == tag):
                self.hidden.append(tag)
                return
        if self._hide(tag, {key: value or "" for key, value in reversed(attrs)}):
            return
        # Skip metadata elements individually. With optional head and body
        # tags, even plain text after the title starts the body.
        if tag in {"title", "noframes", "nav", "footer"}:
            self.hidden.append(tag)
            return
        # A new block also ends a heading whose closing tag was omitted.
        if tag in _HEADINGS or (self.heading and self.has_text and tag in _BLOCKS and tag != "br"):
            self.flush()
            self.heading = tag in _HEADINGS
        super().handle_starttag(tag, attrs)
        if not self.hidden and tag not in _VOID and tag != "p":
            self.parents.append(tag)

    def handle_endtag(self, tag):
        if not self.hidden or self.hidden == ["p"]:
            # A container can end both the item and its last paragraph.
            if tag in _ITEM_CONTAINERS:
                while (
                    self.parents and self.parents[-1] in _OPTIONAL_ITEMS and self.parents[-1] != tag
                ):
                    self.parents.pop()
            if self.parents and self.parents[-1] == tag:
                self.parents.pop()
                if self.hidden and tag not in _REQUIRES_P_END:
                    self.hidden.pop()
        if not self.hidden and self.heading and tag in _HEADINGS:
            self.flush()
        super().handle_endtag(tag)

    def handle_data(self, data):
        if self.heading and not self.hidden and data.strip():
            self.has_text = True
        super().handle_data(data)


def file_parts(data: bytes) -> list[tuple[str | None, str]]:
    from .local_files import _CONTROLS

    if b"\0" in data:
        raise ValueError
    page = _FileArticle()
    page.feed(data.decode("utf-8-sig").translate(_CONTROLS))
    page.close()
    if page.hidden and page.hidden != ["p"]:
        raise ValueError
    page.flush()
    return page.parts
