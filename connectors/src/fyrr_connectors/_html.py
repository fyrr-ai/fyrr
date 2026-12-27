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
    def __init__(self):
        super().__init__()
        self.out = StringIO()
        self.hidden: list[str] = []

    def handle_starttag(self, tag, attrs):
        if tag in _SKIP:
            self.hidden.append(tag)
        elif not self.hidden and tag in _BLOCKS:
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
        elif tag in _BLOCKS:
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


class _FileArticle(_VisibleArticle):
    def __init__(self):
        super().__init__()
        self.parts: list[tuple[str | None, str]] = []
        self.heading = self.in_head = False

    def flush(self) -> None:
        from .local_files import _fit

        lines = (line.strip() for line in self.out.getvalue().splitlines())
        body = "\n".join(line for line in lines if line)
        if not self.parts:
            body = body.lstrip("\ufeff").lstrip()
        if body:
            if self.heading:
                body = " ".join(body.split())
            self.parts.append((_fit(body) if self.heading else None, body))
        self.out = StringIO()
        self.heading = False

    def handle_starttag(self, tag, attrs):
        if self._hide(tag, {key: value or "" for key, value in reversed(attrs)}):
            return
        if tag == "head":
            self.in_head = True
        elif tag == "body" or tag in _BLOCKS:
            self.in_head = False  # The closing head tag is optional.
        if tag in {"title", "nav", "footer"}:
            self.hidden.append(tag)
            return
        # A new block also ends a heading whose closing tag was omitted.
        if tag in _HEADINGS or (self.heading and tag in _BLOCKS and tag != "br"):
            self.flush()
            self.heading = tag in _HEADINGS
        super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if not self.hidden and tag == "head":
            self.in_head = False
        if not self.hidden and self.heading and tag in _HEADINGS:
            self.flush()
        super().handle_endtag(tag)

    def handle_data(self, data):
        if not self.in_head:
            super().handle_data(data)


def file_parts(data: bytes) -> list[tuple[str | None, str]]:
    from .local_files import _CONTROLS

    if b"\0" in data:
        raise ValueError
    page = _FileArticle()
    page.feed(data.decode("utf-8-sig").translate(_CONTROLS))
    page.close()
    if page.hidden:
        raise ValueError
    page.flush()
    return page.parts
