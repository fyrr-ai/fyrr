"""Extract article text without loading embedded or linked resources."""

import re
from collections import Counter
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

    @staticmethod
    def _is_hidden(tag, fields) -> bool:
        return tag not in _VOID and (
            tag == "svg"
            or "hidden" in fields
            or "data-nosnippet" in fields
            or fields.get("aria-hidden", "").strip().lower() == "true"
            or _HIDDEN_STYLE.search(fields.get("style", "")) is not None
        )

    def _hide(self, tag, fields) -> bool:
        if self.hidden:
            # Nested elements with the same tag must not end the outer suppression.
            if tag == self.hidden[-1]:
                self.hidden.append(tag)
        elif self._is_hidden(tag, fields):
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
_EMBEDDED = {"button", "object", "marquee", "applet"}
_ROW_GROUPS = {"tbody", "thead", "tfoot"}
_ROWS = _ROW_GROUPS | {"tr"}
_P_PARENTS = (_CLOSES_P | _EMBEDDED | _ROW_GROUPS | {"summary", "body", "html"}) - _VOID - {"p"}
# Each optional end tag can be implied by a sibling start or a parent end.
_OPTIONAL = {
    "p": (_CLOSES_P | _ROW_GROUPS, _P_PARENTS),
    "li": ({"li"}, {"ul", "ol", "menu"}),
    **dict.fromkeys(("dt", "dd"), ({"dt", "dd"}, {"dl"})),
    "option": ({"option", "optgroup"}, {"select", "datalist", "optgroup"}),
    "optgroup": ({"optgroup"}, {"select"}),
    **dict.fromkeys(("td", "th"), (_ROWS | {"td", "th"}, _ROWS | {"table"})),
    "tr": (_ROWS, _ROW_GROUPS | {"table"}),
    **dict.fromkeys(_ROW_GROUPS, (_ROW_GROUPS, {"table"})),
    **dict.fromkeys(("rt", "rp"), ({"rt", "rp"}, {"ruby"})),
}
_SCOPE = _SKIP | _EMBEDDED | {"svg", "math"}
_SCOPE.update(*(parents for item, (_, parents) in _OPTIONAL.items() if item != "p"))
MAX_HTML_SECTIONS = 10_000


class _FileArticle(_VisibleArticle):
    _blocks = _BLOCKS | _CLOSES_P | {"summary", "option", "button", "label", "input"}

    def __init__(self):
        super().__init__()
        self.parts: list[tuple[str | None, str]] = []
        self.parents: list[str] = []
        self.open_blocks: Counter[str] = Counter()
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
        while self.hidden and (rule := _OPTIONAL.get(self.hidden[-1])) and tag in rule[0]:
            self.hidden.pop()
        # Inside a template or another element with a required end tag,
        # an optional item cannot end the suppression.
        if self.hidden and tag in _OPTIONAL and self.hidden[-1] not in _OPTIONAL:
            return
        # Skip metadata elements individually. With optional head and body
        # tags, even plain text after the title starts the body.
        if (
            (self.hidden and (tag in _SCOPE or tag == self.hidden[-1]))
            or tag in {"title", "noframes", "nav", "footer"}
            or self._is_hidden(tag, {key: value or "" for key, value in reversed(attrs)})
        ):
            self.hidden.append(tag)
        if self.hidden:
            return
        # A new block also ends a heading whose closing tag was omitted.
        if tag in _HEADINGS or (self.heading and self.has_text and tag in _BLOCKS and tag != "br"):
            self.flush()
            self.heading = tag in _HEADINGS
        super().handle_starttag(tag, attrs)
        if not self.hidden and tag in _P_PARENTS:
            self.parents.append(tag)
            self.open_blocks[tag] += 1

    def handle_endtag(self, tag):
        while self.hidden and (rule := _OPTIONAL.get(self.hidden[-1])) and tag in rule[1]:
            if self.hidden == ["p"] and not self.open_blocks[tag]:
                break
            self.hidden.pop()
        # Counts avoid scanning the whole stack for unmatched end tags.
        if not self.hidden and self.open_blocks[tag]:
            while True:
                parent = self.parents.pop()
                self.open_blocks[parent] -= 1
                if parent == tag:
                    break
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
    if any(tag not in _OPTIONAL for tag in page.hidden):
        raise ValueError
    page.flush()
    return page.parts
