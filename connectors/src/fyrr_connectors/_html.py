"""Extract article text without loading embedded or linked resources."""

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
