"""Anonymous snapshots of explicitly selected HTML pages."""

import re
from collections.abc import Iterator
from http.cookiejar import DefaultCookiePolicy
from io import StringIO
from urllib.parse import quote

from .. import _http
from .._delegated import PublicSnapshot
from .._html import _Article
from .._snapshot import Document
from .._snapshot_http import client
from ..versions import SDK_VERSION
from .config import Scope, Settings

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
_BLOCKED = re.compile(r"\b(?:noindex|none|nosnippet|noarchive|max-snippet\s*:\s*0)\b", re.I)


def _blocked(value: str) -> bool:
    # The value in max-image-preview:none only restricts image previews.
    rules = re.sub(r"\bmax-image-preview\s*:\s*none\b", "", value, flags=re.I)
    return bool(_BLOCKED.search(rules))


def _check_type(value: str) -> None:
    if not re.fullmatch(
        r'text/html(?:\s*;\s*charset\s*=\s*(?:"utf-8"|utf-8))?', value.strip(), re.I
    ):
        raise ValueError("web_content_type_invalid")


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
                self.blocked |= _blocked(content)
            if fields.get("charset", "utf-8").lower() != "utf-8":
                raise ValueError("web_charset_invalid")
            if fields.get("http-equiv", "").strip().lower() == "content-type":
                _check_type(content)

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


def _reject_redirect(response, **kwargs):
    # Even with redirects disabled, requests reads the body to prepare Response.next.
    if response.is_redirect:
        response.close()
        raise ValueError("http_failure")


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(session, url, *, _retry):
    with _http.response(session, "GET", url) as response:
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        headers = response.headers
        if (
            "Content-Range" in headers
            or headers.get("Content-Encoding", "identity").lower() != "identity"
        ):
            raise ValueError("web_page_invalid")
        if _blocked(headers.get("X-Robots-Tag", "")):
            return None
        _check_type(headers.get("Content-Type", ""))
        return _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit"))


class Web(PublicSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        headers = {
            "Accept": "text/html",
            "Accept-Encoding": "identity",
            "User-Agent": f"FyrrBot/{SDK_VERSION}",
        }
        with client(self.context.settings.api_endpoint, headers) as api:
            api.session.trust_env = False
            api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            api.session.hooks["response"].append(_reject_redirect)
            for path in self.context.scope.paths:
                url = api.origin + quote(path)
                data = _download(api.session, url)
                if data is None:
                    continue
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
                yield Document(
                    root_id="web:" + path,
                    source_type="web-page",
                    source_uri=url,
                    title=" ".join(page.title.getvalue().split()) or path,
                    text=body,
                )
