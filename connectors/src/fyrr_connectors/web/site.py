"""One anonymous site. Check each target before sending a request."""

import gzip
import re
import socket
import time
import zlib
from contextlib import closing
from datetime import UTC, datetime
from email.utils import formatdate
from fnmatch import fnmatchcase
from io import BytesIO
from ipaddress import IPv6Network, ip_address
from urllib.parse import quote, unquote, urljoin, urlsplit

import requests
from urllib3.exceptions import HTTPError

from .. import _http, _xml
from ..versions import SDK_VERSION
from .config import valid_path

_UNICAST = IPv6Network("2000::/3")
_BLOCKED = re.compile(r"\b(?:noindex|none|nosnippet|noarchive|max-snippet\s*:\s*0)\b", re.I)


def blocked(value: str) -> bool:
    # The value in max-image-preview:none only restricts image previews.
    rules = re.sub(r"\bmax-image-preview\s*:\s*none\b", "", value, flags=re.I)
    return bool(_BLOCKED.search(rules))


def check_type(value: str) -> None:
    if not re.fullmatch(
        r'text/html(?:\s*;\s*charset\s*=\s*(?:"utf-8"|utf-8))?', value.strip(), re.I
    ):
        raise ValueError("web_content_type_invalid")


def encoded(path: str) -> str:
    return quote(path, safe="%?/:@!$&'()*+,;=")


def _target(path: str) -> str:
    # Only the query of a child sitemap follows a literal "?". Send it as it was given.
    path, mark, query = path.partition("?")
    return encoded(path) + mark + query


def _decoded(path: str) -> str:
    # Keep escaped URI delimiters distinct from their literal spellings.
    def protect(match):
        if chr(int(match[1], 16)) in "%:/?#[]@!$&'()*+,;=":
            return "%25" + match[1].upper()
        return match[0]

    return unquote(re.sub(r"%([0-9a-fA-F]{2})", protect, path), errors="strict")


def _robots(data: bytes):
    # Combine groups for the exact product token, falling back to the wildcard.
    groups: dict[str, list[tuple[int, bool, str]]] = {}
    agents: set[str] = set()
    in_rules = False
    for line in data.decode("utf-8-sig", "replace").splitlines():
        field, sep, value = line.partition("#")[0].partition(":")
        field, value = field.strip().lower(), value.strip()
        if not sep:
            continue
        if field == "user-agent":
            if in_rules:
                agents.clear()
                in_rules = False
            if value.lower() in ("fyrrbot", "*"):
                agents.add(value.lower())
        elif field in ("allow", "disallow"):
            in_rules = True
            for agent in agents:
                rules = groups.setdefault(agent, [])
                if value.startswith("/"):
                    # Quote each literal separately so only robots '*' is a glob operator.
                    try:
                        parts = [encoded(_decoded(p)) for p in value.removesuffix("$").split("*")]
                    except UnicodeDecodeError:
                        continue
                    rule = "*".join(parts)
                    pattern = rule if value.endswith("$") else rule + "*"
                    rules.append((len(rule), field == "allow", pattern.replace("?", "[?]")))
    # Most specific first. Allow wins ties.
    return sorted(groups.get("fyrrbot", groups.get("*", [])), reverse=True)


def _lastmod(value: str) -> float | None:
    try:
        value = value.strip()
        date = datetime.fromisoformat(value)
        if len(value) == 10:
            # A day without a time can include edits after this morning's sync.
            date = date.replace(hour=23, minute=59, second=59)
        if date.tzinfo is None:
            date = date.replace(tzinfo=UTC)
        return date.timestamp()
    except (ValueError, OverflowError, OSError):
        return None


def _destinations(origin):
    # Only the explicitly configured HTTP test fixture can use loopback.
    if origin.scheme == "http":
        return [origin.netloc]
    answers = socket.getaddrinfo(origin.hostname, origin.port or 443, type=socket.SOCK_STREAM)
    destinations = []
    for *_, address in answers:
        ip = ip_address(address[0])
        if (
            not ip.is_global
            or ip.is_multicast
            or (ip.version == 6 and (ip not in _UNICAST or ip.sixtofour or ip.teredo))
        ):
            raise ValueError("web_destination")
        host = f"[{ip}]" if ip.version == 6 else str(ip)
        destinations.append(host + (f":{origin.port}" if origin.port else ""))
    return destinations


class Site:
    remaining = 512 << 20
    requests_left = _http.MAX_PAGES
    xml_left = 64 << 20
    earliest_checked = float("inf")

    def __init__(self, origin, scope):
        self.origin = urlsplit(origin)
        self.scope = scope
        self.validators: dict[str, str] = {}
        self.deadline = time.monotonic() + 600

    def _path(self, url, kind="page"):
        if re.search(r"[\x00-\x1f\x7f-\x9f]", url):
            return None
        try:
            target = urlsplit(url)
        except ValueError:
            raise ValueError("web_sitemap_invalid") from None
        if not target.scheme or not target.netloc:
            raise ValueError("web_sitemap_invalid")
        if (
            target.scheme != self.origin.scheme
            or target.netloc.lower() != self.origin.netloc.lower()
            or (target.query and kind != "map")
        ):
            return None
        if re.search(r"%(?![0-9a-fA-F]{2})|%25", target.path):
            return None
        try:
            path = _decoded(target.path or "/")
            _decoded(target.query)
        except UnicodeDecodeError:
            return None
        if not valid_path(path, discovered=True):
            return None
        if kind == "robots" or any(
            path == p or path.startswith(p.rstrip("/") + "/") for p in self.scope.prefixes
        ):
            return path + ("?" + target.query if target.query else "")
        return None

    def _check_budget(self):
        if self.requests_left <= 0:
            raise ValueError("request_limit")
        if time.monotonic() >= self.deadline:
            raise ValueError("web_run_limit")

    def _send(self, path, headers):
        # Check the whole answer before connecting. Keep the DNS name for SNI and TLS.
        self._check_budget()
        for destination in _destinations(self.origin):
            self._check_budget()
            self.requests_left -= 1
            url = f"{self.origin.scheme}://{destination}{_target(path)}"
            request = requests.Request("GET", url, headers=headers).prepare()
            try:
                return self.adapter.send(request, stream=True, timeout=(10, 30))
            except requests.ConnectionError as error:
                if not _http.unsent(error):
                    raise
        raise requests.ConnectionError

    @_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
    def _get(self, path, kind, validator, *, _retry):
        origin = self.origin
        headers = {
            "Host": origin.netloc,
            "User-Agent": f"FyrrBot/{SDK_VERSION}",
            "Accept-Encoding": "identity",
            "Accept": "text/html" if kind == "page" else "*/*",
        }
        if validator:
            headers["If-None-Match" if validator.endswith('"') else "If-Modified-Since"] = validator
        # The adapter sends one request, without session cookies, proxies, netrc or redirect reads.
        with self._send(path, headers) as response:
            status, fields = response.status_code, response.headers
            if kind == "robots" and 400 <= status < 500 and status != 429:
                return status, fields, b""
            if response.is_redirect or (
                kind == "page" and self.scope.sitemap and status in (404, 410)
            ):
                return status, fields, b""
            if validator and status == 304:
                return status, fields, None if blocked(fields.get("X-Robots-Tag", "")) else b""
            if status != 200:
                if status == 403:
                    # Do not let the generic quota check read an untrusted error body.
                    error = ValueError("http_failure")
                    vars(error)["status"] = status
                    raise error
                return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
            encoding = fields.get("Content-Encoding", "identity").lower()
            compressed = kind == "map" and encoding == "gzip"
            if "Content-Range" in fields or (encoding != "identity" and not compressed):
                raise ValueError("web_page_invalid")
            if kind == "page":
                if blocked(fields.get("X-Robots-Tag", "")):
                    return status, fields, None
                check_type(fields.get("Content-Type", ""))
            response.raw.enforce_content_length = True
            body = bytearray()
            try:
                for chunk in response.raw.stream(64 << 10, decode_content=False):
                    self.remaining -= len(chunk)
                    if self.remaining < 0 or time.monotonic() >= self.deadline:
                        raise ValueError("web_run_limit")
                    if len(body) + len(chunk) > _http.MAX_RESPONSE:
                        raise ValueError("response_limit")
                    body.extend(chunk)
            except HTTPError:
                raise requests.RequestException from None
            if kind == "map" and (compressed or path.partition("?")[0].endswith(".gz")):
                try:
                    with gzip.GzipFile(fileobj=BytesIO(body)) as stream:
                        data = stream.read(
                            min(_http.MAX_RESPONSE, self.remaining, self.xml_left) + 1
                        )
                except (EOFError, OSError, zlib.error):
                    raise ValueError("web_gzip_invalid") from None
                self.remaining -= len(data)
                if self.remaining < 0 or len(data) > _http.MAX_RESPONSE:
                    raise ValueError("response_limit")
                return status, fields, data
            return status, fields, bytes(body)

    def fetch(self, path, kind, visited, modified=None):
        chain = []
        for _ in range(6):
            if path in chain:
                break
            chain.append(path)
            name = encoded(_decoded(path))
            allowed = kind == "robots" or next(
                (allow for _, allow, pattern in self.rules if fnmatchcase(name, pattern)),
                True,
            )
            if path in visited:
                # Count cached redirects against this entry's own allowance.
                if target := visited[path]:
                    path, modified = target, None
                    continue
                return chain, None, {}, None
            if not allowed:
                if kind == "page":
                    return None
                raise ValueError("web_sitemap_invalid")
            visited[path] = None
            validator = None
            if (
                kind == "page"
                and self.since
                and "web:" + path in self.known
                and self.validators.get(path) != ""
            ):
                if modified is not None:
                    if modified < self.since:
                        return chain, 304, {}, b""
                    self.earliest_checked = min(self.earliest_checked, modified)
                validator = self.validators.get(path) or formatdate(self.since - 1, usegmt=True)
            try:
                status, headers, data = self._get(path, kind, validator)
            except ValueError as error:
                if kind != "page" or (
                    getattr(error, "status", None)
                    not in (204, 206, 301, 302, 303, 307, 308, 403, 404, 410)
                    and str(error)
                    not in ("web_page_invalid", "web_content_type_invalid", "response_limit")
                ):
                    raise
                # A failure without a status is a page that answered with 200.
                status = 0 if hasattr(error, "status") else 200
                return chain, status, {}, error.with_traceback(None)
            if status in (200, 304) or status >= 400:
                return chain, status, headers, data
            if kind == "page" and not self.scope.sitemap:
                break
            try:
                location = headers["Location"].encode("latin1").decode("utf-8")
                path = self._path(urljoin(self.origin.geturl() + _target(path), location), kind)
            except ValueError:
                path = None
            if not path:
                if kind != "page":
                    raise ValueError("web_destination")
                break
            visited[chain[-1]] = path
            modified = None
        else:
            # Only the starting address exhausted its redirect allowance.
            if kind == "page":
                return chain[:1], 0, {}, ValueError("http_failure")
        if kind != "page":
            raise ValueError("http_failure")
        visited[chain[-1]] = None
        return chain, 0, {}, ValueError("http_failure")

    def _map(self, path, pages, *, index=True):
        _, _, _, data = self.fetch(path, "map", {})
        self.xml_left -= len(data)
        if self.xml_left < 0:
            raise ValueError("web_run_limit")
        tree = _xml.parse(data, "web")
        ns = "{http://www.sitemaps.org/schemas/sitemap/0.9}" if tree.tag.startswith("{") else ""
        children = index and tree.tag == ns + "sitemapindex"
        if not len(tree) or (not children and tree.tag != ns + "urlset"):
            raise ValueError("web_sitemap_invalid")
        for entry in tree:
            loc = entry.findall(ns + "loc")
            if entry.tag != ns + ("sitemap" if children else "url") or len(loc) != 1 or len(loc[0]):
                raise ValueError("web_sitemap_invalid")
            target = self._path((loc[0].text or "").strip(), "map" if children else "page")
            if children:
                if not target:
                    raise ValueError("web_destination")
                self._map(target, pages, index=False)
            elif target:
                modified = _lastmod(entry.findtext(ns + "lastmod", ""))
                # Conflicting duplicate dates cannot justify skipping a page.
                pages[target] = modified if pages.get(target, modified) == modified else None
                if len(pages) > 2048:
                    raise ValueError("web_page_limit")

    def pages(self, known, since):
        self.known, self.since = known, since
        with closing(requests.adapters.HTTPAdapter()) as adapter:
            self.adapter = adapter
            if self.origin.scheme == "https":
                adapter.poolmanager.connection_pool_kw.update(
                    server_hostname=self.origin.hostname, assert_hostname=self.origin.hostname
                )
            _, _, _, data = self.fetch("/robots.txt", "robots", {})
            self.rules = _robots(data)
            paths: dict[str, float | None] = dict.fromkeys(self.scope.paths or ())
            if self.scope.sitemap:
                self._map(self.scope.sitemap, paths)
                if not paths:
                    raise ValueError("web_sitemap_empty")
            visited: dict[str, str | None] = {}
            for path, modified in paths.items():
                if result := self.fetch(path, "page", visited, modified):
                    yield result
