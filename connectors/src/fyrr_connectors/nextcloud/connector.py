"""Direct files in one Nextcloud WebDAV collection."""

import hashlib
import re
from base64 import b64encode
from collections.abc import Iterator
from dataclasses import dataclass, replace
from typing import Self
from urllib.parse import quote, unquote
from xml.etree.ElementTree import Element

from .. import _http
from .._delegated import DelegatedSnapshot
from .._files import FORMATS, file_text, require_documents
from .._profiles import Principal
from .._snapshot import Document
from .._snapshot_http import client
from .._xml import parse
from ..arrow import Upsert
from .config import Scope, Settings

_D = "{DAV:}"
_OC = "{http://owncloud.org/ns}"
_NC = "{http://nextcloud.org/ns}"
_COUNTS = {_NC + "contained-file-count", _NC + "contained-folder-count"}
_FIELDS = {_D + "getetag", _OC + "id", _OC + "size", _OC + "permissions", _D + "resourcetype"}
_QUERY = b"""<d:propfind xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns"
 xmlns:nc="http://nextcloud.org/ns"><d:prop>
 <d:resourcetype/><d:getetag/><oc:id/><oc:size/><oc:permissions/>
 <nc:contained-file-count/><nc:contained-folder-count/>
</d:prop></d:propfind>"""


def _children(node: Element) -> dict[str, Element]:
    fields = {child.tag: child for child in node}
    if len(fields) != len(node) or (node.text or "").strip():
        raise ValueError("nextcloud_fields_invalid")
    return fields


def _text(node: Element) -> str:
    if len(node):
        raise ValueError("nextcloud_field_invalid")
    return node.text or ""


def _number(node: Element) -> int:
    value = _text(node)
    if not re.fullmatch(r"[0-9]{1,20}", value):
        raise ValueError("nextcloud_number_invalid")
    return int(value)


def _properties(response: Element) -> dict[str, Element]:
    good: dict[str, Element] = {}
    missing = False
    for stat in response.findall(_D + "propstat"):
        fields = _children(stat)
        if fields.keys() != {_D + "status", _D + "prop"}:
            raise ValueError("nextcloud_propstat_invalid")
        status = _text(fields[_D + "status"])
        props = _children(fields[_D + "prop"])
        if status == "HTTP/1.1 200 OK" and props and not good:
            good = props
        elif (
            status == "HTTP/1.1 404 Not Found"
            and props.keys() == _COUNTS
            and not missing
            and not any(_text(node) for node in props.values())
        ):
            # Counts are folder properties. SabreDAV reports them missing on files.
            missing = True
        else:
            raise ValueError("nextcloud_propstat_failed")
    if good.keys() not in (_FIELDS, _FIELDS | _COUNTS) or (missing and good.keys() != _FIELDS):
        raise ValueError("nextcloud_properties_invalid")
    return good


def _path(href: str) -> str:
    # Decode once for scope checks. Rebuild the GET path from trusted components.
    if re.search(r"[?#]|%(?![0-9a-fA-F]{2})|%2[fF]", href):
        raise ValueError("nextcloud_href_invalid")
    try:
        return unquote(href, errors="strict")
    except UnicodeDecodeError:
        raise ValueError("nextcloud_href_invalid") from None


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _request(api, method, path, *, _retry, **kwargs):
    api.pages += 1
    if api.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    with api.session.request(
        method, api.origin + path, timeout=(10, 30), stream=True, allow_redirects=False, **kwargs
    ) as response:
        if _retry.policy.retryable(response.status_code):
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        if response.status_code != (207 if method == "PROPFIND" else 200):
            raise ValueError("http_failure")
        headers = response.headers
        if "Content-Range" in headers or headers.get("Content-Encoding", "identity") != "identity":
            raise ValueError("nextcloud_partial_response")
        return _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit")), headers


def _files(api, folder: str, scope: Scope, listed) -> list[tuple[str, str, str, int]]:
    data, headers = _request(
        api,
        "PROPFIND",
        quote(folder),
        data=_QUERY,
        headers={"Depth": "1", "Content-Type": "application/xml"},
    )
    page = parse(data, "nextcloud")
    if (
        page.tag != _D + "multistatus"
        or "Link" in headers
        or (page.text or "").strip()
        or any((node.tail or "").strip() for node in page.iter())
    ):
        raise ValueError("nextcloud_listing_invalid")
    ids: set[str] = set()
    paths: set[str] = set()
    expected = None
    files = []
    file_count = folder_count = 0
    for response in page:
        hrefs = response.findall(_D + "href")
        if (
            response.tag != _D + "response"
            or (response.text or "").strip()
            or len(hrefs) != 1
            or len(response) != 1 + len(response.findall(_D + "propstat"))
        ):
            raise ValueError("nextcloud_response_invalid")
        path = _path(_text(hrefs[0]))
        props = _properties(response)
        kind = _children(props[_D + "resourcetype"])
        identity = _text(props[_OC + "id"])
        etag = _text(props[_D + "getetag"])
        # A folder nobody has opened yet reports a negative size.
        size = 0 if kind else _number(props[_OC + "size"])
        permissions = _text(props[_OC + "permissions"])
        if (
            not re.fullmatch(r"[0-9]{8}[a-zA-Z0-9_-]{1,120}", identity)
            or not re.fullmatch(r'"[a-zA-Z0-9._-]{1,128}"', etag)
            or "G" not in permissions
            or not re.fullmatch(r"[SRMGDNVWCK]+", permissions)
            or identity in ids
            or path.removesuffix("/") in paths
        ):
            raise ValueError("nextcloud_entry_invalid")
        ids.add(identity)
        paths.add(path.removesuffix("/"))
        if (
            kind.keys() == {_D + "collection"}
            and not _text(kind[_D + "collection"])
            and props.keys() >= _COUNTS
        ):
            counts = (
                _number(props[_NC + "contained-file-count"]),
                _number(props[_NC + "contained-folder-count"]),
            )
            if path == folder:
                expected = counts
                continue
            folder_count += 1
            path = path.removesuffix("/")
        elif not kind and props.keys() == _FIELDS:
            file_count += 1
        else:
            raise ValueError("nextcloud_type_invalid")
        name = path.removeprefix(folder)
        if (
            not path.startswith(folder)
            or name in ("", ".", "..")
            or re.search(r"[/\\\x00-\x1f\x7f-\x9f]|%(?:25|2[eEfF]|5[cC])", name)
        ):
            raise ValueError("nextcloud_out_of_scope")
        if not kind and (
            name.lower().endswith((".txt", ".md"))
            or (scope.include_documents and name.lower().endswith(FORMATS))
        ):
            files.append((identity, name, etag, size))
    if expected != (file_count, folder_count):
        raise ValueError("nextcloud_listing_incomplete")
    listed(file_count + folder_count)
    return files


def _read(api, path: str, name: str, etag: str, size: int, limit: int) -> str:
    if size > min(limit, _http.MAX_RESPONSE):
        return "\0"
    data, headers = _request(api, "GET", path, headers={"If-Match": etag})
    if headers.get("ETag") != etag or len(data) != size:
        raise ValueError("nextcloud_file_changed")
    if name.lower().endswith(FORMATS):
        try:
            return file_text(name, data, limit)
        except ValueError as error:
            # A failed worker must not be mistaken for a denied reader.
            raise RuntimeError("document_worker_failed") from error
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return "\0"


@dataclass(frozen=True)
class _File(Document):
    etag: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        change = super().upsert(readers, limit)
        revision = hashlib.sha256((change.source_revision + self.etag).encode()).hexdigest()
        return replace(change, source_revision=revision)


class Nextcloud(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _source_user: str | None = None

    def _delegate(self, profile: Principal) -> Self:
        # Compare the published URI, but always read through the reader's own DAV path.
        delegate = super()._delegate(profile)
        delegate._source_user = self.context.settings.username
        return delegate

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        scope = self.context.scope
        if scope.include_documents:
            require_documents()

        def folder(user: str) -> str:
            return f"/remote.php/dav/files/{user}/{scope.folder}/"

        base = folder(settings.username)
        published = folder(self._source_user or settings.username)
        limit = self.context.limits.document_max_bytes
        credentials = f"{settings.username}:{settings.app_password.reveal()}"
        auth = "Basic " + b64encode(credentials.encode()).decode("ascii")
        headers = {"Authorization": auth, "Accept-Encoding": "identity"}
        with client(settings.api_endpoint, headers) as api:
            for identity, name, etag, size in _files(api, base, scope, self._listed):
                text = _read(api, quote(base + name), name, etag, size, limit)
                if not text.strip():
                    continue
                yield _File(
                    root_id="nextcloud:" + identity,
                    source_type="nextcloud-file",
                    source_uri=api.origin + quote(published + name),
                    title=name.strip(),
                    text=text,
                    project=scope.folder,
                    etag=etag,
                )
