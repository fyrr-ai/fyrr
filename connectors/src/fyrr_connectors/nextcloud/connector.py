"""Files in a Nextcloud WebDAV collection or tree."""

import re
from base64 import b64encode
from collections.abc import Iterator
from functools import partial
from typing import NamedTuple, Self
from urllib.parse import quote, unquote
from xml.etree.ElementTree import Element

from .. import _http
from .._delegated import FILE_SCAN_FAILURES, FileProfiles
from .._file_scan import BlockedFile, FileScan
from .._files import FORMATS, require_documents
from .._item_scan import ItemError
from .._profiles import Principal
from .._snapshot import MAX_ENTRIES, File
from .._snapshot_http import client
from .._xml import parse
from ..validate import MAX_URI_BYTES
from .config import Scope, Settings

MAX_DEPTH = 100
_D = "{DAV:}"
_OC = "{http://owncloud.org/ns}"
_NC = "{http://nextcloud.org/ns}"
_MOUNT = _NC + "is-mount-root"
_COUNTS = {_NC + "contained-file-count", _NC + "contained-folder-count"}
_FIELDS = {_D + "getetag", _OC + "id", _OC + "size", _OC + "permissions", _D + "resourcetype"}
_QUERY = b"""<d:propfind xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns"
 xmlns:nc="http://nextcloud.org/ns"><d:prop>
 <d:resourcetype/><d:getetag/><oc:id/><oc:size/><oc:permissions/>
 <nc:contained-file-count/><nc:contained-folder-count/>
</d:prop></d:propfind>"""
_TREE_QUERY = _QUERY.replace(b"<oc:id/>", b"<oc:id/><nc:is-mount-root/>")


class _Folder(NamedTuple):
    path: str
    identity: str | None = None
    mounted: bool = False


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


def _properties(
    response: Element, tree: bool, personal_child: bool
) -> tuple[dict[str, Element], bool]:
    good: dict[str, Element] = {}
    missing = denied = False
    for stat in response.findall(_D + "propstat"):
        fields = _children(stat)
        if fields.keys() != {_D + "status", _D + "prop"}:
            raise ValueError("nextcloud_propstat_invalid")
        status = _text(fields[_D + "status"])
        props = _children(fields[_D + "prop"])
        if personal_child and status.startswith("HTTP/1.1 403 ") and props:
            denied = True
            continue
        if status.startswith(("HTTP/1.1 401 ", "HTTP/1.1 403 ")):
            raise ValueError("nextcloud_propstat_failed")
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
            raise ValueError("nextcloud_listing_incomplete")
    if denied:
        return good, True
    required = _FIELDS | {_MOUNT} if tree else _FIELDS
    if good.keys() not in (required, required | _COUNTS) or (missing and good.keys() != required):
        raise ValueError("nextcloud_properties_invalid")
    return good, False


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _request(api, method, path, *, _retry, **kwargs):
    api.pages += 1
    if api.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    with api.session.request(
        method, api.origin + path, timeout=(10, 30), stream=True, allow_redirects=False, **kwargs
    ) as response:
        if response.status_code in (409, 412, 423):
            raise ItemError("nextcloud_file_changed")
        if response.status_code == 408:
            raise ValueError("transport_failure")
        if response.status_code == 206:
            raise ItemError("nextcloud_partial_response")
        if (
            _retry.policy.retryable(response.status_code)
            or response.status_code in (403, 404)
            or (method == "GET" and response.status_code != 200)
        ):
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        if method == "PROPFIND" and response.status_code != 207:
            raise ValueError("http_failure")
        headers = response.headers
        if "Content-Range" in headers or headers.get("Content-Encoding", "identity") != "identity":
            raise ItemError("nextcloud_partial_response")
        limit = (
            ValueError("nextcloud_xml_limit")
            if method == "PROPFIND"
            else ItemError("response_limit")
        )
        return _http.read_body(response, _http.MAX_RESPONSE, limit), headers


def _files(
    api, current: _Folder, scope: Scope, ids: set[str], primary: dict[str, str] | None
) -> tuple[list[tuple[str, str, str, int]], list[_Folder], int]:
    folder = current.path
    personal = primary is not None
    data, headers = _request(
        api,
        "PROPFIND",
        quote(folder),
        data=_TREE_QUERY if scope.include_subfolders else _QUERY,
        headers={"Depth": "1", "Content-Type": "application/xml"},
    )
    # A DAV file takes 15 elements, plus the mount flag in tree mode.
    page = parse(data, "nextcloud", max_entries=200_000)
    if (
        page.tag != _D + "multistatus"
        or "Link" in headers
        or (page.text or "").strip()
        or any((node.tail or "").strip() for node in page.iter())
    ):
        raise ValueError("nextcloud_listing_invalid")
    children = []
    paths: set[str] = set()
    expected = None
    files = []
    file_count = folder_count = denied_unknown = 0
    for response in page:
        hrefs = response.findall(_D + "href")
        if (
            response.tag != _D + "response"
            or (response.text or "").strip()
            or len(hrefs) != 1
            or len(response) != 1 + len(response.findall(_D + "propstat"))
        ):
            raise ValueError("nextcloud_response_invalid")
        href = _text(hrefs[0])
        # Decode once for scope and duplicate checks, even for an unusable file.
        path = unquote(href, errors="surrogateescape")
        invalid = re.search(r"[?#]|%(?![0-9a-fA-F]{2})|%2[fF]", href) or re.search(
            r"[\udc80-\udcff]", path
        )
        props, denied = _properties(response, scope.include_subfolders, personal and path != folder)
        resource_type = props.get(_D + "resourcetype")
        kind = _children(resource_type) if resource_type is not None else None
        if kind and (kind.keys() != {_D + "collection"} or _text(kind[_D + "collection"])):
            raise ValueError("nextcloud_type_invalid")
        key = path.removesuffix("/")
        if key in paths:
            raise ValueError("nextcloud_listing_incomplete")
        paths.add(key)
        if not path.startswith(folder):
            raise ValueError("nextcloud_out_of_scope")
        name = (key if kind is None or kind else path).removeprefix(folder)
        if path != folder:
            if kind is None:
                # Only a personal denial can omit the type. Do not infer it from the href.
                denied_unknown += 1
            elif kind:
                folder_count += 1
            else:
                file_count += 1
            if denied:
                # A child with a refused property counts, but proves no access.
                if invalid or name in ("", ".", "..") or "/" in name:
                    raise ValueError("nextcloud_href_invalid")
                continue
        mount = _text(props.pop(_MOUNT)) if scope.include_subfolders else "false"
        if mount not in ("true", "false"):
            raise ValueError("nextcloud_listing_invalid")
        mounted = mount == "true"
        identity = _text(props[_OC + "id"])
        if primary is not None and path != folder:
            # One reader can receive a folder and a second mount of a child.
            # Ignore unrelated paths before they can claim the shared ID.
            source_id = primary.get(name + "/" if kind else name)
            if source_id is None or (mounted and identity != source_id):
                continue
        etag = _text(props[_D + "getetag"])
        # A folder nobody has opened yet reports a negative size.
        size = 0 if kind else _number(props[_OC + "size"])
        permissions = _text(props[_OC + "permissions"])
        if (
            not re.fullmatch(r"[0-9]{8}[a-zA-Z0-9_-]{1,120}", identity)
            or not re.fullmatch(r'"[a-zA-Z0-9._-]{1,128}"', etag)
            or not re.fullmatch(r"[SRMGDNVWCK]+", permissions)
        ):
            raise ValueError("nextcloud_listing_invalid")
        # Each child has one path component. Local path uniqueness and global IDs
        # prevent aliases, even if a collection links back to a distant ancestor.
        if path == folder and current.identity is not None:
            if identity != current.identity or mounted != current.mounted:
                raise ValueError("nextcloud_listing_incomplete")
        elif identity in ids:
            raise ValueError("nextcloud_listing_incomplete")
        ids.add(identity)
        if kind and props.keys() >= _COUNTS:
            counts = (
                _number(props[_NC + "contained-file-count"]),
                _number(props[_NC + "contained-folder-count"]),
            )
            if invalid:
                raise ValueError("nextcloud_href_invalid")
            if "G" not in permissions and (not personal or path == folder):
                raise ValueError("nextcloud_entry_invalid")
            if path == folder:
                # Only this listing's counts describe its children. The parent
                # may have been listed before a concurrent upload or removal.
                expected = counts
                continue
        elif kind or props.keys() != _FIELDS:
            raise ValueError("nextcloud_type_invalid")
        if kind and personal and "G" not in permissions:
            continue
        if (
            invalid
            or "G" not in permissions
            or name in ("", ".", "..")
            or re.search(r"[/\\\x00-\x1f\x7f-\x9f]|%(?:25|2[eEfF]|5[cC])", name)
        ):
            if kind:
                raise ValueError("nextcloud_out_of_scope")
            files.append((identity, "", etag, size))
            continue
        if mounted and not (personal and "S" in permissions):
            continue
        if kind:
            if scope.include_subfolders:
                children.append(_Folder(key + "/", identity, mounted))
        elif name.lower().endswith((".txt", ".md")) or (
            scope.include_documents and name.lower().endswith(FORMATS)
        ):
            files.append((identity, name, etag, size))
    entries = file_count + folder_count + denied_unknown
    if (
        expected is None
        or entries != sum(expected)
        or file_count > expected[0]
        or folder_count > expected[1]
    ):
        raise ValueError("nextcloud_listing_incomplete")
    return files, children, entries


def _read(api, path: str, etag: str, size: int, personal: bool) -> bytes | None:
    try:
        data, headers = _request(api, "GET", path, headers={"If-Match": etag})
    except ValueError as error:
        if personal and getattr(error, "status", 0) in (403, 404):
            return None
        raise
    if headers.get("ETag") != etag or len(data) != size:
        raise ItemError("nextcloud_file_changed")
    return data


class Nextcloud(FileProfiles[Settings, Scope], FileScan[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _scan_failures = FILE_SCAN_FAILURES | {
        "nextcloud_doctype",
        "nextcloud_xml_invalid",
        "nextcloud_properties_invalid",
        "nextcloud_propstat_invalid",
        "nextcloud_fields_invalid",
        "nextcloud_field_invalid",
        "nextcloud_number_invalid",
        "nextcloud_tree_limit",
        "nextcloud_type_invalid",
        "nextcloud_listing_invalid",
        "nextcloud_listing_incomplete",
        "nextcloud_response_invalid",
        "nextcloud_partial_response",
        "nextcloud_file_changed",
    }
    _source_user: str | None = None
    _paths: dict[str, dict[str, str]] | None = None

    def _delegate(self, profile: Principal) -> Self:
        # Compare the published URI, but always read through the reader's own DAV path.
        delegate = super()._delegate(profile)
        delegate._source_user = self.context.settings.username
        delegate._paths = self._paths
        return delegate

    def _tree(
        self, api, base: str, personal: bool
    ) -> Iterator[tuple[str, tuple[str, str, str, int]]]:
        scope = self.context.scope
        if scope.include_subfolders and self.context.settings.profiles:
            self._paths = {}
        pending = [_Folder(base)]
        ids: set[str] = set()
        while pending:
            current = pending.pop()
            relative = current.path.removeprefix(base)
            primary = self._paths[relative] if personal and self._paths is not None else None
            try:
                files, children, entries = _files(api, current, scope, ids, primary)
            except ValueError as error:
                denied = getattr(error, "status", 0) in (403, 404) or str(error) in (
                    "nextcloud_entry_invalid",
                    "nextcloud_propstat_failed",
                    "nextcloud_xml_limit",
                )
                if personal and relative and denied:
                    continue
                raise
            self._listed(entries)
            if (self._entries or 0) > MAX_ENTRIES or (
                children and relative.count("/") >= MAX_DEPTH
            ):
                raise ValueError("nextcloud_tree_limit")
            if not personal and self._paths is not None:
                names = {name: identity for identity, name, _, _ in files if name}
                for child in children:
                    assert child.identity is not None
                    names[child.path.removeprefix(current.path)] = child.identity
                self._paths[relative] = names
            pending.extend(reversed(children))
            for entry in files:
                yield relative, entry

    def documents(self) -> Iterator[File]:
        settings = self.context.settings
        scope = self.context.scope
        if scope.include_documents:
            require_documents()

        def folder(user: str) -> str:
            return f"/remote.php/dav/files/{user}/" + (scope.folder + "/" if scope.folder else "")

        base = folder(settings.username)
        published = folder(self._source_user or settings.username)
        credentials = f"{settings.username}:{settings.app_password.reveal()}"
        auth = "Basic " + b64encode(credentials.encode()).decode("ascii")
        headers = {"Authorization": auth, "Accept-Encoding": "identity"}
        with self._session(client(settings.api_endpoint, headers)) as api:
            personal = self._source_user is not None and scope.include_subfolders
            for relative, (identity, name, etag, size) in self._tree(api, base, personal):
                uri = api.origin + quote(published + relative + name)
                if not name or len(uri) > MAX_URI_BYTES:
                    yield BlockedFile(
                        "nextcloud:" + identity,
                        "nextcloud-file",
                        ItemError("nextcloud_entry_invalid"),
                    )
                    continue
                yield File(
                    root_id="nextcloud:" + identity,
                    source_type="nextcloud-file",
                    source_uri=uri,
                    title=name.strip(),
                    project=scope.folder,
                    version=etag,
                    size=size,
                    read=partial(_read, api, quote(base + relative + name), etag, size, personal),
                )
