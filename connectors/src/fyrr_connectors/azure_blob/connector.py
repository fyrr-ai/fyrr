"""Flat Azure Blob listings and conditional downloads."""

import hashlib
import re
from collections.abc import Iterator
from email.utils import formatdate
from functools import cached_property, partial
from http.cookiejar import DefaultCookiePolicy
from urllib.parse import quote, unquote
from xml.etree import ElementTree as ET

from .. import _http
from .._delegated import DelegatedFiles
from .._file_scan import BlockedFile, FileScan
from .._files import FORMATS, TEXT, require_documents
from .._item_scan import ItemError
from .._snapshot import File
from .._snapshot_http import OAuthToken, client
from .._xml import parse
from ..config import ConfigError
from ..validate import MAX_URI_BYTES
from .config import Scope, Settings, safe_path


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(api, path, *, _retry, params=None, etag=None):
    headers = {"x-ms-date": formatdate(usegmt=True)}
    if etag:
        headers["If-Match"] = etag
    with api.response("GET", path, _retry, params=params, headers=headers) as response:
        if etag and response.status_code == 403:
            code = response.headers.get("x-ms-error-code")
            if not code:
                data = _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit"))
                try:
                    code = parse(data, "azure_blob").findtext("{*}Code")
                except ValueError:
                    code = None
            if not code or code == "AuthorizationPermissionMismatch":
                raise ItemError("http_failure")
            raise ValueError("http_failure")
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        if (
            "Content-Range" in response.headers
            or response.headers.get("Content-Encoding", "identity").lower() != "identity"
        ):
            raise ItemError("azure_blob_partial_response")
        return _http.read_body(
            response, _http.MAX_RESPONSE, ItemError("response_limit")
        ), response.headers


def _one(parent: ET.Element, tag: str) -> ET.Element:
    elements = parent.findall(tag)
    if len(elements) != 1:
        raise ValueError("azure_blob_page_invalid")
    return elements[0]


def _value(parent: ET.Element, tag: str) -> str:
    element = _one(parent, tag)
    if len(element) or element.attrib:
        raise ValueError("azure_blob_page_invalid")
    return element.text or ""


def _matches_endpoint(origin: str, endpoint: str | None) -> bool:
    if endpoint in (origin, origin + "/"):
        return True
    # Azurite echoes the account in the path even with host-style addressing.
    local = re.fullmatch(r"https://([a-z0-9]{3,24})\.blob\.localhost(?::[0-9]+)?", origin)
    return local is not None and endpoint == f"{origin}/{local[1]}"


def _files(api, scope: Scope, listed) -> Iterator[tuple[str, str, int | None]]:
    params = {"restype": "container", "comp": "list", "prefix": scope.prefix, "maxresults": "1000"}
    seen: set[str] = set()
    names: set[str] = set()
    extensions = TEXT + (FORMATS if scope.include_documents else ())
    while True:
        data, _ = _download(api, f"/{scope.container}", params=params)
        page = parse(data, "azure_blob")
        echoed = _value(page, "Marker") if page.find("Marker") is not None else ""
        if (
            echoed != params.get("marker", "")
            or page.tag != "EnumerationResults"
            or not _matches_endpoint(api.origin, page.get("ServiceEndpoint"))
            or page.get("ContainerName") != scope.container
            or _value(page, "Prefix") != scope.prefix
            or (
                page.find("MaxResults") is not None
                and _value(page, "MaxResults") != params["maxresults"]
            )
            or (page.text or "").strip()
            or any(
                e.tag not in ("Prefix", "Marker", "MaxResults", "Blobs", "NextMarker")
                or (e.tail or "").strip()
                for e in page
            )
        ):
            raise ValueError("azure_blob_page_invalid")
        marker = _value(page, "NextMarker")
        if marker in seen or len(marker) > 16384 or marker != marker.strip():
            raise ValueError("azure_blob_marker_invalid")
        blobs = _one(page, "Blobs")
        if len(blobs) > 1000 or (blobs.text or "").strip():
            raise ValueError("azure_blob_page_invalid")
        listed(len(blobs))
        for blob in blobs:
            if (
                blob.tag != "Blob"
                or (blob.tail or "").strip()
                or blob.find("Deleted") is not None
                or blob.find("Snapshot") is not None
                or (
                    blob.find("IsCurrentVersion") is not None
                    and _value(blob, "IsCurrentVersion") != "true"
                )
            ):
                raise ValueError("azure_blob_entry_invalid")
            # Azure escapes names containing characters XML cannot represent.
            field = _one(blob, "Name")
            encoded = field.attrib == {"Encoded": "true"} and not len(field)
            name = (
                unquote(field.text or "", errors="surrogateescape")
                if encoded
                else _value(blob, "Name")
            )
            if not name.startswith(scope.prefix):
                raise ValueError("azure_blob_path_invalid")
            if name in names:
                raise ValueError("azure_blob_entry_invalid")
            if len(names) >= _http.MAX_ENTRIES:
                raise ValueError("document_limit")
            names.add(name)
            if not name.lower().endswith(extensions):
                continue
            if encoded or not safe_path(name):
                yield name, "", None
                continue
            props = _one(blob, "Properties")
            if props.find("ResourceType") is not None:
                kind = _value(props, "ResourceType")
                if kind == "directory":
                    continue
                if kind != "file":
                    raise ValueError("azure_blob_entry_invalid")
            etag = _value(props, "Etag")
            size = _value(props, "Content-Length")
            # List Blobs can return a bare tag. HTTP If-Match needs a single quoted tag.
            if not etag.startswith('"'):
                etag = f'"{etag}"'
            if not re.fullmatch(r'"[a-zA-Z0-9._-]{1,128}"', etag) or not re.fullmatch(
                r"[0-9]{1,20}", size
            ):
                raise ValueError("azure_blob_metadata_invalid")
            unavailable = (
                props.find("AccessTier") is not None and _value(props, "AccessTier") == "Archive"
            ) or (
                props.find("Content-Encoding") is not None
                and _value(props, "Content-Encoding").lower() not in ("", "identity")
            )
            yield name, etag, None if unavailable else int(size)
        if not marker:
            return
        seen.add(marker)
        params["marker"] = marker


def _read(api, path: str, etag: str, size: int | None) -> bytes:
    assert size is not None
    data, headers = _download(api, path, etag=etag)
    if (
        headers.get("ETag") != etag
        or headers.get("Content-Length") != str(size)
        or len(data) != size
    ):
        raise ItemError("azure_blob_changed")
    return data


class AzureBlob(DelegatedFiles[Settings, Scope], FileScan[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    @cached_property
    def _client(self):
        settings = self.context.settings
        headers = {"x-ms-version": "2023-11-03", "Accept-Encoding": "identity"}
        if app := settings.app:
            token = OAuthToken(
                "azure_blob",
                f"https://login.microsoftonline.com/{app.tenant_id}/oauth2/v2.0/token",
                grant_type="client_credentials",
                client_id=app.client_id,
                client_secret=app.client_secret,
                scope="https://storage.azure.com/.default",
            )
            return partial(client, settings.api_endpoint, headers, token=token)
        assert settings.access_token
        pasted = settings.access_token.reveal()
        if not pasted.isascii() or not pasted.isprintable() or " " in pasted:
            raise ConfigError("settings.access_token", "invalid Azure Storage token")
        headers["Authorization"] = f"Bearer {pasted}"
        return partial(client, settings.api_endpoint, headers)

    def documents(self) -> Iterator[File]:
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        with self._session(self._client()) as api:
            if self.context.settings.app:
                api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            for name, etag, size in _files(api, scope, self._listed):
                path = f"/{scope.container}/{quote(name, errors='surrogateescape')}"
                uri = api.origin + path
                root = "azure-blob:" + hashlib.sha256(uri.encode()).hexdigest()
                if not etag or len(uri) > MAX_URI_BYTES:
                    yield BlockedFile(root, "azure-blob", ItemError("azure_blob_path_invalid"))
                    continue
                yield File(
                    root_id=root,
                    source_type="azure-blob",
                    source_uri=uri,
                    title=name.rsplit("/", 1)[-1],
                    project=scope.container,
                    version=etag,
                    size=size,
                    read=partial(_read, api, path, etag, size),
                )
