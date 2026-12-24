"""Flat Azure Blob listings and conditional downloads."""

import hashlib
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from email.utils import formatdate
from urllib.parse import quote
from xml.etree import ElementTree as ET

from .. import _http
from .._delegated import DelegatedSnapshot
from .._files import FORMATS, file_text, require_documents
from .._snapshot import Document
from .._snapshot_http import client
from .._xml import parse
from ..arrow import Upsert
from ..config import ConfigError
from .config import Scope, Settings, safe_path


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(api, path, *, _retry, params=None, etag=None):
    api.pages += 1
    if api.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    headers = {"x-ms-date": formatdate(usegmt=True)}
    if etag:
        headers["If-Match"] = etag
    with api.session.get(
        api.origin + path,
        params=params,
        headers=headers,
        timeout=(10, 30),
        stream=True,
        allow_redirects=False,
    ) as response:
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        if (
            "Content-Range" in response.headers
            or response.headers.get("Content-Encoding", "identity").lower() != "identity"
        ):
            raise ValueError("azure_blob_partial_response")
        return _http.read_body(
            response, _http.MAX_RESPONSE, ValueError("response_limit")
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
    extensions = (".txt", ".md") + (FORMATS if scope.include_documents else ())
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
            name = _value(blob, "Name")
            if not name.startswith(scope.prefix) or not safe_path(name):
                raise ValueError("azure_blob_path_invalid")
            if name in names or len(names) >= _http.MAX_ENTRIES:
                raise ValueError("azure_blob_entry_invalid")
            names.add(name)
            if not name.lower().endswith(extensions):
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


def _text(api, name: str, path: str, etag: str, size: int | None, limit: int) -> str:
    if size is None or size > min(limit, _http.MAX_RESPONSE):
        return "\0"
    data, headers = _download(api, path, etag=etag)
    if (
        headers.get("ETag") != etag
        or headers.get("Content-Length") != str(size)
        or len(data) != size
    ):
        raise ValueError("azure_blob_changed")
    if name.lower().endswith(FORMATS):
        try:
            return file_text(name, data, limit)
        except ValueError as error:
            # A parser process failure must also stop a delegated scan.
            raise RuntimeError("document_worker_failed") from error
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return "\0"


@dataclass(frozen=True)
class _Blob(Document):
    etag: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # Even an overwrite with identical text needs a new permission proof.
        change = super().upsert(readers, limit)
        revision = hashlib.sha256((change.source_revision + self.etag).encode()).hexdigest()
        return replace(change, source_revision=revision)


class AzureBlob(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        settings = self.context.settings
        token = settings.access_token.reveal()
        if not token.isascii() or not token.isprintable() or " " in token:
            raise ConfigError("settings.access_token", "invalid Azure Storage token")
        headers = {
            "Authorization": f"Bearer {token}",
            "x-ms-version": "2023-11-03",
            "Accept-Encoding": "identity",
        }
        with client(settings.api_endpoint, headers) as api:
            for name, etag, size in _files(api, scope, self._listed):
                path = f"/{scope.container}/{quote(name)}"
                text = _text(api, name, path, etag, size, self.context.limits.document_max_bytes)
                if not text.strip():
                    continue
                uri = api.origin + path
                yield _Blob(
                    root_id="azure-blob:" + hashlib.sha256(uri.encode()).hexdigest(),
                    source_type="azure-blob",
                    source_uri=uri,
                    title=name.rsplit("/", 1)[-1],
                    text=text,
                    project=scope.container,
                    etag=etag,
                )
