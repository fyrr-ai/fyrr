"""Scan live objects under one Google Cloud Storage prefix."""

import hashlib
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from urllib.parse import quote

from .. import _http
from .._delegated import DelegatedSnapshot
from .._files import FORMATS, file_text, require_documents
from .._snapshot import Document
from .._snapshot_http import client
from ..arrow import Upsert
from ..config import ConfigError
from .config import Scope, Settings, valid_path


@dataclass(frozen=True, kw_only=True)
class _Object(Document):
    generation: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # Even a byte-identical overwrite is a new object for permission proofs.
        change = super().upsert(readers, limit)
        return replace(change, source_revision=f"{self.generation}-{change.source_revision}")


def _objects(api, path: str, scope: Scope, listed) -> Iterator[dict]:
    params = {"prefix": scope.prefix}
    seen: set[str] = set()
    previous = ""
    count = 0
    extensions = (".txt", ".md") + (FORMATS if scope.include_documents else ())
    while True:
        page, headers = api.get_with_headers(path, params=params)
        # GCS omits items on an empty page, which may still have a continuation.
        if (
            "Content-Range" in headers
            or "Link" in headers
            or not isinstance(page, dict)
            or page.get("kind") != "storage#objects"
            or page.keys() - {"kind", "items", "prefixes", "nextPageToken"}
            or page.get("prefixes", []) != []
        ):
            raise ValueError("gcs_page_invalid")
        token = page.get("nextPageToken")
        if "nextPageToken" in page and (
            not isinstance(token, str)
            or not re.fullmatch(r"[!-~]{1,16384}", token)
            or token in seen
        ):
            raise ValueError("gcs_token_invalid")
        items = _http.entries(page.get("items", []), ValueError("gcs_page_invalid"))
        listed(len(items))
        for item in items:
            count += 1
            if count > _http.MAX_ENTRIES:
                raise ValueError("gcs_page_invalid")
            name = item.get("name")
            if (
                item.get("bucket") != scope.bucket
                or item.get("kind", "storage#object") != "storage#object"
                or "timeDeleted" in item
                or "softDeleteTime" in item
                or not isinstance(name, str)
                or not name.startswith(scope.prefix)
                or not valid_path(name)
                or name <= previous
            ):
                raise ValueError("gcs_object_invalid")
            previous = name
            if name.lower().endswith(extensions):
                yield item
        if token is None:
            return
        seen.add(token)
        params["pageToken"] = token


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(api, path, generation, size, *, _retry):
    api.pages += 1
    if api.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    with _http.response(
        api.session, "GET", api.origin + path, params={"alt": "media", "generation": generation}
    ) as response:
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        data = _http.read_body(response, size, ValueError("gcs_download_invalid"))
        return data, response.headers


def _text(api, path: str, item: dict, limit: int) -> str:
    generation, size = item.get("generation"), item.get("size")
    if (
        not isinstance(generation, str)
        or not re.fullmatch(r"[1-9][0-9]{0,18}", generation)
        or int(generation) >= 1 << 63
        or not isinstance(size, str)
        or not re.fullmatch(r"0|[1-9][0-9]{0,19}", size)
        or int(size) >= 1 << 64
    ):
        raise ValueError("gcs_metadata_invalid")
    # Transcoding can change the byte count without changing the generation.
    if item.get("contentEncoding", "identity") != "identity":
        return "\0"
    if int(size) > min(limit, _http.MAX_RESPONSE):
        return "\0"

    name = item["name"]
    data, headers = _download(api, f"/download{path}/{quote(name, safe='')}", generation, int(size))
    # Storage Testbench returns a range even on a full HTTP 200 download.
    byte_range = headers.get("Content-Range")
    if (
        len(data) != int(size)
        or (
            byte_range is not None and (not data or byte_range != f"bytes 0-{len(data) - 1}/{size}")
        )
        or headers.get("x-goog-generation", generation) != generation
    ):
        raise ValueError("gcs_download_invalid")
    if name.lower().endswith(FORMATS):
        return file_text(name, data, limit)
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return "\0"


class GCS(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        path = f"/storage/v1/b/{scope.bucket}/o"
        if scope.include_documents:
            require_documents()
        settings = self.context.settings
        token = settings.access_token.reveal()
        if not token.isascii() or not token.isprintable() or " " in token:
            raise ConfigError("settings.access_token", "invalid Google Cloud Storage token")
        headers = {"Authorization": f"Bearer {token}", "Accept-Encoding": "identity"}
        with client(settings.api_endpoint, headers) as api:
            for item in _objects(api, path, scope, self._listed):
                name = item["name"]
                uri = f"gs://{scope.bucket}/{quote(name)}"
                root = "gcs:" + hashlib.sha256(uri.encode()).hexdigest()
                text = _text(api, path, item, self.context.limits.document_max_bytes)
                if text.strip():
                    yield _Object(
                        root,
                        "gcs-object",
                        uri,
                        name,
                        text,
                        project=scope.bucket,
                        generation=item["generation"],
                    )
