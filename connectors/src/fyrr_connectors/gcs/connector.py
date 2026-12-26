"""Scan live objects under one Google Cloud Storage prefix."""

import hashlib
import json
import re
from collections.abc import Iterator
from functools import partial
from urllib.parse import quote

from .. import _http
from .._delegated import DelegatedFiles
from .._file_scan import BlockedFile, FileScan
from .._files import FORMATS, require_documents
from .._item_scan import ItemError
from .._snapshot import File
from .._snapshot_http import client
from ..config import ConfigError
from .config import Scope, Settings, valid_path


class _Object(File):
    @staticmethod
    def legacy(known: str) -> bool:
        return re.fullmatch(r"[1-9][0-9]{0,18}-[a-f0-9]{64}", known) is not None

    def legacy_revision(self, digest: str) -> str:
        return f"{self.version}-{digest}"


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
        if response.status_code == 403:
            data = _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit"))
            try:
                errors = json.loads(data)["error"]["errors"]
            except (ValueError, KeyError, TypeError):
                errors = []
            # An account or quota error can follow an object-level denial.
            for error in _http.entries(errors, ValueError("http_failure")):
                if error.get("reason", "") not in ("", "forbidden"):
                    raise ValueError("http_failure")
            raise ItemError("http_failure")
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        data = _http.read_body(response, size, ItemError("gcs_download_invalid"))
        return data, response.headers


def _metadata(item: dict) -> tuple[str, int | None]:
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
    return generation, int(size) if item.get("contentEncoding", "identity") == "identity" else None


def _read(api, path: str, generation: str, size: int | None) -> bytes:
    assert size is not None
    data, headers = _download(api, path, generation, size)
    # Storage Testbench returns a range even on a full HTTP 200 download.
    byte_range = headers.get("Content-Range")
    if (
        len(data) != size
        or (
            byte_range is not None and (not data or byte_range != f"bytes 0-{len(data) - 1}/{size}")
        )
        or headers.get("x-goog-generation", generation) != generation
    ):
        raise ItemError("gcs_download_invalid")
    return data


class GCS(DelegatedFiles[Settings, Scope], FileScan[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[File]:
        scope = self.context.scope
        path = f"/storage/v1/b/{scope.bucket}/o"
        if scope.include_documents:
            require_documents()
        settings = self.context.settings
        token = settings.access_token.reveal()
        if not token.isascii() or not token.isprintable() or " " in token:
            raise ConfigError("settings.access_token", "invalid Google Cloud Storage token")
        headers = {"Authorization": f"Bearer {token}", "Accept-Encoding": "identity"}
        with self._session(client(settings.api_endpoint, headers)) as api:
            for item in _objects(api, path, scope, self._listed):
                name = item["name"]
                uri = f"gs://{scope.bucket}/{quote(name, errors='surrogatepass')}"
                root = "gcs:" + hashlib.sha256(uri.encode()).hexdigest()
                if not valid_path(name):
                    yield BlockedFile(root, "gcs-object", ItemError("gcs_object_invalid"))
                    continue
                generation, size = _metadata(item)
                media = f"/download{path}/{quote(name, safe='')}"
                yield _Object(
                    root,
                    "gcs-object",
                    uri,
                    name,
                    project=scope.bucket,
                    version=generation,
                    size=size,
                    read=partial(_read, api, media, generation, size),
                )
