"""Direct files in one Dropbox folder."""

import json
import re
from collections.abc import Iterator
from functools import partial

from .. import _http
from .._delegated import CheckpointedFiles
from .._files import FORMATS, require_documents
from .._http import MAX_RESPONSE, entries
from .._snapshot import File
from .._snapshot_http import client
from ..config import ConfigError
from .config import API, Scope, Settings


def _files(api, scope: Scope, listed) -> Iterator[dict]:
    folder = scope.folder_path
    extensions = (".txt", ".md") + (FORMATS if scope.include_documents else ())
    path = "/2/files/list_folder"
    page = api.post_read(path, json={"path": folder, "recursive": False})
    seen: set[str] = set()
    remaining = _http.MAX_ENTRIES
    while True:
        if not isinstance(page, dict) or "error" in page:
            raise ValueError("dropbox_page_invalid")
        cursor, more = page.get("cursor"), page.get("has_more")
        if (
            not isinstance(more, bool)
            or not isinstance(cursor, str)
            or not cursor.strip()
            or len(cursor) > 16384
            or (more and cursor in seen)
        ):
            raise ValueError("dropbox_cursor_invalid")
        items = entries(page.get("entries"), ValueError("dropbox_page_invalid"))
        remaining -= len(items)
        if remaining < 0:
            raise ValueError("dropbox_page_invalid")
        listed(len(items))
        for item in items:
            if item.get(".tag") == "folder":
                continue
            name = item.get("name")
            if (
                item.get(".tag") != "file"
                or not isinstance(name, str)
                or not name
                or "/" in name
                or item.get("path_lower") != f"{folder}/{name}".lower()
                or not isinstance(item.get("is_downloadable", True), bool)
            ):
                raise ValueError("dropbox_entry_invalid")
            if (
                name.lower().endswith(extensions)
                and item.get("is_downloadable", True)
                and item.get("symlink_info") is None
            ):
                yield item
        if not more:
            return
        seen.add(cursor)
        page = api.post_read(path + "/continue", json={"cursor": cursor})


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(api, identity, *, _retry):
    api.pages += 1
    if api.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    origin = "https://content.dropboxapi.com" if api.origin == API else api.origin
    with api.session.post(
        origin + "/2/files/download",
        headers={"Dropbox-API-Arg": json.dumps({"path": identity})},
        stream=True,
        allow_redirects=False,
        timeout=(10, 30),
    ) as response:
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, MAX_RESPONSE)
        data = _http.read_body(response, MAX_RESPONSE, ValueError("response_limit"))
        return data, response.headers


def _document(api, folder: str, item: dict) -> File:
    identity, rev, size = item.get("id"), item.get("rev"), item.get("size")
    if (
        not isinstance(identity, str)
        or not re.fullmatch(r"id:[A-Za-z0-9_-]+", identity)
        or not isinstance(rev, str)
        or not re.fullmatch(r"[0-9a-f]{9,64}", rev)
        or type(size) is not int
        or size < 0
    ):
        raise ValueError("dropbox_file_invalid")
    root = f"dropbox:{identity}"
    return _File(
        root,
        "dropbox-file",
        root,
        item["name"],
        project=folder,
        version=rev,
        size=size,
        read=partial(_read, api, item),
    )


def _read(api, item: dict) -> bytes:
    data, headers = _download(api, item["id"])
    try:
        result = json.loads(headers.get("Dropbox-API-Result", ""))
    except ValueError:
        raise ValueError("dropbox_download_invalid") from None
    # A move can change the parent without changing the file ID or revision.
    if (
        not isinstance(result, dict)
        or any(result.get(key) != item[key] for key in ("id", "rev", "path_lower", "name", "size"))
        or result.get("symlink_info") is not None
        or result.get("is_downloadable", True) is not True
        or type(result.get("size")) is not int
        or len(data) != item["size"]
    ):
        raise ValueError("dropbox_file_changed")
    return data


class _File(File):
    def stamp(self, readers, limits) -> str:
        # A 64-digit Dropbox rev makes the old rev:digest look like digest:stamp.
        return "dbx:" + super().stamp(readers, limits)

    @staticmethod
    def legacy(known: str) -> bool:
        return re.fullmatch(r"[0-9a-f]{9,64}:[a-f0-9]{64}", known) is not None

    def legacy_revision(self, digest: str) -> str:
        return f"{self.version}:{digest}"


class Dropbox(CheckpointedFiles[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[File]:
        scope = self.context.scope
        settings = self.context.settings
        if scope.include_documents:
            require_documents()
        token = settings.access_token.reveal()
        if not token.isascii() or not token.isprintable() or " " in token:
            raise ConfigError("settings.access_token", "invalid Dropbox token")
        headers = {"Authorization": f"Bearer {token}"}
        with self._session(client(settings.api_endpoint, headers)) as api:
            for item in _files(api, scope, self._listed):
                yield _document(api, scope.folder_path, item)
