"""Files in a Box folder or tree."""

import re
from collections import deque
from collections.abc import Iterator
from datetime import datetime
from functools import cached_property, partial
from time import monotonic
from typing import Self

from .. import _http
from .._delegated import CheckpointedFiles
from .._files import FORMATS, TEXT, require_documents
from .._http import MAX_RESPONSE, entries
from .._profiles import Principal
from .._snapshot import File
from .._snapshot_http import client
from .config import App, Scope, Settings

MAX_DEPTH = 100


class AppToken:
    def __init__(self, app: App):
        self.app = app
        self._token = ""
        self._renew_at = 0.0

    def __call__(self, refresh: bool) -> str:
        now = monotonic()
        if not refresh and self._token and now < self._renew_at:
            return self._token
        self._token = ""
        form = {
            "grant_type": "client_credentials",
            "client_id": self.app.client_id,
            "client_secret": self.app.client_secret.reveal(),
            "box_subject_type": self.app.subject_type,
            "box_subject_id": self.app.subject_id,
        }
        # Never send API headers, cookies or .netrc credentials to the token endpoint.
        with _http.session() as login:
            login.auth = lambda request: request
            with _http.response(
                login, "POST", "https://api.box.com/oauth2/token", data=form
            ) as response:
                if response.status_code in (400, 401):
                    raise _http.ApiError("box_token_refused", status=401)
                if response.status_code != 200:
                    raise _http.ApiError("http_failure", status=response.status_code)
                invalid = ValueError("box_token_invalid")
                raw = _http.read_body(response, 64 << 10, invalid)
        self._token, seconds = _http.bearer_token(raw, invalid)
        self._renew_at = now + seconds - min(60, seconds / 10)
        return self._token


def _items(client, folder: str, scope: Scope, count) -> Iterator[dict]:
    params = {"usemarker": "true", "fields": "id,type,name,parent,file_version,size,modified_at"}
    seen: set[str] = set()
    listed: set[tuple[str, str]] = set()
    while True:
        page = client.get(f"/2.0/folders/{folder}/items", params=params)
        if (
            not isinstance(page, dict)
            or "offset" in page
            or "total_count" in page
            or page.keys() & {"error", "errors", "partial", "truncated"}
            or page.get("type") == "error"
        ):
            raise ValueError("box_page_invalid")
        items = entries(page.get("entries"), ValueError("box_page_invalid"))
        limit = page.get("limit", 1000)
        if type(limit) is not int or not 0 < limit <= 1000 or len(items) > limit:
            raise ValueError("box_page_invalid")
        count(len(items))
        for item in items:
            kind, identity = item.get("type"), item.get("id")
            if (
                kind not in ("file", "folder", "web_link")
                or not isinstance(identity, str)
                or not re.fullmatch("[1-9][0-9]*", identity)
                or (kind, identity) in listed
                or len(listed) >= _http.MAX_ENTRIES
            ):
                raise ValueError("box_item_invalid")
            listed.add((kind, identity))
        marker = page.get("next_marker")
        if "next_marker" not in page or marker == "":
            # Confirm an ambiguous end of listing against the entire folder.
            if "limit" not in page:
                raise ValueError("box_page_invalid")
            summary = client.get(
                f"/2.0/folders/{folder}/items", params={"limit": 1, "fields": "id"}
            )
            if (
                not isinstance(summary, dict)
                or summary.keys() & {"error", "errors", "partial", "truncated"}
                or summary.get("type") == "error"
                or type(summary.get("total_count")) is not int
                or summary["total_count"] != len(listed)
            ):
                raise ValueError("box_page_invalid")
            marker = None
        if marker is not None:
            if (
                not isinstance(marker, str)
                or marker != marker.strip()
                or len(marker) > 4096
                or marker in seen
            ):
                raise ValueError("box_marker_invalid")
            seen.add(marker)
            params["marker"] = marker
        for item in items:
            if item["type"] != "file":
                if scope.include_subfolders and item["type"] == "folder":
                    yield item
                continue
            name = item.get("name")
            if not isinstance(name, str) or not name.strip() or "\0" in name:
                raise ValueError("box_item_invalid")
            if name.lower().endswith(TEXT) or (
                scope.include_documents and name.lower().endswith(FORMATS)
            ):
                yield item
        if marker is None:
            return


def _read(response, retry):
    if response.status_code == 200:
        return _http.read_body(response, MAX_RESPONSE, ValueError("response_limit"))
    return _http.json_response(response, retry, ValueError, MAX_RESPONSE)


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _fetch(client, path, *, _retry):
    with client.response("GET", path, _retry) as response:
        if response.status_code != 302:
            return _read(response, _retry)
        location = response.headers.get("Location", "")
    if not re.fullmatch(r"https://(?:[a-zA-Z0-9-]+\.)+boxcloud\.com/[^#\\\s]+", location):
        raise ValueError("invalid_download_redirect")
    # The signed URL gets neither the bearer nor cookies or .netrc credentials.
    client.pages += 1
    if client.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    with _http.session() as anonymous:
        anonymous.auth = lambda request: request
        with _http.response(anonymous, "GET", location) as response:
            return _read(response, _retry)


class _File(File):
    @staticmethod
    def legacy(known: str) -> bool:
        return re.fullmatch(r"[1-9][0-9]{0,31}-[a-f0-9]{64}", known) is not None

    def legacy_revision(self, digest: str) -> str:
        return f"{self.version}-{digest}"


def _denied(error: ValueError) -> bool:
    return getattr(error, "status", None) in (403, 404) and not getattr(error, "transient", False)


def _download(api, identity: str, version: str, size: int, personal: bool) -> bytes | None:
    try:
        data = _fetch(api, f"/2.0/files/{identity}/content?version={version}")
    except ValueError as error:
        if personal and _denied(error):
            return None
        raise
    if len(data) != size:
        raise ValueError("box_size_mismatch")
    return data


def _document(api, root: str, folder: str, item: dict, *, personal=False) -> File:
    try:
        identity = item["id"]
        version = item["file_version"]["id"]
        size = item["size"]
        updated = datetime.fromisoformat(item["modified_at"])
        if (
            item["parent"]["id"] != folder
            or not re.fullmatch("[1-9][0-9]{0,31}", version)
            or type(size) is not int
            or size < 0
            or updated.tzinfo is None
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError):
        raise ValueError("box_file_invalid") from None
    return _File(
        version=version,
        root_id=f"box:{root}:{identity}",
        source_type="box-file",
        source_uri=f"https://app.box.com/file/{identity}",
        title=item["name"],
        size=size,
        read=partial(_download, api, identity, version, size, personal),
        project=folder,
        updated_at=updated,
    )


class Box(CheckpointedFiles[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    _scan_failures = CheckpointedFiles._scan_failures | {"box_tree_limit"}
    _personal: dict[str, set[str]] | None = None

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        if self.context.scope.include_subfolders:
            delegate._personal = self._parents
        return delegate

    def _listed(self, entries: int) -> None:
        super()._listed(entries)
        if self.context.scope.include_subfolders and (self._entries or 0) > _http.MAX_ENTRIES:
            raise ValueError("box_tree_limit")

    @cached_property
    def _client(self):
        settings = self.context.settings
        if settings.app:
            return partial(client, settings.api_endpoint, {}, token=AppToken(settings.app))
        assert settings.access_token
        headers = {"Authorization": f"Bearer {settings.access_token.reveal()}"}
        return partial(client, settings.api_endpoint, headers)

    def documents(self) -> Iterator[File]:
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        with self._session(self._client()) as api:
            root = scope.folder_id or "0"
            if self._personal is not None:
                # A reader can be invited directly to a child. Folder 0 also
                # belongs to a different account for each token.
                for folder, files in self._personal.items():
                    try:
                        # A late denial invalidates even the first page.
                        docs = [
                            _document(api, root, folder, item, personal=True)
                            for item in _items(api, folder, scope, self._listed)
                            if item["type"] == "file" and item["id"] in files
                        ]
                    except ValueError as error:
                        if _denied(error):
                            continue
                        raise
                    yield from docs
                return

            self._parents: dict[str, set[str]] = {}
            pending = deque([(root, 0)])
            visited = {root}
            while pending:
                folder, depth = pending.popleft()
                for item in _items(api, folder, scope, self._listed):
                    identity = item["id"]
                    if item["type"] == "folder":
                        parent = item.get("parent")
                        if (
                            not isinstance(parent, dict)
                            or parent.get("id") != folder
                            or identity in visited
                        ):
                            raise ValueError("box_item_invalid")
                        # Even an empty folder needs a listing request.
                        if depth >= MAX_DEPTH or len(visited) >= _http.MAX_PAGES:
                            raise ValueError("box_tree_limit")
                        visited.add(identity)
                        pending.append((identity, depth + 1))
                    else:
                        if scope.include_subfolders and self._primary_reads is not None:
                            self._parents.setdefault(folder, set()).add(identity)
                        yield _document(api, root, folder, item)
