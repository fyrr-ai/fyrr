"""One immutable GitLab tree per walk. Read raw bytes only for changed paths."""

import hashlib
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from urllib.parse import quote

from .. import _http
from .._snapshot import Document
from .._snapshot_http import _Client
from ..arrow import Section, Upsert
from ..consistency import consistent_read
from ..github.render import FILE_FORMAT, file_sections
from ..github.tree import eligible
from .config import Scope


def _sha(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{40}(?:[a-f0-9]{24})?", value):
        raise ValueError("gitlab_sha_invalid")
    return value


def _blob_id(data: bytes, length: int) -> str:
    digest = hashlib.new("sha1" if length == 40 else "sha256", usedforsecurity=False)
    digest.update(f"blob {len(data)}\0".encode())
    digest.update(data)
    return digest.hexdigest()


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _raw(api, path, limit, *, _retry):
    api.pages += 1
    if api.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    with _http.response(api.session, "GET", api.origin + path) as response:
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        return _http.read_body(response, min(limit, _http.MAX_RESPONSE), OverflowError())


@dataclass(frozen=True)
class File(Document):
    # The snapshot hashes the blob ID in 'text' along with the path, URL, project and
    # readers. Permission passes can reproduce this revision without downloading bytes.
    api: _Client
    repository: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # Keep the digest but discard the synthetic path and blob section. Only
        # materialize() has the file bytes to which the document limit applies.
        change = self._upsert(f"{FILE_FORMAT}:{self.text}", readers, limit)
        return replace(change, sections=[Section(text="")], attributes=self.attributes)

    def materialize(self, change: Upsert, limit: int) -> Upsert | None:
        try:
            data = _raw(self.api, f"{self.repository}/blobs/{self.text}/raw", limit)
            if _blob_id(data, len(self.text)) != self.text:
                raise ValueError("gitlab_blob_invalid")
            source = data.decode()
            if "\0" not in source:
                sections = file_sections(self.title, source, limit)
                return replace(change, sections=sections) if sections else None
        except (OverflowError, UnicodeDecodeError):
            pass
        return replace(
            change, sections=[Section(text="\0")], source_revision="bad:" + change.source_revision
        )


def tree_path(entry: dict) -> str:
    path, kind = entry.get("path"), entry.get("type")
    modes = {"tree": ("040000",), "blob": ("100644", "100755", "120000"), "commit": ("160000",)}
    if (
        not isinstance(path, str)
        or len(path.encode()) > 4096
        or "\0" in path
        or any(part in ("", ".", "..") for part in path.split("/"))
        or not isinstance(kind, str)
        or entry.get("mode") not in modes.get(kind, ())
    ):
        raise ValueError("gitlab_tree_invalid")
    _sha(entry.get("id"))
    return path


def files(
    api, info: dict, project: str, scope: Scope, items, labels: tuple[str, ...]
) -> Iterator[File]:
    if info.get("repository_access_level") == "disabled" or info.get("empty_repo") is True:
        return
    name = info.get("path_with_namespace")
    branch = scope.branch or info.get("default_branch")
    if (
        not isinstance(name, str)
        or "/" not in name
        or any(part in ("", ".", "..") for part in name.split("/"))
        or not isinstance(branch, str)
        or not branch
        or len(branch.encode()) > 1024
        or any(part in ("", ".", "..") for part in branch.split("/"))
        or "\0" in branch
    ):
        raise ValueError("gitlab_branch_invalid")
    repository = f"/api/v4/projects/{info['id']}/repository"

    def head() -> str | None:
        try:
            body = api.get(repository + "/branches/" + quote(branch, safe=""), params={})
        except ValueError as error:
            if (
                scope.group_id is None
                or scope.branch is None
                or getattr(error, "status", None) != 404
            ):
                raise
            # Only a complete listing can confirm absence. Compare literal names
            # so that GitLab's search syntax cannot change which branch we check.
            if any(item["name"] == branch for item in items(api, repository + "/branches")):
                raise
            return None
        if (
            not isinstance(body, dict)
            or body.get("name") != branch
            or not isinstance(body.get("commit"), dict)
        ):
            raise ValueError("gitlab_branch_invalid")
        return _sha(body["commit"].get("id"))

    commit = consistent_read(head, error="gitlab_branch_unstable")
    if commit is None:
        return
    for entry in items(api, repository + "/tree", recursive="true", ref=commit):
        path, blob = entry["path"], entry["id"]
        if (
            entry["mode"] in ("100644", "100755")
            and eligible(path, prose=scope.prose, code=scope.code)
            and blob != _blob_id(b"", len(blob))
        ):
            identity = hashlib.sha256(f"{branch}\0{path}".encode()).hexdigest()
            yield File(
                f"gitlab:project:{info['id']}:file:{identity}",
                "gitlab-file",
                f"{api.origin}/{quote(name)}/-/blob/{quote(branch)}/{quote(path)}",
                path,
                blob,
                api,
                repository,
                project=project,
                attributes=labels,
            )
