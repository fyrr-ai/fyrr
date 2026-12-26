"""Shared Gitea and Forgejo REST client, paging, conversations and files."""

from __future__ import annotations

import base64
import hashlib
import re
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Protocol, cast
from urllib.parse import parse_qs, quote

from . import _http
from ._snapshot import Document, Snapshot
from ._snapshot_http import _Client, client
from .arrow import Section, Upsert
from .config import ConfigModel, Secret
from .consistency import consistent_read
from .github.render import FILE_FORMAT, file_sections
from .github.tree import eligible

PER_PAGE = 50
TREE_PER_PAGE = 100
_RFC3339 = re.compile(
    r"\d{4}-\d\d-\d\d[Tt](?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?"
    r"(?:[Zz]|[+-](?:[01]\d|2[0-3]):[0-5]\d)"
)
_SHA = re.compile(r"[a-f0-9]{40}(?:[a-f0-9]{24})?")
_TREE_MODES = {
    "tree": ("040000",),
    "blob": ("100644", "100755", "120000"),
    "commit": ("160000",),
}


class _Settings(Protocol):
    token: Secret
    api_endpoint: str


class _Scope(Protocol):
    owner: str
    repository: str
    issues: bool
    pull_requests: bool
    comments: bool
    prose: bool
    code: bool
    branch: str | None


@dataclass(frozen=True)
class ForgeSpec:
    name: str
    default_endpoint: str


def _id(value: object, prefix: str) -> int:
    if type(value) is not int or not 0 < value < 1 << 63:
        raise ValueError(f"{prefix}_identity_invalid")
    return value


def _sha(value: object, prefix: str) -> str:
    if not isinstance(value, str) or _SHA.fullmatch(value) is None:
        raise ValueError(f"{prefix}_tree_invalid")
    return value


def _blob_digest(data: bytes, length: int) -> str:
    digest = hashlib.new("sha1" if length == 40 else "sha256", usedforsecurity=False)
    digest.update(f"blob {len(data)}\0".encode())
    digest.update(data)
    return digest.hexdigest()


def _timestamp(value: object, prefix: str) -> datetime:
    if not isinstance(value, str) or _RFC3339.fullmatch(value) is None:
        raise ValueError(f"{prefix}_timestamp_invalid")
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError(f"{prefix}_timestamp_invalid") from None
    if stamp.tzinfo is None:
        raise ValueError(f"{prefix}_timestamp_invalid")
    return stamp


def _author(user: object, prefix: str) -> str:
    if user is None:
        return "unknown"
    if not isinstance(user, dict):
        raise ValueError(f"{prefix}_response_invalid")
    for key in ("full_name", "login"):
        name = user.get(key)
        if isinstance(name, str) and name.strip():
            return " ".join(name.split())
    return "unknown"


def _total_header(headers: Any, error: ValueError) -> int:
    raw = headers.get("X-Total-Count")
    if raw is None:
        raise error
    try:
        total = int(raw)
    except ValueError:
        raise error from None
    if not 0 <= total <= _http.MAX_ENTRIES:
        raise error
    return total


def _paged(api: _Client, path: str, prefix: str, **params: Any) -> Iterator[dict[str, Any]]:
    error = ValueError(f"{prefix}_paging_invalid")
    page = 1
    total: int | None = None
    seen = 0
    while True:
        data, headers = api.get_with_headers(
            path, params={**params, "page": page, "limit": PER_PAGE}
        )
        rows = _http.entries(data, ValueError(f"{prefix}_response_invalid"))
        page_total = _total_header(headers, error)
        if total is None:
            total = page_total
        elif page_total != total:
            raise error
        if len(rows) > PER_PAGE or seen + len(rows) > total:
            raise error
        seen += len(rows)
        link = _http.next_link(headers, api.origin, path, error) if "Link" in headers else None
        if seen == total:
            if link is not None:
                raise error
            yield from rows
            return
        if not rows:
            raise error
        page += 1
        if link is not None and parse_qs(link.query, keep_blank_values=True).get("page") != [
            str(page)
        ]:
            raise error
        yield from rows


def _unpaged(api: _Client, path: str, prefix: str) -> list[dict[str, Any]]:
    data, headers = api.get_with_headers(path, params={})
    rows = _http.entries(data, ValueError(f"{prefix}_response_invalid"))
    if len(rows) > _http.MAX_ENTRIES:
        raise ValueError(f"{prefix}_paging_invalid")
    if "X-Total-Count" in headers and _total_header(
        headers, ValueError(f"{prefix}_paging_invalid")
    ) != len(rows):
        raise ValueError(f"{prefix}_paging_invalid")
    return rows


def _same_parent_url(
    actual: object, origin: str, repo_name: str, subpath: str, prefix: str
) -> None:
    if actual is None:
        return
    if not isinstance(actual, str):
        raise ValueError(f"{prefix}_parent_mismatch")
    expected_prefix = f"{origin}/api/v1/repos/"
    if not actual.startswith(expected_prefix):
        raise ValueError(f"{prefix}_parent_mismatch")
    rest = actual[len(expected_prefix) :]
    if not rest.lower().endswith("/" + subpath.lower()):
        raise ValueError(f"{prefix}_parent_mismatch")
    owner_repo = rest[: -(len(subpath) + 1)]
    if owner_repo.lower() != repo_name.lower():
        raise ValueError(f"{prefix}_parent_mismatch")


@dataclass(frozen=True)
class _Conversation(Document):
    notes: Callable[[], Iterator[str]] | None

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        if self.notes is None:
            return super().upsert(readers, limit)
        parts = [self.text] if self.text else []
        size = len(self.title.encode("utf-8", "replace"))
        if self.text:
            size += 2 + len(self.text.encode("utf-8", "replace"))
        for note in self.notes():
            size += 2 + len(note.encode("utf-8", "replace"))
            if size > limit:
                break
            parts.append(note)
        return Document.upsert(replace(self, text="\n\n".join(parts)), readers, limit)


@dataclass(frozen=True)
class _RepoFile(Document):
    api: _Client
    repo_path: str
    prefix: str
    expected_size: int | None

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        change = self._upsert(f"{FILE_FORMAT}:{self.text}", readers, limit)
        return replace(change, sections=[Section(text="")])

    def materialize(self, change: Upsert, limit: int) -> Upsert | None:
        blob = self.api.get(f"{self.repo_path}/git/blobs/{self.text}", params={})
        if (
            not isinstance(blob, dict)
            or _sha(blob.get("sha"), self.prefix) != self.text
            or blob.get("encoding") != "base64"
            or not isinstance(blob.get("content"), str)
        ):
            raise ValueError(f"{self.prefix}_blob_invalid")
        try:
            data = base64.b64decode(blob["content"].replace("\n", ""), validate=True)
        except ValueError:
            raise ValueError(f"{self.prefix}_blob_invalid") from None
        size = blob.get("size", self.expected_size)
        if size is not None and (type(size) is not int or size != len(data)):
            raise ValueError(f"{self.prefix}_blob_invalid")
        if _blob_digest(data, len(self.text)) != self.text:
            raise ValueError(f"{self.prefix}_blob_invalid")
        try:
            if len(data) > limit:
                raise OverflowError
            source = data.decode()
            if "\0" not in source:
                sections = file_sections(self.title, source, limit)
                return replace(change, sections=sections) if sections else None
        except (OverflowError, UnicodeDecodeError):
            pass
        return replace(
            change,
            sections=[Section(text="\0")],
            source_revision="bad:" + change.source_revision,
        )


def _walk_recursive_tree(
    api: _Client, repo_path: str, commit: str, prefix: str
) -> list[dict[str, Any]] | None:
    collected: list[dict[str, Any]] = []
    page = 1
    total: int | None = None
    while True:
        body = api.get(
            f"{repo_path}/git/trees/{commit}",
            params={"recursive": "true", "page": page, "per_page": TREE_PER_PAGE},
        )
        if not isinstance(body, dict) or not isinstance(body.get("truncated"), bool):
            raise ValueError(f"{prefix}_tree_invalid")
        rows = _http.entries(body.get("tree"), ValueError(f"{prefix}_tree_invalid"))
        page_total = body.get("total_count")
        if type(page_total) is not int or not 0 <= page_total <= _http.MAX_ENTRIES:
            raise ValueError(f"{prefix}_tree_invalid")
        if total is None:
            total = page_total
        elif page_total != total:
            raise ValueError(f"{prefix}_tree_incomplete")
        collected.extend(rows)
        if len(collected) > total:
            raise ValueError(f"{prefix}_tree_incomplete")
        if len(collected) == total:
            # Gitea sets truncated=true on the final page only when its recursive
            # 100k/7MiB cap clipped entries; Forgejo sets it whenever total > per_page.
            if body["truncated"] and (prefix == "gitea" or total <= TREE_PER_PAGE):
                return None
            # Check for explicit truncated subtree only when not multi-page Forgejo behavior.
            if body["truncated"] and any(
                e.get("type") == "tree" and e.get("path") == "." for e in collected
            ):
                return None
            return collected
        if not rows:
            return None
        page += 1


def _walk_subtrees(api: _Client, repo_path: str, commit: str, prefix: str) -> list[dict[str, Any]]:
    levels: list[tuple[str, str, frozenset[str]]] = [("", commit, frozenset())]
    entries: list[dict[str, Any]] = []
    seen_paths: set[str] = set()
    while levels:
        base_path, node_sha, ancestors = levels.pop()
        if node_sha in ancestors or len(ancestors) >= 100:
            raise ValueError(f"{prefix}_tree_cycle")
        page = 1
        total: int | None = None
        count = 0
        while True:
            body = api.get(
                f"{repo_path}/git/trees/{node_sha}",
                params={"page": page, "per_page": TREE_PER_PAGE},
            )
            if not isinstance(body, dict) or not isinstance(body.get("truncated"), bool):
                raise ValueError(f"{prefix}_tree_invalid")
            rows = _http.entries(body.get("tree"), ValueError(f"{prefix}_tree_invalid"))
            page_total = body.get("total_count")
            if type(page_total) is not int or not 0 <= page_total <= _http.MAX_ENTRIES:
                raise ValueError(f"{prefix}_tree_invalid")
            if total is None:
                total = page_total
            elif page_total != total:
                raise ValueError(f"{prefix}_tree_incomplete")
            count += len(rows)
            for row in rows:
                path, kind, mode = row.get("path"), row.get("type"), row.get("mode")
                if (
                    not isinstance(path, str)
                    or not path
                    or "\0" in path
                    or any(part in ("", ".", "..") for part in path.split("/"))
                    or kind not in _TREE_MODES
                    or mode not in _TREE_MODES[kind]
                ):
                    raise ValueError(f"{prefix}_tree_invalid")
                full = base_path + path
                if (
                    len(full.encode()) > 4096
                    or full in seen_paths
                    or len(seen_paths) >= _http.MAX_ENTRIES
                ):
                    raise ValueError(f"{prefix}_tree_limit")
                seen_paths.add(full)
                entry_sha = _sha(row.get("sha"), prefix)
                if kind == "tree":
                    levels.append((full + "/", entry_sha, ancestors | {node_sha}))
                else:
                    entries.append({**row, "path": full})
            if count > total:
                raise ValueError(f"{prefix}_tree_incomplete")
            if count == total:
                break
            if not rows:
                raise ValueError(f"{prefix}_tree_incomplete")
            page += 1
    return entries


class ForgeSnapshot(Snapshot[ConfigModel, ConfigModel]):
    """Fixed-reader Gitea and Forgejo connector over issues, pull requests and files."""

    _spec: ForgeSpec

    def _upserts(self, known: dict[str, str], seen: set[str]) -> Iterator[Upsert]:
        for doc in self._scan(seen):
            change = self._document_change(doc)
            if isinstance(doc, _RepoFile):
                if known.get(doc.root_id) == change.source_revision:
                    continue
                rendered = doc.materialize(change, self.context.limits.document_max_bytes)
                if rendered is None:
                    seen.remove(doc.root_id)
                    continue
                yield rendered
            elif known.get(doc.root_id) != change.source_revision:
                yield change

    def documents(self) -> Iterator[Document]:
        prefix = self._spec.name
        scope = cast(_Scope, self.context.scope)
        settings = cast(_Settings, self.context.settings)
        owner = scope.owner
        repository = scope.repository
        token_value = settings.token
        endpoint = settings.api_endpoint
        repo_path = f"/api/v1/repos/{quote(owner, safe='')}/{quote(repository, safe='')}"
        headers = {
            "Authorization": f"token {token_value.reveal()}",
            "Accept": "application/json",
        }
        with client(endpoint, headers) as api:
            info = api.get(repo_path, params={})
            if not isinstance(info, dict):
                raise ValueError(f"{prefix}_response_invalid")
            repo_id = _id(info.get("id"), prefix)
            full_name = info.get("full_name")
            html_url = info.get("html_url")
            if (
                not isinstance(full_name, str)
                or full_name.lower() != f"{owner}/{repository}".lower()
                or not isinstance(html_url, str)
                or not html_url.startswith(api.origin + "/")
                or any(
                    flag in info and type(info[flag]) is not bool
                    for flag in ("has_issues", "has_pull_requests", "empty")
                )
            ):
                raise ValueError(f"{prefix}_response_invalid")
            repo_html = html_url.rstrip("/")

            if scope.issues and info.get("has_issues", True) is not False:
                yield from self._conversations(
                    api, repo_path, full_name, repo_id, is_pr=False, comments=scope.comments
                )
            if scope.pull_requests and info.get("has_pull_requests", True) is not False:
                yield from self._conversations(
                    api, repo_path, full_name, repo_id, is_pr=True, comments=scope.comments
                )
            if (scope.prose or scope.code) and info.get("empty") is not True:
                yield from self._files(api, info, repo_path, full_name, repo_html, repo_id, scope)

    def _conversations(
        self,
        api: _Client,
        repo_path: str,
        project: str,
        repo_id: int,
        *,
        is_pr: bool,
        comments: bool,
    ) -> Iterator[_Conversation]:
        prefix = self._spec.name
        feed_type = "pulls" if is_pr else "issues"
        kind = "pr" if is_pr else "issue"
        for item in _paged(
            api,
            f"{repo_path}/issues",
            prefix,
            type=feed_type,
            state="all",
            sort="oldest",
        ):
            item_id = _id(item.get("id"), prefix)
            number = _id(item.get("number"), prefix)
            title = item.get("title")
            body = item.get("body")
            state = item.get("state")
            html_url = item.get("html_url")
            pr_meta = item.get("pull_request")
            if is_pr:
                if not isinstance(pr_meta, dict):
                    raise ValueError(f"{prefix}_response_invalid")
                status = "merged" if pr_meta.get("merged") is True else state
            else:
                if pr_meta is not None:
                    raise ValueError(f"{prefix}_response_invalid")
                status = state
            if (
                not isinstance(title, str)
                or not title.strip()
                or ("body" in item and not isinstance(body, str | None))
                or not isinstance(status, str)
                or not status
                or not isinstance(html_url, str)
                or not html_url.startswith(api.origin + "/")
            ):
                raise ValueError(f"{prefix}_response_invalid")
            updated_at = _timestamp(item.get("updated_at"), prefix)
            notes = (
                (
                    lambda it=item, num=number, url=html_url: self._notes(
                        api, repo_path, project, num, url, it, is_pr=is_pr
                    )
                )
                if comments
                else None
            )
            yield _Conversation(
                f"{prefix}:repo:{repo_id}:{kind}:{item_id}",
                f"{prefix}-{kind}",
                html_url,
                title,
                body or "",
                project=project,
                status=status,
                updated_at=updated_at,
                notes=notes,
            )

    def _notes(
        self,
        api: _Client,
        repo_path: str,
        project: str,
        number: int,
        parent_url: str,
        item: dict[str, Any],
        *,
        is_pr: bool,
    ) -> Iterator[str]:
        prefix = self._spec.name
        count = item.get("comments")
        if not (type(count) is int and count == 0):
            seen: set[int] = set()
            for entry in _unpaged(api, f"{repo_path}/issues/{number}/comments", prefix):
                cid = _id(entry.get("id"), prefix)
                if cid in seen or len(seen) >= _http.MAX_ENTRIES:
                    raise ValueError(f"{prefix}_identity_invalid")
                seen.add(cid)
                _same_parent_url(
                    entry.get("pull_request_url" if is_pr else "issue_url"),
                    api.origin,
                    project,
                    f"{'pulls' if is_pr else 'issues'}/{number}",
                    prefix,
                )
                body = entry.get("body")
                if not isinstance(body, str):
                    raise ValueError(f"{prefix}_response_invalid")
                stamp = _timestamp(entry.get("created_at"), prefix)
                link = entry.get("html_url")
                if link is None:
                    link = f"{parent_url}#issuecomment-{cid}"
                elif not isinstance(link, str) or not link.startswith(api.origin + "/"):
                    raise ValueError(f"{prefix}_response_invalid")
                yield f"{_author(entry.get('user'), prefix)} ({stamp.date()}): <{link}>\n{body}"

        if not is_pr:
            return
        seen_reviews: set[int] = set()
        for review in _paged(api, f"{repo_path}/pulls/{number}/reviews", prefix):
            rid = _id(review.get("id"), prefix)
            if rid in seen_reviews or len(seen_reviews) >= _http.MAX_ENTRIES:
                raise ValueError(f"{prefix}_identity_invalid")
            seen_reviews.add(rid)
            if review.get("state") == "PENDING":
                continue
            _same_parent_url(
                review.get("pull_request_url"),
                api.origin,
                project,
                f"pulls/{number}",
                prefix,
            )
            rbody = review.get("body")
            if rbody is not None and not isinstance(rbody, str):
                raise ValueError(f"{prefix}_response_invalid")
            submitted = review.get("submitted_at")
            if isinstance(rbody, str) and rbody.strip():
                stamp = (
                    _timestamp(submitted, prefix)
                    if submitted is not None
                    else _timestamp(item.get("updated_at"), prefix)
                )
                link = review.get("html_url")
                if link is None:
                    link = f"{parent_url}#pullrequestreview-{rid}"
                elif not isinstance(link, str) or not link.startswith(api.origin + "/"):
                    raise ValueError(f"{prefix}_response_invalid")
                yield f"{_author(review.get('user'), prefix)} ({stamp.date()}): <{link}>\n{rbody}"

            rcount = review.get("comments_count")
            if not (type(rcount) is int and rcount == 0):
                seen_rc: set[int] = set()
                for comment in _unpaged(
                    api, f"{repo_path}/pulls/{number}/reviews/{rid}/comments", prefix
                ):
                    rcid = _id(comment.get("id"), prefix)
                    if rcid in seen_rc or len(seen_rc) >= _http.MAX_ENTRIES:
                        raise ValueError(f"{prefix}_identity_invalid")
                    seen_rc.add(rcid)
                    review_ref = comment.get("pull_request_review_id")
                    if review_ref is not None and _id(review_ref, prefix) != rid:
                        raise ValueError(f"{prefix}_parent_mismatch")
                    _same_parent_url(
                        comment.get("pull_request_url"),
                        api.origin,
                        project,
                        f"pulls/{number}",
                        prefix,
                    )
                    cbody = comment.get("body")
                    if not isinstance(cbody, str):
                        raise ValueError(f"{prefix}_response_invalid")
                    stamp = _timestamp(comment.get("created_at"), prefix)
                    link = comment.get("html_url")
                    if link is None:
                        link = f"{parent_url}/files#comment-{rcid}"
                    elif not isinstance(link, str) or not link.startswith(api.origin + "/"):
                        raise ValueError(f"{prefix}_response_invalid")
                    author = _author(comment.get("user"), prefix)
                    yield f"{author} ({stamp.date()}): <{link}>\n{cbody}"

    def _files(
        self,
        api: _Client,
        info: dict[str, Any],
        repo_path: str,
        project: str,
        repo_html: str,
        repo_id: int,
        scope: _Scope,
    ) -> Iterator[_RepoFile]:
        prefix = self._spec.name
        branch = scope.branch or info.get("default_branch")
        if (
            not isinstance(branch, str)
            or not branch
            or len(branch.encode()) > 1024
            or "\0" in branch
            or any(part in ("", ".", "..") for part in branch.split("/"))
        ):
            raise ValueError(f"{prefix}_branch_invalid")

        def head() -> str:
            body = api.get(f"{repo_path}/branches/{quote(branch, safe='')}", params={})
            if (
                not isinstance(body, dict)
                or body.get("name") != branch
                or not isinstance(body.get("commit"), dict)
            ):
                raise ValueError(f"{prefix}_branch_invalid")
            return _sha(body["commit"].get("id"), prefix)

        commit = consistent_read(head, error=f"{prefix}_branch_unstable")
        tree = _walk_recursive_tree(api, repo_path, commit, prefix)
        if tree is None:
            tree = _walk_subtrees(api, repo_path, commit, prefix)

        seen_paths: set[str] = set()
        for entry in tree:
            path, kind, mode = entry.get("path"), entry.get("type"), entry.get("mode")
            if (
                not isinstance(path, str)
                or not path
                or len(path.encode()) > 4096
                or "\0" in path
                or any(part in ("", ".", "..") for part in path.split("/"))
                or kind not in _TREE_MODES
                or mode not in _TREE_MODES[kind]
                or path in seen_paths
            ):
                raise ValueError(f"{prefix}_tree_invalid")
            seen_paths.add(path)
            blob_sha = _sha(entry.get("sha"), prefix)
            size = entry.get("size")
            if "size" in entry and size is not None and (type(size) is not int or size < 0):
                raise ValueError(f"{prefix}_tree_invalid")
            if (
                kind == "blob"
                and mode in ("100644", "100755")
                and eligible(path, prose=scope.prose, code=scope.code)
                and blob_sha != _blob_digest(b"", len(blob_sha))
                and size != 0
            ):
                identity = hashlib.sha256(f"{branch}\0{path}".encode()).hexdigest()
                yield _RepoFile(
                    f"{prefix}:repo:{repo_id}:file:{identity}",
                    f"{prefix}-file",
                    f"{repo_html}/src/branch/{quote(branch)}/{quote(path)}",
                    path,
                    blob_sha,
                    api,
                    repo_path,
                    prefix,
                    size if type(size) is int else None,
                    project=project,
                )
