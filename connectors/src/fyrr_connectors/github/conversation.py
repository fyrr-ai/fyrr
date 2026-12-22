"""Reading one GitHub conversation: its parent, comments and reviews."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

from .._http import MAX_ENTRIES
from ..arrow import Delete, Upsert
from . import render
from .client import ApiError, ResponseLimit, instant, object_id
from .feeds import ConversationRef, FeedKind, Repository

if TYPE_CHECKING:
    from .connector import GitHub


def gone(error: ApiError, repo: Repository) -> bool:
    """Whether a conversation's own read says it left the repository. GitHub answers
    410 for a deleted issue, and for every issue while the repository's Issues are off."""
    return error.status == 404 or error.moved or (error.status == 410 and repo.has_issues)


def parent(connector: GitHub, repo: Repository, ref: ConversationRef) -> dict[str, Any]:
    endpoint = "pulls" if ref.kind == FeedKind.PR else "issues"
    parent = connector.client.get(repo.path + f"/{endpoint}/{ref.number}")
    repo.verify(connector.client)
    if object_id(parent) != ref.id or parent.get("number") != ref.number:
        raise ValueError("github_object_identity_changed")
    # GitHub list payloads are hints. The fetched resource's repository
    # binding is mandatory before any body is ingested.
    if ref.kind == FeedKind.PR:
        base = parent.get("base")
        owner = base.get("repo") if isinstance(base, dict) else None
        if not isinstance(owner, dict) or object_id(owner) != repo.id:
            raise ValueError("github_object_parent_changed")
    elif parent.get("repository_url") != connector.client.origin + repo.path:
        raise ValueError("github_object_parent_changed")
    return parent


def part(
    connector: GitHub, repo: Repository, ref: ConversationRef, entry: dict[str, Any], kind: str
):
    object_id(entry)
    endpoint = "issues" if kind == "comment" else "pulls"
    key = "issue_url" if kind == "comment" else "pull_request_url"
    if entry.get(key) != connector.client.origin + repo.path + f"/{endpoint}/{ref.number}":
        raise ValueError("github_child_parent_changed")
    keys = (
        "id",
        "body",
        "created_at",
        "updated_at",
        "submitted_at",
        "state",
        "path",
        "line",
        "original_line",
    )
    user = entry.get("user")
    return {
        **{key: entry[key] for key in keys if key in entry},
        "login": user.get("login") if isinstance(user, dict) else None,
        "association": entry.get("author_association"),
        "kind": kind,
    }


def conversation(
    connector: GitHub, repo: Repository, ref: ConversationRef, before: dict[str, Any]
) -> render.Rendered:
    previous = None
    for _ in range(3):
        current = conversation_once(connector, repo, ref, before)
        if previous is not None and current.revision == previous.revision:
            return current
        previous = current
    raise ValueError("github_children_changed_during_read")


def conversation_once(
    connector: GitHub, repo: Repository, ref: ConversationRef, before: dict[str, Any]
) -> render.Rendered:
    parts: list[dict[str, Any]] = []
    text_bytes = len(render.opening(before, connector.context.limits.document_max_bytes).encode())
    metadata_bytes = 0

    def keep(part: dict[str, Any]):
        nonlocal text_bytes, metadata_bytes
        text_bytes += len(
            render.text(part.get("body"), connector.context.limits.document_max_bytes).encode()
        )
        metadata_bytes += len(json.dumps(part).encode())
        if (
            text_bytes > connector.context.limits.document_max_bytes
            or metadata_bytes > connector.context.limits.max_bytes
            or len(parts) >= MAX_ENTRIES
        ):
            raise render.InvalidDocument
        parts.append(part)

    for entries in connector.client.pages(
        repo.path + f"/issues/{ref.number}/comments", repository=repo.id
    ):
        for entry in entries:
            keep(part(connector, repo, ref, entry, "comment"))
    if ref.kind == FeedKind.PR:
        submitted: set[int] = set()
        for entries in connector.client.pages(
            repo.path + f"/pulls/{ref.number}/reviews", repository=repo.id
        ):
            for entry in entries:
                review_id = object_id(entry)
                if entry.get("state") == "PENDING":
                    continue
                if (
                    entry.get("state")
                    not in (
                        "APPROVED",
                        "CHANGES_REQUESTED",
                        "COMMENTED",
                        "DISMISSED",
                    )
                    or instant(entry.get("submitted_at")) is None
                ):
                    raise ValueError("github_review_invalid")
                submitted.add(review_id)
                keep(part(connector, repo, ref, entry, "review"))
        for entries in connector.client.pages(
            repo.path + f"/pulls/{ref.number}/comments", repository=repo.id
        ):
            for entry in entries:
                object_id(entry)
                comment_review_id = entry.get("pull_request_review_id")
                if comment_review_id is not None and (
                    not isinstance(comment_review_id, int)
                    or isinstance(comment_review_id, bool)
                    or comment_review_id <= 0
                ):
                    raise ValueError("github_review_invalid")
                if comment_review_id in submitted:
                    keep(part(connector, repo, ref, entry, "inline"))
    if len(parts) > MAX_ENTRIES or len({(part["kind"], part["id"]) for part in parts}) != len(
        parts
    ):
        raise ValueError("github_children_invalid")
    after = parent(connector, repo, ref)
    # An edit shows as another revision in the next read, see `conversation`. The
    # whole payload also changes with a push to the repository or a mergeability job.
    if ("pull_request" in before) != ("pull_request" in after):
        raise ValueError("github_object_changed_during_read")
    return render.conversation(repo, ref, after, parts, connector.context.limits.document_max_bytes)


def read(connector: GitHub, repo: Repository, ref: ConversationRef) -> Upsert | Delete | None:
    try:
        before = parent(connector, repo, ref)
    except ApiError as error:
        if not gone(error, repo):
            raise
        if Repository.read(connector.client, repo.id) != repo:
            raise ValueError("github_repository_moved_during_read") from None
        if connector._lookup(ref.root):
            return Delete(root_id=ref.root, source_revision="absent")
        return None
    try:
        rendered = conversation(connector, repo, ref, before)
    except (render.InvalidDocument, ResponseLimit):
        return connector._bad(ref.root, repo, "github-conversation", [ref.id, ref.number])
    return connector._upsert(ref.root, rendered)
