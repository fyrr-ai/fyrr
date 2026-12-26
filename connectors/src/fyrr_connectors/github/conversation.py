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


#: What a document takes from its parent, and the counts that a deleted comment
#: moves: it leaves `updated_at` as it was.
FACTS = (
    "title",
    "body",
    "state",
    "merged_at",
    "labels",
    "type",
    "assignees",
    "assignee",
    "user",
    "created_at",
    "updated_at",
    "comments",
    "review_comments",
)


def fetch(connector: GitHub, repo: Repository, ref: ConversationRef) -> dict[str, Any]:
    endpoint = "pulls" if ref.kind == FeedKind.PR else "issues"
    return connector.client.get(repo.path + f"/{endpoint}/{ref.number}")


def checked(
    connector: GitHub, repo: Repository, ref: ConversationRef, parent: dict[str, Any]
) -> dict[str, Any]:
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


def find(
    connector: GitHub, repo: Repository, ref: ConversationRef, *, twice: bool = False
) -> dict[str, Any] | None:
    """The conversation's parent, or `None` when it left the repository: with `twice`, after a
    second 404."""
    for _ in range(2):
        try:
            found = fetch(connector, repo, ref)
        except ApiError as error:
            if error.moved or (error.status == 404 and not twice):
                return None
            # GitHub answers 410 for a deleted issue, and for every issue while the
            # repository's Issues are off: only two in a row, each with Issues on
            # right after it, count.
            if error.status != 404 and (
                error.status != 410
                or connector.client.get(f"/repositories/{repo.id}").get("has_issues") is not True
            ):
                raise
        else:
            # Outside the handler: a repository that answers 404 says nothing of the issue.
            return checked(connector, repo, ref, found)
    return None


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
    """Reads until two rounds render the same revision. A round whose parent changed
    does not count: after one change, in the first or the second, two are left."""
    previous = None
    for _ in range(4):
        parts = children(connector, repo, ref, before)
        after = checked(connector, repo, ref, fetch(connector, repo, ref))
        if ("pull_request" in before) != ("pull_request" in after):
            raise ValueError("github_object_changed_during_read")
        # Not the whole payload: a push to the repository or a mergeability job changes it too.
        steady = all(before.get(key) == after.get(key) for key in FACTS)
        before = after
        if steady:
            current = render.conversation(
                repo,
                ref,
                after,
                parts,
                connector.context.limits.document_max_bytes,
                by_id=connector.items[repo.id].by_pattern,
                known=connector._lookup(ref.root),
            )
            if previous is not None and current.revision == previous.revision:
                return current
            previous = current
    raise ValueError("github_children_changed_during_read")


def children(
    connector: GitHub, repo: Repository, ref: ConversationRef, before: dict[str, Any]
) -> list[dict[str, Any]]:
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
    return parts


def read(connector: GitHub, repo: Repository, ref: ConversationRef) -> Upsert | Delete | None:
    # A 404 can pass, and its delete be published before the run reads the conversation again.
    before = find(connector, repo, ref, twice=True)
    if before is None:
        if Repository.read(connector.client, repo.id) != repo:
            raise ValueError("github_repository_moved_during_read")
        if connector._lookup(ref.root):
            return Delete(root_id=ref.root, source_revision="absent")
        return None
    try:
        rendered = conversation(connector, repo, ref, before)
    except (render.InvalidDocument, ResponseLimit):
        return connector._bad(ref.root, repo, "github-conversation", [ref.id, ref.number])
    return connector._upsert(ref.root, rendered)
