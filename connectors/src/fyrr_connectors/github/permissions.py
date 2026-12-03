"""Effective private-repository access, flattened to stable human user IDs."""

from __future__ import annotations

from dataclasses import dataclass

from .._http import MAX_ENTRIES
from ..connector import SourceUser
from ..validate import MAX_READERS
from .client import Client, object_id
from .feeds import Repository

#: Complete reads of a collaborator list, two of which must agree.
COLLABORATOR_READS = 4


def container(repo_id: int) -> str:
    return f"github:repo:{repo_id}"


def collaborators(client: Client, repo: Repository) -> dict[int, bool]:
    """Whether each listed collaborator may read `repo`, from every page. The
    list is paged by offset: a change between two pages shifts it, so a single
    read can keep an entry that is gone and miss one that is there. Two
    complete reads in a row that agree are taken; `github_acl_snapshot_unstable`
    if none do within `COLLABORATOR_READS`."""
    previous: dict[int, bool] | None = None
    for _ in range(COLLABORATOR_READS):
        effective: dict[int, bool] = {}
        count = 0
        for entries in client.pages(
            repo.path + "/collaborators", {"affiliation": "all"}, repository=repo.id
        ):
            for entry in entries:
                count += 1
                if count > MAX_ENTRIES:
                    raise ValueError("github_acl_snapshot_limit")
                user_id = object_id(entry)
                kind = entry.get("type")
                permissions = entry.get("permissions")
                if not isinstance(permissions, dict) or not isinstance(
                    permissions.get("pull"), bool
                ):
                    raise ValueError("github_permissions_incomplete")
                # A later contradictory entry wins. Never use login,
                # profile e-mail, role name, invitations or a bot grant.
                effective[user_id] = kind == "User" and permissions["pull"]
        if effective == previous:
            return effective
        previous = effective
    raise ValueError("github_acl_snapshot_unstable")


@dataclass(frozen=True)
class AccessSnapshot:
    readers: dict[int, tuple[str, ...]]
    users: tuple[SourceUser, ...]

    @classmethod
    def read(cls, client: Client, repos: dict[int, Repository]) -> AccessSnapshot:
        grants: dict[int, tuple[str, ...]] = {}
        humans: set[int] = set()
        count = 0
        for repo_id, repo in repos.items():
            if repo.visibility != "private":
                raise ValueError("github_sync_private_only")
            effective = collaborators(client, repo)
            count += len(effective)
            if count > MAX_ENTRIES:
                raise ValueError("github_acl_snapshot_limit")
            repo.verify(client)
            if repo.owner_type == "User":
                effective[repo.owner_id] = True
            readers = sorted(user_id for user_id, allowed in effective.items() if allowed)
            if len(readers) > MAX_READERS:
                raise ValueError("github_readers_limit")
            humans.update(readers)
            grants[repo_id] = tuple(f"usr:github.com:{user_id}" for user_id in readers)
        for repo in repos.values():
            repo.verify(client)
        users = tuple(
            SourceUser(id=f"github.com:{user_id}", active=True) for user_id in sorted(humans)
        )
        return cls(grants, users)
