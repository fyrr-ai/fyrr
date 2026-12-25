"""Repository identity, safe cursors and conversation discovery hints."""

from __future__ import annotations

import base64
import hashlib
import json
import re
import zlib
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any

from ..validate import MAX_CURSOR_BYTES
from .client import Client, instant, number, object_id
from .config import Scope, SelectedRepository, valid_name


class FeedKind(StrEnum):
    ISSUE = "issue"
    PR = "pr"


@dataclass(frozen=True)
class Repository:
    id: int
    name: str
    visibility: str
    owner_id: int
    owner_type: str
    archived: bool

    @property
    def path(self) -> str:
        return f"/repos/{self.name}"

    def verify(self, client: Client):
        if self.read(client, self.id) != self:
            raise ValueError("github_repository_changed_during_read")

    @classmethod
    def read(cls, client: Client, repo_id: int) -> Repository:
        body = client.get(f"/repositories/{repo_id}")
        name, owner = body.get("full_name"), body.get("owner")
        if object_id(body) != repo_id or not isinstance(name, str) or not valid_name(name):
            raise ValueError("github_repository_invalid")
        if not isinstance(owner, dict) or owner.get("type") not in ("User", "Organization"):
            raise ValueError("github_repository_invalid")
        visibility = body.get("visibility")
        if visibility not in ("private", "public", "internal") or not isinstance(
            body.get("archived"), bool
        ):
            raise ValueError("github_repository_invalid")
        return cls(repo_id, name, visibility, object_id(owner), owner["type"], body["archived"])


def inventory(client: Client, scope: Scope) -> dict[int, tuple[str, str | None]]:
    by_name = any(item.id is None for item in scope.repositories)
    defaults = any(item.branch is None for item in scope.repositories)
    found: dict[int, tuple[str, str | None]] = {}
    names: set[str] = set()
    for entries in client.pages("/installation/repositories", key="repositories"):
        for entry in entries:
            repo_id = object_id(entry)
            if repo_id in found:
                raise ValueError("github_inventory_duplicate")
            name = entry.get("full_name") if by_name else ""
            if not isinstance(name, str) or (by_name and not valid_name(name)):
                raise ValueError("github_repository_invalid")
            if by_name:
                if name.lower() in names:
                    raise ValueError("github_inventory_duplicate")
                names.add(name.lower())
            found[repo_id] = (name, entry.get("default_branch") if defaults else None)
    return found


@dataclass(frozen=True)
class ConversationRef:
    repo_id: int
    kind: FeedKind
    id: int
    number: int

    @property
    def root(self) -> str:
        return f"github:repo:{self.repo_id}:{self.kind}:{self.id}:{self.number}"

    @classmethod
    def decode(cls, root: str) -> ConversationRef | None:
        match = re.fullmatch(
            r"github:repo:([1-9][0-9]*):(issue|pr):([1-9][0-9]*):([1-9][0-9]*)", root
        )
        if not match:
            return None
        repo, kind, item, ordinal = match.groups()
        return cls(number(int(repo)), FeedKind(kind), number(int(item)), number(int(ordinal)))


#: What a feed is asked for again: a change can be listed late.
OVERLAP = timedelta(hours=1)


@dataclass
class RepoCursor:
    #: When the last walk through all feeds began that came to their end.
    since: str | None = None
    commit: str | None = None
    rotate: tuple[int, int] = (0, 0)
    refresh_step: int | None = None
    rotation_start: int | None = None
    #: The walk that has not: when it began, and the feed, the second and the ID of the last
    #: entry it is done with. The feeds are conversations, issue comments, review comments.
    walk: tuple[int, ...] = ()
    #: The index of the next file, while not all are done.
    file: int = 0

    def start(self, feed: int) -> datetime | None:
        """What the walk lists a feed from."""
        if self.walk and self.walk[1] == feed:
            # The rest of the last second, too.
            return datetime.fromtimestamp(self.walk[2] - 1, UTC)
        since = instant(self.since)
        return None if since is None else since - OVERLAP


REFRESH_TARGET = 12 * 60 * 60


def refresh_budget(count: int, elapsed: int) -> int:
    """Complete within the whole polls available in 12h at the observed cadence."""
    polls = max(1, REFRESH_TARGET // max(1, elapsed))
    return (count + polls - 1) // polls


@dataclass
class Cursor:
    fingerprint: str
    repos: dict[int, RepoCursor] = field(default_factory=dict)
    observed: set[int] = field(default_factory=set)
    #: The repository in which the last run stopped, if there are others: the next one begins
    #: with the one after it.
    turn: int | None = None
    #: The reset of GitHub's hourly limit before which a run last stopped for what it leaves.
    spent: int = 0
    #: The roots of the conversations that GitHub denied an unfinished run, until it answers for
    #: them. The next one asks for them again: the delete is handed over, and no feed may list them.
    denied: list[str] = field(default_factory=list)
    skipped: int | None = None

    @classmethod
    def decode(cls, text: str | None, scope: Scope) -> Cursor:
        fingerprint = hashlib.sha256(
            json.dumps(
                [
                    [
                        r.id if r.id else [r.name, r.pattern, r.exclude],
                        r.branch,
                        r.issues,
                        r.pull_requests,
                        r.prose,
                        r.code,
                    ]
                    for r in scope.repositories
                ],
                separators=(",", ":"),
            ).encode()
        ).hexdigest()
        fresh = cls(fingerprint)
        if text is None:
            return fresh
        try:
            if len(text.encode()) > MAX_CURSOR_BYTES:
                raise ValueError
            if text.startswith("Z"):
                stream = zlib.decompressobj()
                raw = stream.decompress(base64.b85decode(text[1:]), 256 * 1024)
                if not stream.eof or stream.unused_data:
                    raise ValueError
                text = raw.decode("ascii")
            body = json.loads(text)
            if (
                body["v"] != 1
                or not isinstance(body["repos"], dict)
                or not isinstance(body["observed"], list)
            ):
                raise ValueError
            observed = {number(value) for value in body["observed"]}
            ids = {repo.id for repo in scope.repositories}
            fresh.observed = observed if None in ids else observed.intersection(ids)
            if body["scope"] != fingerprint:
                return fresh
            for key, value in body["repos"].items():
                repo_id = number(int(key))
                if (
                    key != str(repo_id)
                    or not isinstance(value, dict)
                    or set(value) - {"walk", "file"}
                    != {"since", "commit", "rotate", "refresh_step", "rotation_start"}
                ):
                    raise ValueError
                since, commit, rotate = value["since"], value["commit"], value["rotate"]
                if since is not None and instant(since) is None:
                    raise ValueError
                if commit is not None and (
                    not isinstance(commit, str)
                    or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", commit)
                ):
                    raise ValueError
                if (
                    not isinstance(rotate, list)
                    or len(rotate) != 2
                    or any(
                        not isinstance(value, int) or isinstance(value, bool) for value in rotate
                    )
                    or not 0 <= rotate[0] < 1 << 63
                    or rotate[1] not in (0, 1)
                ):
                    raise ValueError
                timestamps = [value[key] for key in ("refresh_step", "rotation_start")]
                if any(
                    stamp is not None
                    and (
                        not isinstance(stamp, int)
                        or isinstance(stamp, bool)
                        or not 0 <= stamp < 1 << 63
                    )
                    for stamp in timestamps
                ):
                    raise ValueError
                walk = value.get("walk", ())
                if "walk" in value and (
                    not isinstance(walk, list)
                    or len(walk) != 4
                    or type(walk[1]) is not int
                    or walk[1] not in ((0,) if since is None else (0, 1, 2))
                    or not all(number(part) for part in (walk[0], walk[2], walk[3]))
                    # Within what `datetime` holds.
                    or max(walk[0], walk[2]) >= 1 << 37
                ):
                    raise ValueError
                fresh.repos[repo_id] = RepoCursor(
                    since,
                    commit,
                    tuple(rotate),
                    timestamps[0],
                    timestamps[1],
                    walk=tuple(walk),
                    file=number(value["file"]) if "file" in value else 0,
                )
            if "turn" in body:
                fresh.turn = number(body["turn"])
            if "spent" in body:
                fresh.spent = number(body["spent"])
            fresh.denied = list(body.get("denied", []))
            refs = [ConversationRef.decode(root) for root in fresh.denied]
            used = {*fresh.repos, fresh.turn or 0, *(ref and ref.repo_id for ref in refs)}
            if None in used or (None not in ids and used - {0, *ids}):
                raise ValueError
            return fresh
        except (ValueError, TypeError, KeyError, AttributeError, RecursionError, zlib.error):
            raise ValueError("github_cursor_invalid") from None

    def encode(self) -> str:
        text = json.dumps(
            {
                "v": 1,
                "scope": self.fingerprint,
                "observed": sorted(self.observed),
                **({"skipped": self.skipped} if self.skipped is not None else {}),
                "repos": {
                    str(key): {
                        "since": r.since,
                        # Only legacy scopes record the last head. Resuming uses
                        # the file position and blob revisions, never that head.
                        "commit": None if r.walk or r.file or len(self.repos) > 64 else r.commit,
                        "rotate": r.rotate,
                        "refresh_step": r.refresh_step,
                        "rotation_start": r.rotation_start,
                        # Only while unfinished: an older version refuses them.
                        **({"walk": r.walk} if r.walk else {}),
                        **({"file": r.file} if r.file else {}),
                    }
                    for key, r in sorted(self.repos.items())
                },
                **({"turn": self.turn} if self.turn else {}),
                **({"spent": self.spent} if self.spent else {}),
                **({"denied": self.denied} if self.denied else {}),
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        if MAX_CURSOR_BYTES < len(text) <= 256 * 1024:
            text = "Z" + base64.b85encode(zlib.compress(text.encode())).decode()
        if len(text) > MAX_CURSOR_BYTES:
            raise ValueError("github_cursor_limit")
        return text


def listed(client: Client, repo: Repository, scope: SelectedRepository, start: datetime | None):
    """The issues and pull requests the scope takes, as the feed lists them, oldest update first."""
    if not (scope.issues or scope.pull_requests):
        return
    params: dict[str, Any] = {"state": "all", "sort": "updated", "direction": "asc"}
    if start is not None:
        params["since"] = start.isoformat()
    for entries in client.updated(repo.path + "/issues", params, repository=repo.id):
        repo.verify(client)
        for entry in entries:
            if scope.pull_requests if "pull_request" in entry else scope.issues:
                yield entry


def _place(feed: int, entry: dict[str, Any]) -> tuple[int, ...]:
    return feed, int(datetime.fromisoformat(entry["updated_at"]).timestamp()), object_id(entry)


def conversations(client: Client, repo: Repository, scope: SelectedRepository, place: RepoCursor):
    """The conversations that the walk has not read, each with the walk's place after it."""
    done = place.walk[1:]
    if done > (1,):
        return
    for entry in listed(client, repo, scope, place.start(0)):
        after = _place(0, entry)
        if after <= done:
            continue
        ordinal = number(entry.get("number"))
        if "pull_request" in entry:
            parent = client.get(repo.path + f"/pulls/{ordinal}")
            repo.verify(client)
            yield ConversationRef(repo.id, FeedKind.PR, object_id(parent), ordinal), after
        else:
            yield ConversationRef(repo.id, FeedKind.ISSUE, object_id(entry), ordinal), after


def comment_hints(client: Client, repo: Repository, scope: SelectedRepository, place: RepoCursor):
    """The same for the conversations of changed comments; `None` for one out of the scope."""
    done = place.walk[1:]
    feeds = ["/issues/comments"] if scope.issues or scope.pull_requests else []
    if scope.pull_requests:
        feeds.append("/pulls/comments")
    for feed, endpoint in enumerate(feeds, 1):
        start = place.start(feed)
        # The first walk has none: it reads all comments after it began.
        if start is None or done > (feed + 1,):
            continue
        params = {"since": start.isoformat(), "sort": "updated", "direction": "asc"}
        for entries in client.updated(repo.path + endpoint, params, repository=repo.id):
            repo.verify(client)
            for entry in entries:
                after = _place(feed, entry)
                if after <= done:
                    continue
                link = entry.get("issue_url") or entry.get("pull_request_url")
                prefix = client.origin + repo.path
                match = (
                    re.fullmatch(re.escape(prefix) + r"/(issues|pulls)/([1-9][0-9]*)", link)
                    if isinstance(link, str)
                    else None
                )
                if match is None:
                    raise ValueError("github_response_invalid")
                kind, ordinal = match.groups()
                parent = client.get(repo.path + f"/{kind}/{ordinal}")
                is_pr = kind == "pulls" or "pull_request" in parent
                ref = None
                if is_pr and scope.pull_requests:
                    if kind != "pulls":
                        parent = client.get(repo.path + f"/pulls/{ordinal}")
                    ref = ConversationRef(
                        repo.id, FeedKind.PR, object_id(parent), number(int(ordinal))
                    )
                elif not is_pr and scope.issues:
                    ref = ConversationRef(
                        repo.id, FeedKind.ISSUE, object_id(parent), number(int(ordinal))
                    )
                yield ref, after
