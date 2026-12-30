"""Mattermost channel history. A since response cannot prove a post is gone."""

import re
from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from fnmatch import fnmatchcase
from itertools import count
from typing import NamedTuple

from .. import _http
from .._snapshot import MAX_KNOWN, Document, Snapshot
from .._snapshot_http import client
from ..arrow import Delete, Upsert
from ..connector import ContentBatch, ContentBatcher, ListingBatch
from ..slack.feeds import WINDOW_GAP_SECONDS
from ..slack.windows import UNIT
from ..validate import MAX_URI_BYTES
from .config import ID, Scope, Settings

_PAGE = 200
_UNREAD = {403: "forbidden", 404: "not_found", 500: "transient_failure"}


def _id(value):
    return isinstance(value, str) and re.fullmatch(ID, value)


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _get(api, path, *, params=None, deletion=False, _retry):
    with api.response("GET", path, _retry, params=params) as response:
        if response.status_code != 200 and not (deletion and response.status_code == 404):
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE, quota=True)
        error = (
            ValueError("mattermost_deletion_unverified")
            if deletion
            else ValueError("response_invalid")
        )
        if deletion and response.status_code != 404:
            raise error
        limit = 64 << 10 if deletion else _http.MAX_RESPONSE
        raw = _http.read_body(response, limit, ValueError("response_limit"))
        return _http.strict_json(raw, error)


class _Channel(NamedTuple):
    team_id: str
    name: str
    kind: str


def _channel(channel, channel_id, team_id=None):
    if (
        not isinstance(channel, dict)
        or channel.get("id") != channel_id
        or not _id(channel_id)
        or channel.get("type") not in ("O", "P")
        or (team_id is None and channel["type"] != "O")
        or (team_id is not None and channel.get("team_id") != team_id)
        or type(channel.get("delete_at")) is not int
        or channel["delete_at"] != 0
        or not _id(channel.get("team_id"))
        or not isinstance(channel.get("name"), str)
        or not channel["name"].strip()
    ):
        if team_id is not None:
            raise ValueError("mattermost_channels_invalid")
        raise ValueError("mattermost_public_channel_required")
    return _Channel(channel["team_id"], channel["name"], channel["type"])


def _catalog(api, team_id):
    invalid = ValueError("mattermost_channels_invalid")
    seen = set()
    for number in count():
        page = _get(
            api, f"/api/v4/teams/{team_id}/channels", params={"page": number, "per_page": _PAGE}
        )
        if len(_http.entries(page, invalid)) > _PAGE or (not page and not number):
            raise invalid
        for item in page:
            key = item.get("id")
            if not _id(key) or key in seen or item.get("type") not in ("O", "P", "D", "G"):
                raise invalid
            seen.add(key)
            if item["type"] in ("D", "G"):
                continue
            if (
                item.get("team_id") != team_id
                or type(item.get("delete_at")) is not int
                or item["delete_at"] < 0
            ):
                raise invalid
            if not item["delete_at"]:
                yield key, _channel(item, key, team_id)
        if len(page) < _PAGE:
            return


def _select(patterns, channels, *, public_only):
    selected = set()
    for pattern in patterns:
        matches = {
            key
            for key, info in channels.items()
            if key == pattern
            or ((not public_only or info.kind == "O") and fnmatchcase(info.name, pattern))
        }
        if not matches:
            raise ValueError("mattermost_channels_invalid")
        selected.update(matches)
    return selected


def _post(item, key, channel_id):
    if (
        not isinstance(item, dict)
        or item.get("id") != key
        or item.get("channel_id") != channel_id
        or (item.get("root_id") != "" and not _id(item.get("root_id")))
        or not isinstance(item.get("message"), str)
        or not isinstance(item.get("type"), str)
        or type(item.get("delete_at")) is not int
        or item["delete_at"] != 0
        or type(item.get("reply_count")) is not int
        or item["reply_count"] < 0
        or type(item.get("create_at")) is not int
        or type(item.get("update_at")) is not int
        or not 0 < item["create_at"] <= item["update_at"] < 253402300800000
    ):
        raise ValueError("mattermost_post_invalid")
    return {
        k: item[k]
        for k in ("id", "root_id", "message", "type", "create_at", "update_at", "reply_count")
    }


def _history(api, channel_id, *, team):
    posts: dict[str, dict] = {}
    previous = expected = ""
    size = 0
    invalid = ValueError("mattermost_page_invalid")
    shifted = ValueError("mattermost_history_changed") if team else invalid
    for number in count():
        data = _get(
            api,
            f"/api/v4/channels/{channel_id}/posts",
            params={"page": number, "per_page": _PAGE, "skipFetchThreads": "true"},
        )
        if not isinstance(data, dict):
            raise invalid
        order = _http.entries(data.get("order"), invalid, str)
        items, older, newer = data.get("posts"), data.get("prev_post_id"), data.get("next_post_id")
        if (
            not isinstance(items, dict)
            or not isinstance(older, str)
            or len(order) > _PAGE
            or len(set(order)) != len(order)
            or type(data.get("first_inaccessible_post_time")) is not int
            or data["first_inaccessible_post_time"] != 0
            or not isinstance(newer, str)
            or (newer and (not number or not _id(newer)))
            or data.get("has_next", bool(older)) is not bool(older)
            or (older != "" and (not _id(older) or len(order) != _PAGE))
        ):
            raise invalid
        # A concurrent post can move the boundary between numbered pages.
        # Keep malformed responses distinct from a change between valid pages.
        if (newer and (not order or newer not in posts)) or (expected and expected not in order):
            raise shifted
        boundary = previous
        parents = set()
        for key in order:
            if not _id(key) or key not in items:
                raise invalid
            if key in posts:
                raise shifted
            post = _post(items[key], key, channel_id)
            if previous and post["create_at"] > posts[previous]["create_at"]:
                raise shifted if previous == boundary else invalid
            size += len(post["message"].encode())
            if size > 32 << 20:
                raise ValueError("mattermost_history_limit")
            posts[key] = post
            parents.add(post["root_id"])
            previous = key
        # Each cursor must point to the nearest post across the boundary
        # after skipping posts with the same timestamp.
        if boundary and order:
            last = posts[boundary]["create_at"]
            first = posts[order[0]]["create_at"]
            if expected != next((k for k in order if posts[k]["create_at"] < last), ""):
                raise shifted
            if newer != next((k for k in reversed(posts) if posts[k]["create_at"] > first), ""):
                raise shifted
        # The server may also send parents outside this page. Only ordered posts count.
        if items.keys() - set(order) - parents:
            raise invalid
        # A failed cursor lookup also returns an empty ID. Probe after a full page.
        if len(order) < _PAGE:
            return posts
        expected = older


def _visible(post: dict) -> bool:
    return post["type"] in ("", "me", "slack_attachment") and bool(post["message"].strip())


def _groups(posts: dict[str, dict]):
    replies = defaultdict(list)
    ordered = sorted(posts.values(), key=lambda p: (p["create_at"], p["id"]))
    for p in ordered:
        if root := p["root_id"]:
            if root not in posts or posts[root]["root_id"]:
                raise ValueError("mattermost_thread_incomplete")
            replies[root].append(p)
    window: list[dict] = []
    size = 0
    for p in ordered:
        if p["root_id"]:
            continue
        thread = replies[p["id"]]
        if len(thread) != p["reply_count"]:
            raise ValueError("mattermost_thread_incomplete")
        if thread:
            yield "thread", [p, *thread]
        elif _visible(p):
            weight = len(p["message"].encode()) + 2
            if window and (
                p["create_at"] - window[-1]["create_at"] > WINDOW_GAP_SECONDS * 1000
                or size + weight > UNIT
            ):
                yield "window", window
                window, size = [], 0
            window.append(p)
            size += weight
    if window:
        yield "window", window


class Mattermost(Snapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _client(self):
        settings = self.context.settings
        return client(settings.api_endpoint, {"Authorization": f"Bearer {settings.token.reveal()}"})

    def _unread_reason(self, root: str) -> str | None:
        return (
            self._unread_parts.get(root.split(":", 2)[1])
            if root.startswith("mattermost:")
            else None
        )

    @contextmanager
    def _part(self, channel):
        try:
            yield
        except ValueError as error:
            reason = _UNREAD.get(getattr(error, "status", 0))
            if str(error) == "mattermost_history_changed":
                reason = "transient_failure"
            if not self.context.scope.team_id or not reason or str(error) == "rate_limited":
                raise
            self._unread_parts[channel] = reason

    def _channels(self, api):
        scope = self.context.scope
        if key := scope.channel_id:
            return {key: _channel(_get(api, f"/api/v4/channels/{key}"), key)}

        channels = dict(_catalog(api, scope.team_id))
        include = set(scope.include or ())
        # The public list omits private channels. Resolve only explicitly named IDs.
        # A public channel's name can coincide with a private channel's ID.
        for key in sorted(include - channels.keys()):
            if not _id(key):
                continue
            with self._part(key):
                item = _get(api, f"/api/v4/channels/{key}")
                channels[key] = _channel(item, key, scope.team_id)
            if key not in channels and key not in self._anchors:
                raise ValueError("mattermost_channels_invalid")

        wanted = _select(include - self._unread_parts.keys(), channels, public_only=True)
        excluded = _select(scope.exclude or (), channels, public_only=False)
        if not wanted - excluded and not self._unread_parts:
            raise ValueError("mattermost_channels_invalid")
        return {key: channels[key] for key in sorted(wanted - excluded)}

    def documents(self) -> Iterator[Document]:
        api = self._api
        channels = self._channels(api)
        team_id = self.context.scope.team_id or next(iter(channels.values())).team_id
        team = _get(api, f"/api/v4/teams/{team_id}")
        if (
            not isinstance(team, dict)
            or team.get("id") != team_id
            or not isinstance(team.get("name"), str)
            or not re.fullmatch(r"[a-z0-9-]+", team["name"])
        ):
            raise ValueError("mattermost_team_invalid")
        prefix = f"{api.origin}/{team['name']}/pl/"
        if len(prefix.encode()) + 26 > MAX_URI_BYTES:
            raise ValueError("mattermost_team_invalid")
        self._posts: dict[str, set[str]] = {}
        for channel, info in channels.items():
            if channel in self._unread_parts:
                continue
            with self._part(channel):
                posts = _history(api, channel, team=bool(self.context.scope.team_id))
                current = _get(api, f"/api/v4/channels/{channel}")
                if _channel(current, channel, self.context.scope.team_id) != info:
                    if self.context.scope.channel_id:
                        raise ValueError("mattermost_public_channel_required")
                    raise ValueError("mattermost_history_changed")
                self._posts[channel] = self._anchors[channel].intersection(posts)
                yield from self._documents(channel, info.name, prefix, posts)

    def _documents(self, channel, name, prefix, posts):
        for kind, group in _groups(posts):
            anchor = group[0]["id"]
            text = "\n\n".join(p["message"] for p in group if _visible(p))
            if text:
                yield Document(
                    root_id=f"mattermost:{channel}:{kind}:{anchor}",
                    source_type="mattermost-" + kind,
                    source_uri=prefix + anchor,
                    title=f"#{name} {kind}",
                    project=name,
                    text=text,
                    updated_at=datetime(1970, 1, 1, tzinfo=UTC)
                    + timedelta(milliseconds=max(p["update_at"] for p in group)),
                )

    def _confirm(self, missing: set[str]) -> None:
        # Regrouping can retire a window whose first post still exists. For a
        # missing anchor, require Mattermost's own Not Found before any delete.
        for root in missing:
            if not root.startswith("mattermost:"):
                continue
            channel = root.split(":", 2)[1]
            anchor = root.rsplit(":", 1)[-1]
            # An entire channel left the selection on both walks.
            if (
                channel not in self._posts
                or anchor in self._posts[channel]
                or self._unread_reason(root)
            ):
                continue
            with self._part(channel):
                error = ValueError("mattermost_deletion_unverified")
                if not _id(anchor):
                    raise error
                body = _get(self._api, "/api/v4/posts/" + anchor, deletion=True)
                if (
                    not isinstance(body, dict)
                    or body.get("id") != "app.post.get.app_error"
                    or type(body.get("status_code")) is not int
                    or body["status_code"] != 404
                ):
                    raise error

    def _read(self, *, listing):
        known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        self._anchors: dict[str, set[str]] = defaultdict(set)
        for root in known:
            if root.startswith("mattermost:"):
                self._anchors[root.split(":", 2)[1]].add(root.rsplit(":", 1)[-1])

        changes: list[Upsert] = []

        def walk(*, collect=False):
            if listing and self.context.scope.channel_id:
                return self._roots({}), {}
            # A new post can change a window without changing its root. Compare
            # revisions on team listings too, retaining text only for content.
            roots: set[str] = set()
            revisions = {}
            for change in self._upserts(known, roots):
                revisions[change.root_id] = change.source_revision
                if collect:
                    changes.append(change)
            return roots, revisions

        with self._client() as self._api:
            seen, expected = walk(collect=not listing)
            missing = known.keys() - seen
            if listing or missing or not known.keys().isdisjoint(expected):
                channels = self._posts.keys()
                confirmed, again = walk()
                if channels - self._unread_parts.keys() != self._posts.keys():
                    raise ValueError("mattermost_history_changed")
                # A changed history invalidates just its channel, including any
                # deletions that the two walks happened to agree on.
                changed = seen ^ confirmed
                changed.update(root for root, _ in expected.items() ^ again.items())
                if changed and self.context.scope.channel_id:
                    raise ValueError("mattermost_history_changed")
                for root in changed:
                    self._unread_parts.setdefault(root.split(":", 2)[1], "transient_failure")
            gone = missing if listing else set(self._deletable(missing))
            self._confirm(gone)
        if self._unread_parts:
            seen = {r for r in seen if not self._unread_reason(r)}
            seen.update(r for r in known if self._unread_reason(r))
            changes = [c for c in changes if not self._unread_reason(c.root_id)]
            gone = {r for r in gone if not self._unread_reason(r)}
        return changes, seen, gone

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        changes, _, gone = self._read(listing=False)
        batcher = ContentBatcher(self.context.limits)
        yield from self._batches(changes, batcher)
        yield from self._batches((Delete(root_id=root) for root in sorted(gone)), batcher)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        _, roots, _ = self._read(listing=True)
        complete = not self._unread_parts or self.context.next_revisions is not None
        yield from self.listing_batches(cursor, sorted(roots), lambda: complete)
