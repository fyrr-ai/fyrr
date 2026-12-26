"""Public channel history. A since response cannot prove a post is gone."""

import json
import re
from collections import defaultdict
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta

from .. import _http
from .._snapshot import MAX_KNOWN, Document, Snapshot
from .._snapshot_http import client
from ..connector import ListingBatch
from ..discord.connector import _reject_constant, _unique_keys
from ..slack.feeds import WINDOW_GAP_SECONDS
from ..slack.windows import UNIT
from ..validate import MAX_URI_BYTES
from .config import ID, Scope, Settings

_PAGE = 200
_MAX_POSTS = 2_000


def _id(value):
    return isinstance(value, str) and re.fullmatch(ID, value)


def _channel(api, channel_id):
    channel = api.get(f"/api/v4/channels/{channel_id}", params={})
    if (
        not isinstance(channel, dict)
        or channel.get("id") != channel_id
        or channel.get("type") != "O"
        or type(channel.get("delete_at")) is not int
        or channel["delete_at"] != 0
        or not _id(channel.get("team_id"))
        or not isinstance(channel.get("name"), str)
        or not channel["name"]
    ):
        raise ValueError("mattermost_public_channel_required")
    return channel["team_id"], channel["name"]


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


def _history(api, channel_id):
    posts: dict[str, dict] = {}
    previous = expected = ""
    size = 0
    invalid = ValueError("mattermost_page_invalid")
    for number in range(_MAX_POSTS // _PAGE + 1):
        data = api.get(
            f"/api/v4/channels/{channel_id}/posts",
            params={"page": number, "per_page": _PAGE, "skipFetchThreads": "true"},
        )
        if not isinstance(data, dict):
            raise invalid
        order = _http.entries(data.get("order"), invalid, str)
        items, older = data.get("posts"), data.get("prev_post_id")
        if (
            not isinstance(items, dict)
            or not isinstance(older, str)
            or len(order) > _PAGE
            or type(data.get("first_inaccessible_post_time")) is not int
            or data["first_inaccessible_post_time"] != 0
            or data.get("next_post_id") != (previous if order else "")
            or (number and not expected and order)
            or data.get("has_next", bool(older)) is not bool(older)
            or (older != "" and (not _id(older) or len(order) != _PAGE))
            or (expected and (not order or order[0] != expected))
        ):
            raise invalid
        parents = set()
        for key in order:
            if not _id(key) or key in posts or key not in items:
                raise invalid
            post = _post(items[key], key, channel_id)
            if previous and post["create_at"] > posts[previous]["create_at"]:
                raise invalid
            size += len(post["message"].encode())
            if len(posts) >= _MAX_POSTS or size > 32 << 20:
                raise ValueError("mattermost_history_limit")
            posts[key] = post
            parents.add(post["root_id"])
            previous = key
        # The server may also send parents outside this page. Only ordered posts count.
        if items.keys() - set(order) - parents:
            raise invalid
        # A failed cursor lookup also returns an empty ID. Probe after a full page.
        if len(order) < _PAGE:
            return posts
        expected = older
    raise invalid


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
        elif not p["type"] and p["message"].strip():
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

    def documents(self) -> Iterator[Document]:
        channel = self.context.scope.channel_id
        with self._client() as api:
            team_id, name = _channel(api, channel)
            team = api.get(f"/api/v4/teams/{team_id}", params={})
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
            posts = _history(api, channel)
            if _channel(api, channel) != (team_id, name):
                raise ValueError("mattermost_public_channel_required")
        self._posts = set(posts)
        # Check every thread before handing the writer even the first batch.
        for kind, group in list(_groups(posts)):
            anchor = group[0]["id"]
            text = "\n\n".join(
                p["message"] for p in group if not p["type"] and p["message"].strip()
            )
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
        with self._client() as api:
            for root in missing:
                anchor = root.rsplit(":", 1)[-1]
                if anchor in self._posts or not root.startswith(
                    f"mattermost:{self.context.scope.channel_id}:"
                ):
                    continue
                error = ValueError("mattermost_deletion_unverified")
                if not _id(anchor):
                    raise error
                with _http.response(
                    api.session, "GET", api.origin + "/api/v4/posts/" + anchor
                ) as r:
                    if r.status_code != 404:
                        raise error
                    try:
                        body = json.loads(
                            _http.read_body(r, 64 << 10, error).decode(),
                            object_pairs_hook=_unique_keys,
                            parse_constant=_reject_constant,
                        )
                    except (ValueError, RecursionError):
                        raise error from None
                    if (
                        not isinstance(body, dict)
                        or body.get("id") != "app.post.get.app_error"
                        or type(body.get("status_code")) is not int
                        or body["status_code"] != 404
                    ):
                        raise error

    def _deletable(self, missing: set[str]) -> Iterator[str]:
        live = list(super()._deletable(missing))
        self._confirm(set(live))
        yield from live

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        roots = self._roots({}) | self._roots({})
        known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        self._confirm(known.keys() - roots)
        yield from self.listing_batches(cursor, sorted(roots), lambda: True)
