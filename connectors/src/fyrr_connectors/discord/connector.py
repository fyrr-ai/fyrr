"""Discord guild text messages and replies with channel history permissions."""

import re
from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from fnmatch import fnmatchcase
from itertools import chain
from urllib.parse import urlsplit

from .. import _http
from .._http import entries
from .._snapshot import MAX_KNOWN, Document, Grant, SyncedSnapshot
from .._snapshot_http import client
from ..versions import SDK_VERSION
from .config import SNOWFLAKE, Scope, Settings
from .conversations import Message, document, windows

_VIEW = 1 << 10
_READ = _VIEW | (1 << 16)  # VIEW_CHANNEL and READ_MESSAGE_HISTORY
_LIMIT = 100
_EPHEMERAL = 1 << 6
_MESSAGE_CONTENT = (1 << 18) | (1 << 19)  # Approved or limited application flag.


def _is_snowflake(value: str) -> bool:
    return re.fullmatch(SNOWFLAKE, value) is not None and int(value) < 1 << 64


def _snowflake(value: object) -> int:
    if not isinstance(value, str) or not _is_snowflake(value):
        raise ValueError("discord_id_invalid")
    return int(value)


def _channel(client, scope: Scope, key: str, kind: int) -> dict:
    path = f"/api/v10/channels/{key}"
    channel = client.get(path, params={})
    if (
        not isinstance(channel, dict)
        or channel.get("id") != key
        or channel.get("guild_id") != scope.guild_id
        or type(channel.get("type")) is not int
        or channel["type"] != kind
    ):
        raise ValueError("discord_scope_mismatch")
    return channel


def _messages(client, guild_id, channel_id, listed) -> Iterator[dict]:
    params = {"limit": str(_LIMIT)}
    before = 1 << 64
    while True:
        page = client.get(f"/api/v10/channels/{channel_id}/messages", params=params)
        items = entries(page, ValueError("discord_page_invalid"))
        listed(len(items))
        if not items:
            return
        if len(items) > _LIMIT:
            raise ValueError("discord_page_invalid")
        for item in items:
            if item.get("channel_id") != channel_id or item.get("guild_id", guild_id) != guild_id:
                raise ValueError("discord_scope_mismatch")
            identity = _snowflake(item.get("id"))
            if identity >= before:
                raise ValueError("discord_page_invalid")
            before = identity
            yield item
        # The last message advances the cursor even when it has no indexable text.
        params["before"] = str(before)


def _require_content_intent(client) -> None:
    # Discord also returns empty text when the bot loses access to content.
    app = client.get("/api/v10/applications/@me", params={})
    flags = app.get("flags") if isinstance(app, dict) else None
    if type(flags) is not int or flags < 0 or not flags & _MESSAGE_CONTENT:
        raise ValueError("discord_message_content_required")


def _timestamp(value: str) -> datetime:
    try:
        stamp = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError("discord_timestamp_invalid") from None
    if stamp.tzinfo is None:
        raise ValueError("discord_timestamp_invalid")
    return stamp


def _updated(item: dict) -> datetime:
    match item:
        case {"timestamp": str(sent), "edited_timestamp": (str() | None) as edited}:
            return _timestamp(sent if edited is None else edited)
    raise ValueError("discord_timestamp_invalid")


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _member(client, path: str, *, _retry):
    # A user leaving the guild must remove their grants on the next sync.
    with client.response("GET", path, _retry) as response:
        if response.status_code == 404:
            return None
        data = _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        if not isinstance(data, (dict, _http.Retry)):
            raise ValueError("discord_member_invalid")
        return data


def _bits(value: object) -> int:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,32}", value):
        raise ValueError("discord_permission_invalid")
    return int(value)


def _guild(client, scope: Scope) -> dict:
    path = f"/api/v10/guilds/{scope.guild_id}"
    guild = client.get(path, params={})
    if not isinstance(guild, dict) or guild.get("id") != scope.guild_id:
        raise ValueError("discord_scope_mismatch")
    return guild


def _bot(client, scope):
    user = client.get("/api/v10/users/@me", params={})
    if not isinstance(user, dict):
        raise ValueError("discord_member_invalid")
    uid = _snowflake(user.get("id"))
    bot = client.get(f"/api/v10/guilds/{scope.guild_id}/members/{uid}", params={})
    if (
        not isinstance(bot, dict)
        or not isinstance(bot.get("user"), dict)
        or bot["user"].get("id") != str(uid)
    ):
        raise ValueError("discord_member_invalid")
    return bot


def _roles(guild):
    everyone = _snowflake(guild["id"])
    invalid = ValueError("discord_permission_invalid")
    roles = {}
    for role in entries(guild.get("roles"), invalid):
        key = _snowflake(role.get("id"))
        if key in roles:
            raise invalid
        roles[key] = _bits(role.get("permissions"))
    if everyone not in roles:
        raise invalid
    return roles


def _overrides(channel, roles):
    invalid = ValueError("discord_permission_invalid")
    overrides = {}
    for row in entries(channel.get("permission_overwrites"), invalid):
        kind, target = row.get("type"), _snowflake(row.get("id"))
        if type(kind) is not int or kind not in (0, 1) or (kind, target) in overrides:
            raise invalid
        allow, deny = _bits(row.get("allow")), _bits(row.get("deny"))
        if allow & deny or (kind == 0 and target not in roles):
            raise invalid
        overrides[kind, target] = allow, deny

    return overrides


def _permissions(guild, roles, overrides, member=None):
    everyone = int(guild["id"])
    base = roles[everyone]
    uid = None
    allow = deny = 0
    if member is not None:
        uid = _snowflake(member["user"]["id"])
        invalid = ValueError("discord_permission_invalid")
        for value in entries(member.get("roles"), invalid, str):
            key = _snowflake(value)
            if key == everyone or key not in roles:
                raise invalid
            base |= roles[key]
            grants, blocks = overrides.get((0, key), (0, 0))
            allow |= grants
            deny |= blocks
    if base & (1 << 3) or uid == _snowflake(guild.get("owner_id")):
        return _READ  # Administrator or owner.
    # @everyone first, all role overwrites together, then this member.
    for grants, blocks in (
        overrides.get((0, everyone), (0, 0)),
        (allow, deny),
        overrides.get((1, uid), (0, 0)),
    ):
        base = (base & ~blocks) | grants
    return base


def _readers(client, scope, guild, channel, roles, overrides, members) -> Iterator[str]:
    # The bot cannot attest to a reader's age.
    level = guild.get("nsfw_level")
    if channel.get("nsfw") is not False or type(level) is not int or level not in (0, 2):
        return
    host = urlsplit(client.origin).netloc.lower()
    path = f"/api/v10/guilds/{scope.guild_id}"
    for uid in sorted(scope.user_ids):
        if uid not in members:
            members[uid] = _member(client, f"{path}/members/{uid}")
        member = members[uid]
        if member is None:
            continue
        user, flags = member.get("user"), member.get("flags")
        if not isinstance(user, dict) or user.get("id") != uid:
            raise ValueError("discord_member_invalid")
        if (
            user.get("bot", False) is not False
            or user.get("system", False) is not False
            or member.get("pending") is not False
            or type(flags) is not int
            or flags < 0
            or flags & (1 << 4)  # voice guest
        ):
            continue
        if _permissions(guild, roles, overrides, member) & _READ == _READ:
            yield f"usr:discord:{host}:{scope.guild_id}:{uid}"


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _probe_missing(client, key, *, _retry):
    with client.response("GET", f"/api/v10/channels/{_snowflake(key)}", _retry) as response:
        if response.status_code == 200:
            raise ValueError("discord_page_invalid")  # Contradicts the catalog.
        if response.status_code == 404:
            # Only Unknown Channel proves deletion. Other refusals keep the roots.
            invalid = ValueError("discord_page_invalid")
            try:
                data = _http.strict_json(_http.read_body(response, 64 << 10, invalid), invalid)
            except ValueError:
                data = None
            code = data.get("code") if isinstance(data, dict) else None
            if type(code) is int and code == 10003:
                return
        return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)


def _select(patterns, channels, missing, *, public_only, allow_missing_ids=False):
    selected = set()
    for pattern in patterns:
        if _is_snowflake(pattern):
            if not allow_missing_ids and pattern not in channels and pattern not in missing:
                raise ValueError("discord_scope_mismatch")
            selected.add(pattern)
            continue
        matches = {
            key
            for key, (channel, _, public) in channels.items()
            if (public or not public_only) and fnmatchcase(channel["name"], pattern)
        }
        if pattern == "*":
            matches.update(missing)
        if not matches:
            raise ValueError("discord_scope_mismatch")
        selected.update(matches)
    return selected


def _catalog(client, scope, guild, roles):
    path = f"/api/v10/guilds/{scope.guild_id}/channels"
    invalid = ValueError("discord_page_invalid")
    channels = {}
    for channel in entries(client.get(path, params={}), invalid):
        kind = channel.get("type")
        if type(kind) is not int:
            raise invalid
        if kind not in (0, 5, 15):  # Text, announcement, forum.
            continue
        key = channel.get("id")
        _snowflake(key)
        if (
            key in channels
            or channel.get("guild_id") != scope.guild_id
            or not isinstance(channel.get("name"), str)
            or not channel["name"].strip()
        ):
            raise invalid
        overrides = _overrides(channel, roles)
        public = bool(_permissions(guild, roles, overrides) & _VIEW)
        channels[key] = channel, overrides, public
    return channels


def _threads(client, guild, parent=None):
    path = (
        f"/api/v10/channels/{parent}/threads/archived/public"
        if parent
        else f"/api/v10/guilds/{guild}/threads/active"
    )
    params = {"limit": str(_LIMIT)} if parent else {}
    invalid = ValueError("discord_page_invalid")
    before = None
    while True:
        page = client.get(path, params=params)
        if not isinstance(page, dict):
            raise invalid
        items = entries(page.get("threads"), invalid)
        for thread in items:
            kind = thread.get("type")
            if type(kind) is not int:
                raise invalid
            if kind not in (10, 11):  # Never follow a private thread.
                continue
            _snowflake(thread.get("id"))
            _snowflake(thread.get("parent_id"))
            if (
                thread.get("guild_id") != guild
                or (parent and thread["parent_id"] != parent)
                or not isinstance(thread.get("name"), str)
                or not thread["name"].strip()
            ):
                raise invalid
            yield thread
        if page.get("has_more", None if parent else False) is False:
            return
        if not parent or page.get("has_more") is not True or not items:
            raise invalid
        metadata = items[-1].get("thread_metadata")
        stamp = metadata.get("archive_timestamp") if isinstance(metadata, dict) else None
        if not isinstance(stamp, str):
            raise invalid
        current = _timestamp(stamp)
        if before is not None and current >= before:
            raise invalid
        before = current
        params["before"] = stamp


class Discord(SyncedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    _checked_intent: bool
    _pages = 0  # Share the request budget across both snapshot walks.
    _audiences: dict[str, tuple[str, ...]] | None = None

    def _client(self):
        return client(
            self.context.settings.api_endpoint,
            {
                "Authorization": f"Bot {self.context.settings.bot_token.reveal()}",
                "User-Agent": f"DiscordBot (https://github.com/fyrr-ai/fyrr, {SDK_VERSION})",
                "Content-Type": "application/json",
            },
        )

    def access(self) -> dict[str, Grant]:
        if not self.context.scope.user_ids:
            return {}
        self._audiences = {}
        current = {
            root: revision
            for root, revision in self._access_revisions().items()
            if self._known.get(root) == revision
        }
        if not current:
            return {}
        scope = self.context.scope
        if scope.include:
            return {
                root: Grant(revision, self._audiences[root.split(":")[2]])
                for root, revision in current.items()
            }
        with self._client() as client:
            assert scope.channel_id
            channel = _channel(client, scope, scope.channel_id, 0)
            guild = _guild(client, scope)
            roles = _roles(guild)
            readers = tuple(
                _readers(client, scope, guild, channel, roles, _overrides(channel, roles), {})
            )
        return {root: Grant(revision, readers) for root, revision in current.items()}

    def _of_files(self, root: str) -> bool:
        # Use the snapshot's empty scan check, but Discord can confirm a deletion.
        return False

    def _deletable(self, missing: set[str]) -> Iterator[str]:
        live = super()._deletable(missing)
        if self.context.scope.include or not self._emptied:
            yield from live
            return
        # A previous scope can sort first. Check the current channel before
        # yielding even one batch of deletes from the old channel.
        scope = self.context.scope
        prefix = f"discord:{scope.guild_id}:{scope.channel_id}:"
        roots = list(live)
        for root in roots:
            if root.startswith(prefix):
                self._confirm_empty(_snowflake(root.removeprefix(prefix)))
                break
        yield from roots

    def _confirm_empty(self, identity: int) -> None:
        # Without Read Message History the list can be empty, but a single
        # message request must explicitly report Unknown Message.
        path = f"/api/v10/channels/{self.context.scope.channel_id}/messages/{identity}"
        error = ValueError("discord_history_unverified")
        try:
            with (
                self._client() as client,
                _http.response(client.session, "GET", client.origin + path) as response,
            ):
                if response.status_code != 404:
                    raise error
                raw = _http.read_body(response, 64 << 10, error)
        except (OSError, ValueError):
            raise error from None
        data = _http.strict_json(raw, error)
        code = data.get("code") if isinstance(data, dict) else None
        if type(code) is not int or code != 10008:
            raise error

    def _text(self, client, channel_id):
        for item in _messages(client, self.context.scope.guild_id, channel_id, self._listed):
            kind, flags = item.get("type"), item.get("flags", 0)
            if type(kind) is not int or type(flags) is not int or flags < 0:
                raise ValueError("discord_message_invalid")
            if kind not in (0, 19) or flags & _EPHEMERAL:  # DEFAULT and REPLY only.
                continue
            content = item.get("content")
            if not isinstance(content, str):
                raise ValueError("discord_message_invalid")
            if not content.strip():
                if not self._checked_intent:
                    _require_content_intent(client)
                    self._checked_intent = True
                continue
            yield item

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        self._checked_intent = False
        with self._client() as client:
            if scope.include:
                client.pages = self._pages
                yield from self._selected(client)
                self._pages = client.pages
                return
            assert scope.channel_id
            _channel(client, scope, scope.channel_id, 0)
            channel_url = f"https://discord.com/channels/{scope.guild_id}/{scope.channel_id}"
            for item in self._text(client, scope.channel_id):
                identity = item["id"]
                yield Document(
                    root_id=f"discord:{scope.guild_id}:{scope.channel_id}:{identity}",
                    source_type="discord-message",
                    source_uri=f"{channel_url}/{identity}",
                    title=f"Discord message {identity}",
                    text=item["content"],
                    project=scope.channel_id,
                    updated_at=_updated(item),
                )

    def _upserts(self, known, seen):
        self._known = known
        yield from super()._upserts(known, seen)

    def listing(self, cursor):
        if self.context.scope.channel_id:
            yield from super().listing(cursor)
            return
        self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
        roots = self._roots({}) | self._roots({})
        roots.update(root for root in self._known if self._unread_reason(root))
        yield from self.listing_batches(
            cursor,
            sorted(roots),
            complete=lambda: not self._unread_parts or self.context.next_revisions is not None,
        )

    def _unread_reason(self, root: str) -> str | None:
        if root.startswith(f"discord:{self.context.scope.guild_id}:"):
            return self._unread_parts.get(root.split(":", 3)[2])
        return None

    def _history(self, client, key):
        history = []
        for item in self._text(client, key):
            updated = _updated(item)
            sent = updated if item["edited_timestamp"] is None else _timestamp(item["timestamp"])
            history.append(Message(item["id"], item["content"], sent, updated))
        history.reverse()
        return history

    def _conversations(self, client, channel, active, previous):
        key = channel["id"]
        threads = {}
        for thread in chain(active, _threads(client, channel["guild_id"], key)):
            threads[thread["id"]] = thread
            if len(threads) > _http.MAX_ENTRIES:
                raise ValueError("document_limit")

        # Public threads share the parent's Read Message History permission.
        self._entries = 0
        starters = {}
        if channel["type"] != 15:
            other = []
            for message in self._history(client, key):
                # A public thread shares its ID with the message that started it.
                if message.id in threads:
                    starters[message.id] = message
                else:
                    other.append(message)
            for group in windows(other):
                yield document(channel, group)
        for tid, thread in threads.items():
            group = self._history(client, tid)
            if tid in starters:
                group.insert(0, starters[tid])
            if group:
                yield document(channel, group, thread)
        if not self._entries and key in previous:
            raise ValueError("discord_history_unverified")

    @contextmanager
    def _part(self, key):
        try:
            yield
        except ValueError as error:
            reason = {403: "forbidden", 404: "not_found", 500: "transient_failure"}.get(
                getattr(error, "status", 0)
            )
            if str(error) == "discord_history_unverified":
                reason = "forbidden"
            if not reason:
                raise
            self._unread_parts[key] = reason

    def _selection(self, client, channels):
        scope = self.context.scope
        previous = {
            root.split(":", 3)[2]
            for root in self._known
            if root.startswith(f"discord:{scope.guild_id}:")
        }
        missing = previous - channels.keys()
        include = scope.include or ()
        wanted = _select(
            include, channels, missing, public_only=self.context.permissions == "fixed"
        )
        excluded = _select(
            scope.exclude or (), channels, missing, public_only=False, allow_missing_ids=True
        )
        selected = wanted - excluded
        if not selected:
            raise ValueError("discord_scope_mismatch")
        listed = sorted(selected - missing)
        # Check even indexed IDs. Content can delete the last document for
        # a hidden ID before permissions sees the same numeric channel name.
        unlisted = excluded - channels.keys()
        if unlisted and any(channels[key][0]["name"] in unlisted for key in listed):
            raise ValueError("discord_scope_mismatch")
        # Indexed roots carry IDs but no names. A name pattern could have
        # selected any missing channel unless explicitly excluded by ID.
        by_name = any(not _is_snowflake(pattern) for pattern in include)
        for key in sorted(missing - excluded):
            if by_name or key in include:
                with self._part(key):
                    _probe_missing(client, key)
        return listed, previous

    def _selected(self, client):
        scope = self.context.scope
        guild = _guild(client, scope)
        roles = _roles(guild)
        channels = _catalog(client, scope, guild, roles)
        selected, previous = self._selection(client, channels)
        bot = _bot(client, scope)
        active = defaultdict(list)
        for thread in _threads(client, scope.guild_id):
            active[thread["parent_id"]].append(thread)
        members: dict[str, dict | None] = {}
        for key in selected:
            channel, overrides, _ = channels[key]
            if key in self._unread_parts:
                continue
            if _permissions(guild, roles, overrides, bot) & _READ != _READ:
                self._unread_parts[key] = "forbidden"
                continue
            with self._part(key):
                # A late refusal must not publish half a channel.
                docs = list(self._conversations(client, channel, active[key], previous))
                if self.context.permissions == "fixed" and docs:
                    # Do not publish a history that went private during pagination.
                    current = _channel(client, scope, key, channel["type"])
                    if current.get("name") != channel["name"]:
                        self._unread_parts[key] = "transient_failure"
                        continue
                    if key not in (scope.include or ()):
                        latest = _guild(client, scope)
                        base = _roles(latest)
                        if not _permissions(latest, base, _overrides(current, base)) & _VIEW:
                            self._unread_parts[key] = "forbidden"
                            continue
            if key in self._unread_parts:
                continue
            if self._audiences is not None:
                self._audiences[key] = tuple(
                    _readers(client, scope, guild, channel, roles, overrides, members)
                )
            yield from docs
