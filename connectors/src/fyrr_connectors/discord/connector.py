"""Discord guild text messages and replies with channel history permissions."""

import json
import re
from collections.abc import Iterator
from datetime import datetime
from urllib.parse import urlsplit

from .. import _http
from .._http import entries
from .._snapshot import Document, Grant, SyncedSnapshot
from .._snapshot_http import client
from ..versions import SDK_VERSION
from .config import SNOWFLAKE, Scope, Settings

_LIMIT = 100
_EPHEMERAL = 1 << 6
_MESSAGE_CONTENT = (1 << 18) | (1 << 19)  # Approved or limited application flag.


def _reject_constant(value: str) -> None:
    raise ValueError


def _unique_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError
    return data


def _snowflake(value: object) -> int:
    if not isinstance(value, str) or not re.fullmatch(SNOWFLAKE, value) or int(value) >= 1 << 64:
        raise ValueError("discord_id_invalid")
    return int(value)


def _channel(client, scope: Scope) -> dict:
    path = f"/api/v10/channels/{scope.channel_id}"
    channel = client.get(path, params={})
    if (
        not isinstance(channel, dict)
        or channel.get("id") != scope.channel_id
        or channel.get("guild_id") != scope.guild_id
        or type(channel.get("type")) is not int
        or channel["type"] != 0  # GUILD_TEXT
    ):
        raise ValueError("discord_scope_mismatch")
    return channel


def _messages(client, scope: Scope, listed) -> Iterator[dict]:
    _channel(client, scope)
    params = {"limit": str(_LIMIT)}
    before = 1 << 64
    while True:
        page = client.get(f"/api/v10/channels/{scope.channel_id}/messages", params=params)
        items = entries(page, ValueError("discord_page_invalid"))
        listed(len(items))
        if not items:
            return
        if len(items) > _LIMIT:
            raise ValueError("discord_page_invalid")
        for item in items:
            if (
                item.get("channel_id") != scope.channel_id
                or item.get("guild_id", scope.guild_id) != scope.guild_id
            ):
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


def _updated(item: dict) -> datetime:
    match item:
        case {"timestamp": str(sent), "edited_timestamp": (str() | None) as edited}:
            try:
                stamp = datetime.fromisoformat(sent if edited is None else edited)
            except ValueError:
                raise ValueError("discord_timestamp_invalid") from None
            if stamp.tzinfo is not None:
                return stamp
    raise ValueError("discord_timestamp_invalid")


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _member(client, path: str, *, _retry):
    # A user leaving the guild must remove their grants on the next sync.
    with _http.response(client.session, "GET", client.origin + path) as response:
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


def _readers(client, scope: Scope) -> Iterator[str]:
    channel = _channel(client, scope)
    path = f"/api/v10/guilds/{scope.guild_id}"
    guild = client.get(path, params={})
    if not isinstance(guild, dict) or guild.get("id") != scope.guild_id:
        raise ValueError("discord_scope_mismatch")
    # The bot cannot attest to a reader's age.
    level = guild.get("nsfw_level")
    if channel.get("nsfw") is not False or type(level) is not int or level not in (0, 2):
        return
    everyone = _snowflake(scope.guild_id)
    owner = _snowflake(guild.get("owner_id"))
    invalid = ValueError("discord_permission_invalid")
    roles = {}
    for role in entries(guild.get("roles"), invalid):
        key = _snowflake(role.get("id"))
        if key in roles:
            raise invalid
        roles[key] = _bits(role.get("permissions"))
    if everyone not in roles:
        raise invalid
    overrides = {}
    for row in entries(channel.get("permission_overwrites"), invalid):
        kind, target = row.get("type"), _snowflake(row.get("id"))
        if type(kind) is not int or kind not in (0, 1) or (kind, target) in overrides:
            raise invalid
        allow, deny = _bits(row.get("allow")), _bits(row.get("deny"))
        if allow & deny or (kind == 0 and target not in roles):
            raise invalid
        overrides[kind, target] = allow, deny

    host = urlsplit(client.origin).netloc.lower()
    required = (1 << 10) | (1 << 16)  # VIEW_CHANNEL and READ_MESSAGE_HISTORY
    for uid in sorted(scope.user_ids):
        member = _member(client, f"{path}/members/{uid}")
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
        base = roles[everyone]
        allow = deny = 0
        for value in entries(member.get("roles"), invalid, str):
            key = _snowflake(value)
            if key == everyone or key not in roles:
                raise invalid
            base |= roles[key]
            grants, blocks = overrides.get((0, key), (0, 0))
            allow |= grants
            deny |= blocks
        if int(uid) != owner and not base & (1 << 3):  # ADMINISTRATOR
            # @everyone first, all role overwrites together, then this member.
            for grants, blocks in (
                overrides.get((0, everyone), (0, 0)),
                (allow, deny),
                overrides.get((1, int(uid)), (0, 0)),
            ):
                base = (base & ~blocks) | grants
            if base & required != required:
                continue
        yield f"usr:discord:{host}:{scope.guild_id}:{uid}"


class Discord(SyncedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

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
        current = {
            root: revision
            for root, revision in self._access_revisions().items()
            if self._known.get(root) == revision
        }
        if not current:
            return {}
        with self._client() as client:
            readers = tuple(_readers(client, self.context.scope))
        return {root: Grant(revision, readers) for root, revision in current.items()}

    def _of_files(self, root: str) -> bool:
        # Use the snapshot's empty scan check, but Discord can confirm a deletion.
        return False

    def _deletable(self, missing: set[str]) -> Iterator[str]:
        live = super()._deletable(missing)
        if not self._emptied:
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
                data = json.loads(
                    _http.read_body(response, 64 << 10, error).decode("utf-8"),
                    parse_constant=_reject_constant,
                    object_pairs_hook=_unique_keys,
                )
        except (OSError, RecursionError, ValueError):
            raise error from None
        code = data.get("code") if isinstance(data, dict) else None
        if type(code) is not int or code != 10008:
            raise error

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        channel_url = f"https://discord.com/channels/{scope.guild_id}/{scope.channel_id}"
        checked_intent = False
        with self._client() as client:
            for item in _messages(client, scope, self._listed):
                kind, flags = item.get("type"), item.get("flags", 0)
                if type(kind) is not int or type(flags) is not int or flags < 0:
                    raise ValueError("discord_message_invalid")
                if kind not in (0, 19) or flags & _EPHEMERAL:  # DEFAULT and REPLY only.
                    continue
                content = item.get("content")
                if not isinstance(content, str):
                    raise ValueError("discord_message_invalid")
                if not content.strip():
                    if not checked_intent:
                        _require_content_intent(client)
                        checked_intent = True
                    continue
                identity = item["id"]
                yield Document(
                    root_id=f"discord:{scope.guild_id}:{scope.channel_id}:{identity}",
                    source_type="discord-message",
                    source_uri=f"{channel_url}/{identity}",
                    title=f"Discord message {identity}",
                    text=content,
                    project=scope.channel_id,
                    updated_at=_updated(item),
                )
