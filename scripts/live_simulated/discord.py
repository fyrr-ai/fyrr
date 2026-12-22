"""One message in a channel open to one role. The reader loses it with the role.

https://docs.discord.com/developers/topics/permissions
https://docs.discord.com/developers/resources/guild#get-guild-member
https://docs.discord.com/developers/resources/message#get-channel-messages
https://github.com/discord/discord-api-spec/blob/main/specs/openapi.json
"""

from contextlib import contextmanager
from urllib.parse import urlsplit

from ._provider import INDEXER, provider

GUILD, CHANNEL = "1335900761330417666", "1336290700668567552"
ROLE, MESSAGE = "1336614795083907072", "1477606323511230467"
OWNER, READER = "554730400661110784", "851486965676507136"
READ = str(1 << 10 | 1 << 16)  # VIEW_CHANNEL and READ_MESSAGE_HISTORY


@contextmanager
def fixture(work, marker):
    guild = {
        "id": GUILD,
        "name": "Example server",
        "owner_id": OWNER,
        "nsfw_level": 0,
        "roles": [
            {"id": GUILD, "name": "@everyone", "permissions": READ, "position": 0},
            {"id": ROLE, "name": "Staff", "permissions": "0", "position": 1},
        ],
    }
    channel = {
        "id": CHANNEL,
        "guild_id": GUILD,
        "type": 0,
        "name": "staff",
        "nsfw": False,
        "permission_overwrites": [
            {"id": GUILD, "type": 0, "allow": "0", "deny": READ},
            {"id": ROLE, "type": 0, "allow": READ, "deny": "0"},
        ],
    }
    alice = {"id": READER, "username": "alice", "discriminator": "0", "flags": 0, "public_flags": 0}
    alice |= dict.fromkeys(("avatar", "global_name", "primary_guild"))
    member = {"user": alice, "roles": [ROLE], "flags": 0, "pending": False}
    message = {
        "id": MESSAGE,
        "channel_id": CHANNEL,
        "author": alice,
        "type": 0,
        "content": marker,
        "timestamp": "2026-03-01T10:00:00.123000+00:00",
        "edited_timestamp": None,
        "flags": 0,
        **dict.fromkeys(("tts", "mention_everyone", "pinned"), False),
        **{key: [] for key in ("mentions", "mention_roles", "attachments", "embeds", "components")},
    }
    api = "/api/v10"
    resources = {
        f"{api}/guilds/{GUILD}": guild,
        f"{api}/guilds/{GUILD}/members/{READER}": member,
        f"{api}/channels/{CHANNEL}": channel,
    }

    def answer(request):
        if request.user != INDEXER or not request.headers["Authorization"].startswith("Bot "):
            return 401, {"message": "401: Unauthorized", "code": 0}
        if not request.headers.get("User-Agent", "").startswith("DiscordBot ("):
            return 403, {"message": "Cloudflare is blocking your request", "code": 40333}
        query = dict(request.query)
        if request.path == f"{api}/channels/{CHANNEL}/messages":
            limit, before = query.pop("limit", "50"), query.pop("before", str(1 << 63))
            if not query and 1 <= int(limit) <= 100:
                return 200, [message] if int(MESSAGE) < int(before) else []
        elif request.path in resources and not query:
            return 200, resources[request.path]
        elif not query:
            return 404, {"message": "404: Not Found", "code": 0}
        return 400, {"message": "Invalid Form Body", "code": 50035}

    with provider(answer) as service:
        settings = {"api_endpoint": service.endpoint, "bot_token": {"env": INDEXER}}
        scope = {"guild_id": GUILD, "channel_id": CHANNEL, "user_ids": [READER]}
        reader = f"usr:discord:{urlsplit(service.endpoint).netloc}:{GUILD}:{READER}"
        # The role is the only thing that opens the channel to the reader.
        yield (
            settings,
            scope,
            service.env,
            reader,
            lambda: member.update(roles=[]),
            lambda: member.update(roles=[ROLE]),
        )
