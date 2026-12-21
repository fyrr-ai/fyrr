# Discord connector

One source reads [messages](https://docs.discord.com/developers/resources/message#get-channel-messages)
from one server text channel through Discord REST API v10. It checks the
server (guild) ID, channel ID and [channel type](https://docs.discord.com/developers/resources/channel#channel-types)
before requesting history. It never reads direct messages or follows threads.

## Setup

1. Create a bot in the [Discord Developer Portal](https://discord.com/developers/applications).
   Enable **Message Content Intent** on the Bot page and obtain approval
   if Discord requires it.
2. Install the bot in the server. Grant it **View Channel** and **Read
   Message History** in the selected channel. Set `FYRR_DISCORD_TOKEN` in
   the writer's environment to the raw bot token without the `Bot ` prefix.
3. Enable Developer Mode in Discord and copy the server and channel IDs.
   Use decimal strings for both. See [shared configuration](README.md#shared-configuration)
   for installation and sync intervals.

```toml
[[sources]]
id = "discord-ops"
type = "discord"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
bot_token = { env = "FYRR_DISCORD_TOKEN" }

[sources.scope]
guild_id = "123456789012345678"
channel_id = "234567890123456789"
```

The default `settings.api_endpoint` is `https://discord.com`. Any replacement
origin receives the bot token. Only HTTPS and local loopback HTTP are supported.

**Every fixed reader can read every indexed message.** In fixed mode, Discord
role and membership changes do not revoke access in fyrr. Verify that every
reader may see the entire channel history.

## Synchronized readers

Set the [identity encryption key](README.md#shared-configuration) and copy
the user IDs of up to 64 candidates in Developer Mode. Use the following
configuration instead of the fixed reader example.

```toml
[[sources]]
id = "discord-ops"
type = "discord"
permissions = "sync"

[sources.intervals]
permissions = "15m"
members = "15m"

[sources.settings]
bot_token = { env = "FYRR_DISCORD_TOKEN" }

[sources.scope]
guild_id = "123456789012345678"
channel_id = "234567890123456789"
user_ids = ["345678901234567890"]
```

Map verified accounts to `usr:discord:<host>:<guild-id>:<user-id>` using
the lowercase API host including any explicit port. The example grants
`usr:discord:discord.com:123456789012345678:345678901234567890` only if
the member can see the channel and read its history. An empty list grants
nobody access.

For messages matching an indexed revision, permissions and members scans
check the guild, the channel and each
[individual membership](https://docs.discord.com/developers/resources/guild#get-guild-member).
The connector applies [Discord's permission order](https://docs.discord.com/developers/topics/permissions#permission-overwrites)
for the server owner, administrators, `@everyone`, roles and user overrides.
It excludes bots, system users, voice guests and members without explicit
`pending=false` and member flags. A membership 404 removes the user.
Only channels marked `nsfw=false` in default or safe guilds are eligible.
The bot cannot verify a member's age.

New or edited messages have no readers until two matching scans confirm
access to the indexed revision. A failed read preserves the previously
published rights. Run a permissions sync and commit to publish revocations.

## Documents and limits

Each ordinary message or inline reply with text becomes a `discord-message`
document with root ID `discord:<guild-id>:<channel-id>:<message-id>`. Its
title is `Discord message <id>`. Metadata includes the Discord message link,
channel ID and edit time or, for unedited messages, the send time. The body
keeps the original message text. Referenced messages, attachments, embeds,
system events and ephemeral responses are excluded.

A scan accepts up to 100,000 documents. The response limit is
16 MiB per request. A scan allows up to 10,000 requests including retries.
Each permissions or members run reads the full history twice. Allow enough
time for both passes. If a scan fails, earlier grants remain in effect.

- On the first blank message or reply in each scan, the connector checks
  the bot's [application flags](https://docs.discord.com/developers/resources/application#application-flags).
  Without Message Content Intent, Discord can hide text. The scan fails
  with `discord_message_content_required` to prevent false deletions.
  With the intent, messages without text are skipped.
- Each scan requests up to 100 messages at a time, newest first, until
  Discord returns an empty page. Repeated or out-of-order IDs and messages
  outside the selected channel fail the scan.
- If the bot loses **Read Message History**, Discord can return an empty
  history. Two matching scans can then remove indexed messages. A failed
  scan leaves previous documents readable.
