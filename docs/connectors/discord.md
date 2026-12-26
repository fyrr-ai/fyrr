# Discord connector

> **In short**
>
> - **Reads** the messages and inline replies of one text channel on one server.
> - **Leaves out** direct messages, threads, attachments, embeds and system messages.
> - **Needs** a bot with **Message Content Intent**.
> - **Rights with `sync`** come from the channel, for
>   [the accounts you list](#synchronized-access).

## Setup

1. Create a bot in the [Discord Developer Portal](https://discord.com/developers/applications).
   Turn on **Message Content Intent** on its Bot page, and get Discord's approval if it asks
   for one.
2. Add the bot to the server. In the channel, allow it **View Channel** and **Read Message
   History**.
3. Put the bot's token into `FYRR_DISCORD_TOKEN` in the writer's environment, without the
   word `Bot`.
4. Turn on Developer Mode in Discord, and copy the IDs of the server and the channel. Keep
   the quotes.
5. Add the source, then [try it and publish it](README.md#add-a-source).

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

With `fixed`, every reader gets the whole history of the channel.

## Documents

Each message with text is one document with the ID
`discord:<guild-id>:<channel-id>:<message-id>`. Its title is `Discord message <id>`.

| Field | Value |
| --- | --- |
| `source_type` | `discord-message` |
| `project` | The channel ID |
| `updated_at` | When the message was last edited, or else sent |

## Limits

- If Discord returns an empty history, fyrr checks one previously indexed message
  before removing any (needs v0.3.0). Only Discord's **Unknown Message** response
  confirms the deletion. Otherwise the sync fails with `discord_history_unverified`
  and keeps all indexed messages. Check that the bot has **Read Message History**
  in the channel, then retry the sync.
- Without Message Content Intent, Discord hides the text of messages. The scan then fails
  and removes nothing. [The reason](README.md#when-a-connector-fails) is
  `discord_message_content_required`.

## Synchronized access

The bot checks which of the accounts you list can read the channel:

1. Copy the user IDs of up to 64 people in Developer Mode.
2. Set the [encryption key](access.md#set-it-up), and use this source instead of the one above:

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

3. [Connect](access.md#connect-accounts-to-people) each account to a person. Here it is
   `usr:discord:discord.com:123456789012345678:345678901234567890`: the host, the server and
   the user.

A person reads the messages when they are a full member of the server, can see the channel
and can read its history. The connector applies [Discord's own
rules](https://docs.discord.com/developers/topics/permissions#permission-overwrites) for
the owner, administrators, roles and single members. It refuses bots, voice guests,
members who have not finished joining, and channels or servers with an age limit, because
a bot cannot check a member's age.
