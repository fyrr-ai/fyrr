# Discord connector

> **In short**
>
> - **Reads** one text channel or a selection of text, announcement and forum
>   channels on one server. With `include`, this covers active and archived
>   public threads (needs v0.3.0).
> - **Leaves out** direct messages, private threads, attachments, embeds and system messages.
> - **Needs** a bot with **Message Content Intent**.
> - **Rights with `sync`** come from the channel, for
>   [the accounts you list](#synchronized-access).

## Setup

1. Create a bot in the [Discord Developer Portal](https://discord.com/developers/applications).
   Turn on **Message Content Intent** on its Bot page, and get Discord's approval if it asks
   for one.
2. Add the bot to the server. In each selected channel, allow it **View Channel** and **Read Message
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

## Select channels (needs v0.3.0)

To discover channels on each run, replace the scope above with

```toml
[sources.scope]
guild_id = "123456789012345678"
include = ["*"]
exclude = ["random", "social-*"]
```

Each list takes up to 64 channel IDs, case-sensitive names or patterns.
An entry from `1` to `18446744073709551615` in decimal digits without leading
zeros matches only a channel ID. For a channel named `2024`, copy its ID
from Discord instead of entering `2024`. Other entries match names. Use `*`
for any number of characters and `?` for one. Exclusions win. The next run
picks up new matches.

An unmatched name or pattern in either list, an unmatched ID in `include`
or an empty final selection stops the run with `discord_scope_mismatch`.
This stops permission updates for **every channel in the source**. Correct
typos and renamed channels, then sync again.

- If Discord deletes a channel, remove its entry from `include`. An indexed ID
  still matches until its last document is removed.
- If the bot can no longer see a channel, its name cannot match. To remove
  its documents, remove its explicit entry from `include` and put its ID in
  `exclude` in place of its name.

Check excluded IDs yourself. fyrr accepts IDs of hidden or deleted channels
without looking them up, so a mistyped ID can exclude nothing.
If an ID is absent from the channel list and equals the name of a channel
that would be indexed, the run stops with `discord_scope_mismatch`. This
also applies while the hidden channel still has indexed documents. To
exclude both channels, list both IDs in `exclude`.

Use `channel_id` alone for the original single-channel behavior.

- With `fixed`, names and patterns select channels where `@everyone` has
  **View Channel** after channel overrides. To add a private channel, name
  its exact ID, for example `include = ["ops-*", "234567890123456789"]`.
  Every configured reader can search every indexed document, including
  private history. Remove access in fyrr before changing channel visibility.
- With `sync`, names and patterns also select private channels the bot can
  read. Each account needs access to the individual parent channel, including
  for [public threads and forum posts](https://docs.discord.com/developers/topics/threads).
  Keep `user_ids` in the scope as in [Synchronized access](#synchronized-access).
- Direct messages and private threads stay out even if the bot belongs to them.

## Documents

With `channel_id`, each message or inline reply with text keeps its original
ID `discord:<guild-id>:<channel-id>:<message-id>`, type `discord-message`,
revision and requests. The title is `Discord message <id>`.

With `include`, a forum post or public thread is one `discord-thread` document
with its opening message and replies in chronological order. Other messages
share a `discord-window` until a gap exceeds five minutes or the next message
would exceed the window size below. A larger message stands alone.
A result opens the thread or the first message of the conversation.

The ID is `discord:<guild-id>:<channel-id>:thread:<thread-id>` or
`discord:<guild-id>:<channel-id>:window:<first-message-id>`. Switching from
`channel_id` to `include` reindexes the history. In both modes `project` is the
parent channel ID and `updated_at` is the latest send or edit time.

## Limits

| Limit | Maximum |
| --- | ---: |
| Documents per pass (`document_limit`) | 100,000 |
| Requests per run with `include` (`request_limit`) | 10,000 |
| Conversation window (KiB of UTF-8 text) | 16 |

At four messages per document, 100,000 documents hold about 400,000 messages.
Isolated messages can each use a document. The request limit can come first.
A pass reads up to 100 messages per request and checks for an empty final
page in each channel and thread. It also lists active threads once and archived threads
per channel. With `fixed`, it rechecks the channel and public visibility
before publishing. Deletion checks, reconciliation, permissions and member
syncs each take two passes.

Allow about **2,400 short threads or forum posts per source**. Each nonempty
thread with one page of messages costs four requests across two passes,
including the empty final pages. For example, with one forum selected by ID,
2,484 archived posts in 25 archive pages and no retries, reconciliation with
`fixed` and a permissions sync for one user each take 9,998 requests.
Each pass uses five requests for server, channel, bot and active thread
data, 25 for the archive, 4,968 for messages and one for the channel recheck
or user lookup. Post 2,485 exceeds the limit. Longer threads and more channels
or users leave less room. Split a large server across sources with separate
IDs and non-overlapping channel selections.

- With `include`, Discord can return empty pages if the bot loses **Read Message
  History**. If the parent channel and all its public threads return no messages,
  fyrr keeps the channel's indexed documents. One empty thread does not block
  updates to its siblings. HTTP 403 and 404 also preserve documents, with one
  exception. If two channel lists omit the channel and both direct lookups
  return HTTP 404 with **Unknown Channel** (10003), fyrr removes its documents.
  Check `unread_parts` and restore the bot's access. Fixed readers retain access
  to old text. With `sync`, a refusal revokes access until the connector can
  verify it again.
- With `channel_id`, if Discord returns an empty history, fyrr checks one
  previously indexed message before removing any (needs v0.3.0). Only Discord's
  **Unknown Message** response confirms the deletion. Otherwise the sync fails
  with `discord_history_unverified` and keeps all indexed messages.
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

## Check a forum on a live server

Give the bot access to a test forum. List the forum ID in `include` and
publish a post containing a unique word. Reply with a second word. Run
`fyrr writer sync discord-ops && fyrr writer commit` and search for each
word with the configured reader. Both should open the same thread.
Archive the post, repeat the sync and commit, and check both searches again.
