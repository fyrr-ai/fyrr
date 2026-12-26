# Zulip connector

> **In short**
>
> - **Reads** the messages of one Zulip channel that a bot can see.
> - **Leaves out** direct messages, edit history, reactions and attachments.
> - **Needs** a bot that is subscribed to the channel.
> - **Rights with `sync`** come from Zulip: the channel's subscribers.

## Setup

1. Create a generic bot and subscribe it to the channel. When the channel's history is
   protected, the bot sees only messages sent after it joined.
2. Copy the bot's e-mail address and its [API key](https://zulip.com/api/api-keys). Put
   the key into `FYRR_ZULIP_API_KEY` in the writer's environment.
3. Find the channel's number in its [address](https://zulip.com/api/zulip-urls). In
   `#narrow/channel/42-ops` it is `42`.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "zulip-ops"
type = "zulip"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
api_endpoint = "https://example.zulipchat.com"
bot_email = "fyrr-bot@example.zulipchat.com"
api_key = { env = "FYRR_ZULIP_API_KEY" }

[sources.scope]
stream_id = 42
```

With `fixed`, everybody in `readers` finds all the messages that the bot can read, also in
a private channel.

## Documents

Each message is one document with the ID `zulip:<channel>:<message-id>`. The title is the
topic, or `Zulip message <id>`, and the text is the message as plain text.

| Field | Value |
| --- | --- |
| `source_type` | `zulip-message` |
| `project` | The channel's number |
| `updated_at` | When the message was last edited, or sent |

**[Search filters](../mcp-tools.md#shared-connector-attributes-needs-v030) (needs v0.3.0).** Use `project_name` for the channel name at the last message edit, or
`projects` for the channel number. A rename alone does not rewrite the messages.

One request reads 100 messages, and one channel may have up to 100,000. Each permissions
run and each members run reads the whole history twice, so allow enough time. If Zulip
limits how much of the history can be read, as some plans do, the scan fails.

## Synchronized access

The channel's active subscribers can read its messages. Set the [encryption
key](access.md#set-it-up), and the mode and the intervals instead of `readers`:

```toml
permissions = "sync"

[sources.intervals]
permissions = "15m"
members = "15m"
```

[Connect](access.md#connect-accounts-to-people) `usr:zulip:<host>:<user-id>` to each
person. The host is the one in `api_endpoint`, in lowercase, with its port if it has one.
The bot must be able to read the [channel](https://zulip.com/api/get-stream-by-id), its
[subscribers](https://zulip.com/api/get-subscribers) and the [list of
users](https://zulip.com/api/get-users).

- **Being able to open a public channel is not enough.** A person has to be subscribed to it.
- **Bots and deactivated users** get nothing.
- **Nobody reads a channel that is archived, or whose history is protected.** There, being
  subscribed does not prove that a person may see the older messages.
