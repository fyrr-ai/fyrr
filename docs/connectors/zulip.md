# Zulip connector

> **In short**
>
> - **Reads** one channel or conversations across matching Zulip channels.
> - **Leaves out** direct messages, edit history, reactions and attachments.
> - **Needs** a bot. Public channels need no subscription.
> - **Rights with `sync`** follow each channel's subscribers.

## Setup

1. Create a generic bot. Subscribe it to each private channel you want to read.
   When history is protected, the bot sees only messages sent after it joined.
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
include = ["*"]
exclude = ["random", "social-*"]
```

## Choosing channels (needs v0.3.0)

With `include`, fyrr [lists channels](https://zulip.com/api/get-streams) on every run.
A new matching channel appears on the next sync. Use quoted channel IDs, exact names
or case-sensitive name patterns. `*` matches any number of characters and `?` matches
one. Omit `exclude` to keep every match. An exclusion always wins.

- **With `fixed`**, names and patterns such as `*` select public channels only.
  If a channel selected only this way becomes private or is archived, fyrr removes
  its documents after two complete lists omit it. To include a private channel,
  name its ID, for example `include = ["ops-*", "42"]`. While the ID stays in
  `include`, everyone in `readers` can still read its indexed history if the bot
  loses access. Remove the ID to let the next two complete lists remove the
  missing channel's documents. For immediate revocation, remove access in fyrr
  before changing a channel's visibility.
- **With `sync`**, `["*"]` also selects private channels the bot can read.
  A subscription to one channel gives no access to another.
- A failed or empty channel list, an unmatched name or pattern, or an empty
  selection stops the run. Check the names in both lists.

To keep one document per message, replace the whole scope with the following.
`stream_id` cannot be combined with `include` or `exclude`.

```toml
[sources.scope]
stream_id = 42
```

## Documents

With `include`, one document holds a topic in one channel. It links to the first
message and lists the messages in order as plain text. The ID is
`zulip:<channel>:topic:<hash>`, where the hash covers the lowercase topic name.
Messages without a topic share one document per channel.

With `stream_id`, each message keeps its ID `zulip:<channel>:<message-id>`, revision
and request pattern. The title is the topic or `Zulip message <id>`.

| Field | Value |
| --- | --- |
| `source_type` | `zulip-topic` with `include`, `zulip-message` with `stream_id` |
| `project` | The channel's number |
| `updated_at` | Latest edit or send time in the document |

**[Search filters](../mcp-tools.md#shared-connector-attributes-needs-v030) (needs v0.3.0).** Use `project_name` for the channel name at the last message edit, or
`projects` for the channel number. A rename alone does not rewrite the messages.

## Capacity and failed reads

A source holds up to 100,000 documents. At ten messages per topic on average,
that is about one million messages with `include`, or 100,000 messages with
`stream_id`. Each topic must fit the [document size limit](../limits.md).
Larger documents go into quarantine.

With `include`, each [message page](https://zulip.com/api/get-messages) holds up to
1,000 messages per channel. With `stream_id`, it holds 100. Permissions and members
each read the history twice. A run can make up to 10,000 requests, including
channel and subscriber checks. On `document_limit` or `request_limit`,
[split the channels across sources](README.md#what-every-connector-does)
with distinct IDs and non-overlapping selections.

With `include`, if Zulip refuses a read of a selected channel, fyrr keeps its
indexed documents and continues with the other channels. With `sync`, this also
applies when a channel disappears from the list. A permissions run revokes
access on a definite refusal. A temporary channel failure withholds new grants
until a successful read. Check `unread_parts` in `writer status`. A refused API
key, a rate limit or a restricted history from the server stops the run.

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
