# Zulip connector

One source reads the messages visible to a bot in one Zulip channel.
Every [message request](https://zulip.com/api/get-messages) uses a
[channel filter](https://zulip.com/api/construct-narrow) with the numeric
channel ID. The connector never lists channels or indexes direct messages.

## Setup

1. Create a generic bot in the Zulip organization and subscribe it to the
   channel. Check how much history the bot can read. Channels with protected
   history can hide messages sent before the bot joined.
2. Use the bot's [Zulip credentials](https://zulip.com/api/api-keys).
   Set `api_endpoint` to the organization's HTTPS origin without a trailing
   slash or API path, and `bot_email` to the bot's email address. Set
   `FYRR_ZULIP_API_KEY` in the writer's environment. The configured origin
   receives both credentials via [HTTP Basic authentication](https://zulip.com/api/http-headers).
   HTTP is allowed only on loopback for tests.
3. Copy the numeric channel ID from Zulip. For example, the
   [channel link](https://zulip.com/api/zulip-urls) ending in
   `#narrow/channel/42-ops` gives `stream_id = 42`. The server must support the `channel`
   filter and report the pagination and channel flags below.

Install the `zulip` extra and set the [identity encryption key](README.md#shared-configuration)
for synchronized permissions.

```toml
[[sources]]
id = "zulip-ops"
type = "zulip"
permissions = "sync"

[sources.intervals]
permissions = "15m"
members = "15m"

[sources.settings]
api_endpoint = "https://example.zulipchat.com"
bot_email = "fyrr-bot@example.zulipchat.com"
api_key = { env = "FYRR_ZULIP_API_KEY" }

[sources.scope]
stream_id = 42
```

For a fixed audience, set `permissions = "fixed"` and `readers = ["grp:ops"]`
under `[[sources]]` and omit the intervals above. **Every fixed reader can
read the bot's entire indexed history**, including private and archived
messages. Membership and channel restrictions do not revoke fixed access.

## Documents and limits

Each message becomes one `zulip-message` document with root ID
`zulip:<stream-id>:<message-id>`. The title is the topic or
`Zulip message <id>`. The body is text extracted from rendered HTML.
Metadata includes the channel ID, a link to the message and the last
content edit time, falling back to the send time. The connector skips
edit history and reactions and does not download attachments.

The scan requests up to 100 messages at a time, starting at the oldest
and advancing past the last returned ID until Zulip reports `found_newest`.
The first page must report `found_oldest`. A short page before the end,
a repeated or decreasing message ID, ignored parameters, a direct message,
a different channel or `history_limited` aborts the scan. Two complete
scans must agree on the remaining message IDs before a content sync
deletes missing messages.

A scan accepts up to 100,000 documents. The response limit is
16 MiB per request. A scan allows up to 10,000 requests including retries.
Each permissions or members run reads the full history twice. Allow enough
time for both passes. If a scan fails, earlier grants remain in effect.

## Channel membership

For `permissions = "sync"`, the bot must be able to read
[channel details](https://zulip.com/api/get-stream-by-id),
[subscribers](https://zulip.com/api/get-subscribers) and the
[user directory](https://zulip.com/api/get-users). Only active human
subscribers receive grants, even for public channels. Private channels
qualify under the same rule. The channel must explicitly report
`is_archived = false` and `history_public_to_subscribers = true`. With
protected history, membership alone cannot prove access to older messages,
so the connector grants no messages in that channel.

Link trusted accounts to `usr:zulip:<host>:<user-id>` using the lowercase
configured host including any explicit port and the numeric Zulip user ID.
Only readers of matching revisions appear in the member snapshot.

New and edited messages start without readers. Two permission scans must
agree on the readers and the stored message revision. A successful
permissions sync and commit revoke access on unsubscribe, deactivation,
archival, restricted history, disappearance or a changed revision.
**Failed scans keep previous grants.** Monitor
[permission reads](../operations.md#alert-on-source-reads) and
[retire the source](../security.md#revocation) if access must stop sooner.
