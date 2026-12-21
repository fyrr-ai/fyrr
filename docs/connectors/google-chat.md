# Google Chat connector

> **In short**
>
> - Reads text messages and replies in one named space with history enabled.
> - Every fixed reader can search every indexed message in the space.

## Setup

1. Enable the Google Chat API and obtain a user OAuth token with
   [`chat.spaces.readonly`](https://developers.google.com/workspace/chat/api/reference/rest/v1/spaces/get)
   and [`chat.messages.readonly`](https://developers.google.com/workspace/chat/api/reference/rest/v1/spaces.messages/list).
   The user must belong to the space. Replace the token in the writer's
   environment before expiry.
2. Copy the ID after `spaces/` from the space resource name. Only a
   [named space](https://developers.google.com/workspace/chat/api/reference/rest/v1/spaces)
   with `spaceType = SPACE` and `spaceHistoryState = HISTORY_ON` is accepted.
3. Restrict fixed readers to people authorized to read the entire history.
   Leaving the space does not revoke a fixed reader's access in fyrr. Switching
   history off stops new scans and does not erase previously indexed messages.

## Configuration

Install the `google-chat` extra as described in [shared configuration](README.md#shared-configuration).
`settings.api_endpoint` defaults to `https://chat.googleapis.com`. Any override
receives every account’s token. Use only a trusted HTTPS origin without a path.

```toml
[[sources]]
id = "team-chat"
type = "google-chat"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_GOOGLE_CHAT_TOKEN" }

[sources.scope]
space_id = "AAAAAAAAAAA"
```

## Documents and limits

Each `google-chat-message` has the root ID `google-chat:<space-id>:<message-id>`,
the space ID as `project` and the message API endpoint as `source_uri`. The
space name precedes the message text. The last edit time, or creation time
for unedited messages, becomes `updated_at`.

The connector skips [messages](https://developers.google.com/workspace/chat/api/reference/rest/v1/spaces.messages)
marked private or deleted and those without plain text. It does not import
cards, attachments, reaction summaries, direct messages or group chats.
The API can include messages from blocked members.

Each pass checks the space, then follows message page tokens to the end.
Repeated tokens or message IDs, unexpected pagination fields and mismatched
space IDs fail the scan. The connector accepts up to 100,000 messages per
pass, including skipped messages. The response limit is
16 MiB per request. A scan allows up to 10,000 requests including retries.

A message that disappears, becomes private or loses all text is removed
after two complete scans agree on the remaining IDs and the writer commits.
Failed scans can leave older messages searchable.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token. Add up to 64 profiles with unique, stable user IDs. Give each
account a separate environment variable and a distinct user OAuth token
with the same scopes as the primary token.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GOOGLE_CHAT_ALICE" }
```

Verify who owns the token before linking `usr:profile:team-chat:alice`
to Alice in the directory. A wrong binding can expose private content.

With profiles configured, permission and member runs check the space and
messages twice as the primary account and each available reader. A reader
gets only messages whose text and metadata match both the primary view
and the indexed revision. New or edited messages require fresh proof.
Only readers with a matching message appear as members.

A missing personal token or failed personal page excludes that reader
from the entire pass. An empty profile list grants nobody access.
A successful permission sync and commit can revoke access before content
deletion. Failed primary reads, conflicting credentials or inconsistent
grants can leave the previous permissions in effect. Turning off history also stops primary reads, so later membership changes cannot revoke existing grants until a successful sync.
