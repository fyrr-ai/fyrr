# Microsoft Teams connector

One source reads [channel posts](https://learn.microsoft.com/en-us/graph/api/channel-list-messages?view=graph-rest-1.0)
and their [replies](https://learn.microsoft.com/en-us/graph/api/chatmessage-list-replies?view=graph-rest-1.0)
through Microsoft Graph v1.0. It does not enumerate teams, channels or chats.

## Setup

Grant the application `ChannelMessage.Read.Group` through resource-specific
consent for the team, or use a delegated work or school account with
`ChannelMessage.Read.All` and access to the channel. For application access,
obtain the token in the channel owner's tenant. Set `FYRR_TEAMS_TOKEN` to
the Graph access token in the writer's environment. Supply a fresh token
when it expires. The connector does not refresh it.

Copy the team's UUID and the channel's case-sensitive ID from Graph.
Use the raw ID, with `:` and `@` decoded. Install the `teams` extra as
described in [shared configuration](README.md#shared-configuration).
Choose [delegated checks](#delegated-access-checks) or fixed readers.

```toml
[[sources]]
id = "teams-ops"
type = "teams"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
access_token = { env = "FYRR_TEAMS_TOKEN" }

[sources.scope]
team_id = "c5016ea0-d0a7-42db-aa67-463aea143149"
channel_id = "19:abc@thread.tacv2"
```

The default `settings.api_endpoint` is `https://graph.microsoft.com`.
Any replacement origin receives all configured bearer tokens. Only HTTPS and local
loopback HTTP are supported.

**Every fixed reader can read every indexed message.** In this mode, changes
to team membership do not revoke access in fyrr. For private or shared channels,
verify that every reader may see the entire channel history.

## Delegated access checks

Set the [identity encryption key](README.md#shared-configuration) and
supply a distinct delegated Graph token for each reader. Each token needs
`ChannelMessage.Read.All`, `Channel.ReadBasic.All`, `ChannelMember.Read.All`
and access to the reader's own [profile](https://learn.microsoft.com/en-us/graph/api/user-get),
including `id`, `accountEnabled` and `userType`. Use the lowercase Entra
object ID returned by `/v1.0/me`.

```toml
[[sources]]
id = "teams-ops-sync"
type = "teams"
permissions = "sync"

[sources.intervals]
permissions = "15m"
members = "15m"

[sources.settings]
access_token = { env = "FYRR_TEAMS_TOKEN" }

[[sources.settings.profiles]]
user_id = "44444444-4444-4444-8444-444444444444"
access_token = { env = "FYRR_TEAMS_READER_TOKEN" }

[sources.scope]
team_id = "c5016ea0-d0a7-42db-aa67-463aea143149"
channel_id = "19:abc@thread.tacv2"
```

Repeat the profile table for up to 64 users. Map each reader to
`usr:graph:<host>:<user-id>` using the lowercase Graph host with any
explicit port. The primary token alone grants no access.

For standard, private and shared channels, the connector checks the
[channel roster](https://learn.microsoft.com/en-us/graph/api/channel-list-allmembers)
using each reader's token. Only enabled, direct members or owners in the
channel's tenant qualify. A history start can be set
[only for members of a chat](https://learn.microsoft.com/en-us/graph/api/resources/aaduserconversationmember?view=graph-rest-1.0),
so a member whose `visibleHistoryStartDateTime` is absent, null or
`0001-01-01T00:00:00Z` counts as seeing the whole channel. Guests, indirect
members of shared channels and readers with any other history value receive
no grants, even for recent posts. Team membership alone is insufficient.

Each permissions or members sync repeats the message and reply scan for
each eligible profile. A reader gets only the posts and replies whose
rendered text and metadata match both the primary scan and the index.
Only readers with a match appear as members. Two scans must agree.
A failed personal scan excludes that reader. A failed primary scan or
disagreement stops publication. Old grants can remain until a successful
permissions sync and commit.

## Documents and limits

Each post is a `teams-message` document with root ID
`teams:<team-id>:<channel-id>:<post-id>`. Each reply adds `:<reply-id>`
to its parent's root ID because [message IDs can repeat across threads](https://learn.microsoft.com/en-us/graph/api/resources/chatmessage?view=graph-rest-1.0).
The title is the subject or `Teams message <id>`. The body is plain text
or text extracted from HTML. Metadata includes the Teams link, channel ID
and last modification time.

- Deleted messages, system events, recipient-specific messages and messages
  with a policy violation are excluded. Replies are read only for included posts. Attachments,
  hosted images and reactions are not fetched separately.
- The connector accepts channel IDs of the form `19:…@thread.tacv2` or
  `19:…@thread.skype`, numeric message IDs and message links under
  `https://teams.microsoft.com/l/message/`. A team, channel or parent ID
  mismatch fails the scan.
- Each scan requests up to 50 posts per page and makes at least one
  additional request per included post, even when it has no replies.
  Prefer small channels. Deletion requires two complete scans that agree
  on the missing IDs. A permissions sync can revoke access sooner.

Each scan has a budget of 10,000 requests including retries. Leave room for channel membership, message pages and a separate replies request per root post.
