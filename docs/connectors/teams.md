# Microsoft Teams connector

> **In short**
>
> - **Reads** posts and replies in one channel, one team or the standard channels
>   of selected public teams (needs v0.3.0).
> - **Leaves out** chats, system messages, files, images and reactions.
> - **Needs** a Microsoft Graph token or [automatic renewal](#automatic-renewal-needs-v030).
> - **Rights with `sync`** come from
>   [reader profiles with Microsoft accounts](access.md#microsoft-accounts).
> - **Tested** with HTTP simulations, including multi-team discovery. We have
>   not tested against a live Microsoft 365 tenant.
>   [Start with test data](README.md#all-connectors).

## Setup

For several teams, follow [Read public teams](#read-public-teams-needs-v030).
For one team or channel, follow these steps.

1. Get a Microsoft Graph token. Put it into `FYRR_TEAMS_TOKEN` in the writer's environment.
   There are two ways:
   - **For an application:** give it `ChannelMessage.Read.Group` for the team
     ([resource-specific
     consent](https://learn.microsoft.com/en-us/microsoftteams/platform/graph-api/rsc/resource-specific-consent)).
     Get the token in the tenant that owns the channel.
   - **For an account:** use a work or school account that can open the channel, with the
     delegated permission `ChannelMessage.Read.All`.
2. Find the team's ID in Graph. For one channel, find its ID too. Write the channel ID
   with a plain `:` and `@`, not `%3A` and `%40`.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "teams-ops"
type = "teams"
permissions = "fixed"
readers = ["grp:ops"]
intervals.content = "1d"

[sources.settings]
access_token = { env = "FYRR_TEAMS_TOKEN" }

[sources.scope]
team_id = "c5016ea0-d0a7-42db-aa67-463aea143149"
channel_id = "19:abc@thread.tacv2"
```

- With `fixed`, check a private or shared channel first: everybody in `readers` finds its
  whole history.
- Replace a pasted token before it expires and restart the writer.

### Read a whole team (needs v0.3.0)

With `permissions = "fixed"`, omit `channel_id` to read all standard channels.
Everyone in `readers` can search their full history. The next sync picks up new
channels and removes the documents of deleted channels after two complete scans.
Private and shared channels stay out. Set `channel_id` to read one of those
channels or to use `permissions = "sync"`.

To [list channels](https://learn.microsoft.com/en-us/graph/api/channel-list),
an app needs `ChannelSettings.Read.Group` alongside `ChannelMessage.Read.Group`.
An account needs `Channel.ReadBasic.All` alongside `ChannelMessage.Read.All`.

### Read public teams (needs v0.3.0)

**Everyone in `readers` can search all messages in the standard channels of
every selected public team.** This includes newly created teams and channels.
fyrr does not check whether a reader belongs to the team.

[Register a Microsoft 365 app](README.md#microsoft-365-app-registration-needs-v030)
and get tenant admin consent for these Graph application permissions.

| Permission | What fyrr reads |
| --- | --- |
| `Team.ReadBasic.All` | [Teams](https://learn.microsoft.com/en-us/graph/api/teams-list?view=graph-rest-1.0), including display names and visibility |
| `Channel.ReadBasic.All` | [Channel IDs and membership types](https://learn.microsoft.com/en-us/graph/api/channel-list) |
| `ChannelMessage.Read.All` | [Posts and replies](https://learn.microsoft.com/en-us/graph/api/channel-list-messages) |

```toml
[[sources]]
id = "teams-public"
type = "teams"
permissions = "fixed"
readers = ["grp:staff"]

[sources.intervals]
content = "1d"

[sources.settings.app]
tenant_id = "11111111-1111-4111-8111-111111111111"
client_id = "22222222-2222-4222-8222-222222222222"
client_secret = { env = "FYRR_GRAPH_SECRET" }

[sources.scope]
teams = ["*"]
exclude = ["Social*"]
```

Use `teams` with `fixed` only. Omit `team_id` and `channel_id`. To narrow the
selection, use `teams = ["Engineering*", "Operations"]`. Both `teams` and
`exclude` match display names case-sensitively. Only `*` is a wildcard and
matches zero or more characters. Brackets and `?` are literal, so
`[Legal] Cases` matches only that name. If any entry matches no team, the
run fails before reading channels. `exclude` always wins.

Every scan lists the teams again. Even an exact name requires Graph to report
`visibility` as `public` (ignoring case). Teams with private, hidden, missing or
unknown visibility stay out. Use a separate `team_id` source with its own
`readers` for a private team. Only channels marked `standard` are read.

A new public team or standard channel appears after the next content sync and
commit. When a team becomes private or leaves the selection, its indexed
threads remain searchable until two complete scans omit them and the writer
commits. A failed or incomplete team list cannot confirm a deletion.

If one team or channel returns `403`, `404` or repeated `500` responses, its
indexed threads stay searchable while the others keep syncing. The same
applies if a channel that had posts returns an empty list, or if Graph lists
no channels for a team or omits every channel's `membershipType`. Check the
unread counts in the content results of `writer sync`. To see them for the
last completed content read, run [`writer status --sources`](../cli.md#status).
The `--sources` flag makes extra storage requests.

### How often to check for changes

[Microsoft's Teams API polling rule](https://learn.microsoft.com/en-us/graph/api/resources/teams-api-overview#polling-requirements)
says, “If your app polls to see whether a resource has changed, you can only do that once per day.”

Set `content = "1d"` instead of the default `15m`. With fixed readers, this
still reads each channel **three times a day** in steady state. The content
run reads it once and the default daily `reconcile` reads it twice. A content
run that checks a deletion reads it a second time, bringing the total to four.
The daily setting alone does not meet the one-poll rule. Check the polling
requirements before scheduling the source.

With `permissions = "sync"`, both `intervals.permissions` and `intervals.members`
schedule [additional reads](access.md#what-a-run-costs) of messages and channel membership.
If you check daily, someone who leaves the channel can still find its messages in fyrr
for up to a day before the next check. The change then needs a commit and a
[reader version check](../security.md#revocation). Before enabling `sync`, decide whether
a daily check meets your access requirements.

### Automatic renewal (needs v0.3.0)

[App registration](README.md#microsoft-365-app-registration-needs-v030) requires
`permissions = "fixed"`. The app does not check each reader's Microsoft rights.
App-only renewal has not been tested against a real Microsoft tenant.

For chosen teams, request
[`ChannelMessage.Read.Group`](https://learn.microsoft.com/en-us/graph/api/channel-list-messages)
in the Teams app manifest and obtain resource-specific consent when installing it
in each team. To read channel messages across all teams, Microsoft requires a
tenant administrator to grant the application permission
[`ChannelMessage.Read.All`](https://learn.microsoft.com/en-us/graph/permissions-reference#channelmessagereadall).
Check any additional protected API approval requirements before deployment.

## Documents

In v0.3.0 a post and its replies form one document with the ID
`teams:<team-id>:<channel-id>:<post-id>`. Each message has its own section with
the author's name (or `unknown`), time, text and a link back to Teams.
You can search the text of Adaptive, Hero and Thumbnail cards.

| Field | Value |
| --- | --- |
| `source_type` | `teams-message` |
| `project` | The channel ID |
| `updated_at` | The most recent change to a message in the thread |

`retention_days` applies to the whole thread. A recent reply keeps the original
post searchable. Deleted and policy-blocked messages disappear. Removing the
post removes the thread. If a replacement goes into quarantine, the previous
thread leaves search too.

### Incomplete messages (needs v0.3.0)

Microsoft Graph may leave out details of a message. The other threads keep syncing:

| Missing | Result |
| --- | --- |
| Subject, text, author or card | The message is indexed without it. |
| One of the two times | The other one takes its place. |
| Text format | The text is read as HTML. |
| Link, team, channel, both times or the post a reply belongs to | The thread goes into [quarantine](../architecture.md#terms) and leaves search. |
| Message type, or whether it was deleted or blocked by a policy | The thread goes into quarantine and leaves search. |

A message without an ID stops the scan. It also stops if there are posts but not one is
complete, or not one has a text and its format, because then the whole answer is wrong.
The same goes for replies. The indexed threads stay, but with `sync` the next permissions
run withdraws every thread that it can't confirm.

When reading a whole team, a channel whose type is missing stays out, because it could be
private. Its indexed threads are removed like those of a deleted channel.

## Limits

In v0.3.0 [one request](https://learn.microsoft.com/en-us/graph/api/channel-list-messages)
reads up to 50 posts with replies. Long threads can take additional requests.
For example, with 10 teams, 5 standard channels per team and 100 posts per
channel, one scan takes **111 Graph requests** by calculation. That assumes
one team list page, 10 channel list pages and 50 × 2 message pages, with all
replies included and no retries. Three scans take 333 requests.

One scan can make 10,000 requests and read 100,000 threads across all teams.
If you hit `request_limit` or `document_limit`, split the source into
non-overlapping sets of team names or use separate sources per channel.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a delegated token of their
own with `ChannelMessage.Read.All`, `Channel.ReadBasic.All` and `ChannelMember.Read.All`.
[Microsoft accounts](access.md#microsoft-accounts) shows how to find their ID and connect
them:

```toml
[[sources.settings.profiles]]
user_id = "44444444-4444-4444-8444-444444444444"
access_token = { env = "FYRR_GRAPH_ALICE" }
```

Each person must see the same thread as the indexing account, including all its replies.
Only direct members and owners of the channel, from the tenant that owns it, can read. Being
in the team is not enough for a private or shared channel. These people find nothing, not even
recent posts:

- guests;
- people who reach a shared channel through another team;
- people who see only part of the history.
