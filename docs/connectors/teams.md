# Microsoft Teams connector

> **In short**
>
> - **Reads** the posts and replies of one Teams channel.
> - **Leaves out** chats, system messages, attachments, images and reactions.
> - **Needs** a Microsoft Graph token.
> - **Rights with `sync`** come from
>   [reader profiles with Microsoft accounts](access.md#microsoft-accounts).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Get a Microsoft Graph token. Put it into `FYRR_TEAMS_TOKEN` in the writer's environment.
   There are two ways:
   - **For an application:** give it `ChannelMessage.Read.Group` for the team
     ([resource-specific
     consent](https://learn.microsoft.com/en-us/microsoftteams/platform/graph-api/rsc/resource-specific-consent)).
     Get the token in the tenant that owns the channel.
   - **For an account:** use a work or school account that can open the channel, with the
     delegated permission `ChannelMessage.Read.All`.
2. Find the team's ID and the channel's ID in Graph. Write the channel's ID with a plain `:`
   and `@`, not `%3A` and `%40`.
3. Add the source, then [try it and publish it](README.md#add-a-source).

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

- With `fixed`, check a private or shared channel first: everybody in `readers` finds its
  whole history.
- The connector does not renew the token: replace it before it expires.

## Documents

Each post and each reply is one document. A post has the ID
`teams:<team-id>:<channel-id>:<post-id>`; a reply adds `:<reply-id>`. The document holds the
subject, or `Teams message <id>`, and the text.

| Field | Value |
| --- | --- |
| `source_type` | `teams-message` |
| `project` | The channel ID |
| `updated_at` | When the message last changed |

Deleted messages are removed, and so are messages that a policy blocked. When a post is
removed, its replies are removed too.

## Limits

Each post takes at least one request for its replies, even when it has none, and one scan may
make 10,000. Choose channels with fewer than about 9,000 posts.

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

Only direct members and owners of the channel, from the tenant that owns it, can read. Being
in the team is not enough for a private or shared channel. These people find nothing, not even
recent posts:

- guests;
- people who reach a shared channel through another team;
- people who see only part of the history.
