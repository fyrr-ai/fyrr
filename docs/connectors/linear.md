# Linear connector

> **In short**
>
> - **Reads** the issues of the Linear teams you select.
> - **Leaves out** archived issues, comments, attachments and project documents.
> - **Needs** a personal API key with read access to the teams.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a [personal API key](https://linear.app/docs/api-and-webhooks) with **Read**
   access, limited to the teams. Put it into `FYRR_LINEAR_API_KEY` in the writer's
   environment.
2. Find the IDs of the teams: run `{ teams { nodes { id name } } }` against
   [Linear's GraphQL API](https://linear.app/developers/graphql) with the key.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "linear-eng"
type = "linear"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
api_key = { env = "FYRR_LINEAR_API_KEY" }

[sources.scope]
team_ids = ["11111111-1111-4111-8111-111111111111"]
```

`team_ids` holds 1 to 64 teams. List every sub-team too.

## Documents

Each issue is one document with the ID `linear:issue:<uuid>`. It holds the issue's key,
title and Markdown description. The ID stays when the key changes.

| Field | Value |
| --- | --- |
| `source_type` | `linear-issue` |
| `project` | The name of the project, if the issue has one |
| `status` | The name of the issue's state |
| `updated_at` | When the issue last changed |

## Limits

One request reads 50 issues. Linear counts its [rate
limits](https://linear.app/developers/rate-limiting) for each user, across all of the
user's keys. When it refuses a request without saying how long to wait, the run fails.
With the key of a person, only that person loses access until a later run succeeds.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal API key of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_key = { env = "FYRR_LINEAR_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:linear-eng:alice` to Alice.
She needs access to every team of the source: one team that she cannot open costs her all
of them. Use one source for each group of teams with the same members.
