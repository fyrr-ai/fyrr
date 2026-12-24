# Bitbucket Cloud connector

> **In short**
>
> - **Reads** the pull requests of one repository and their comments: open, merged,
>   declined and superseded ones, from forks too.
> - **Leaves out** draft pull requests, pending and deleted comments, diffs, commits and
>   attachments.
> - **Needs** a repository access token that can read pull requests.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a repository access token with read access to pull requests. Put it into
   `FYRR_BITBUCKET_TOKEN` in the writer's environment. The connector does not renew it.
2. Take `workspace` and `repository` from the repository's URL.
3. Set the intervals to fit [Bitbucket's hourly limit](#limits).
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "bitbucket-docs"
type = "bitbucket"
permissions = "fixed"
readers = ["grp:dev"]

[sources.settings]
access_token = { env = "FYRR_BITBUCKET_TOKEN" }

[sources.scope]
workspace = "fyrr"
repository = "docs"
```

## Documents

Each pull request is one document with its title and summary. Each published comment is a
document of its own, inline comments and replies included.

| Field | Value |
| --- | --- |
| `source_type` | `bitbucket-pull-request` or `bitbucket-comment` |
| `project` | The workspace and the repository |
| `status` | The state of the pull request |
| `updated_at` | When the pull request or the comment last changed |

IDs contain the workspace and the repository. After you rename or move the repository,
change the scope: every document then gets a new ID.

## Limits

Bitbucket allows [1,000 requests an
hour](https://support.atlassian.com/bitbucket-cloud/docs/api-request-limits/), or up to
10,000 for an access token of a workspace on a Standard or Premium plan with more than 100
paid users. A scan takes one request for every 50 pull requests, and at least one for each
pull request with comments.

| Runs of a source, each every 15 minutes | Scans in an hour | Requests left for one scan |
| --- | --- | --- |
| Content only (`fixed`) | 4 | 250 |
| Content, permissions and members (`sync`) | 20 | 50 |

These numbers are for the main token. A permissions run and a members run each
[scan twice](access.md#what-a-run-costs) for every token. Leave some requests free: a
document that disappeared costs another scan, and a complete listing costs two.

With 15-minute intervals and 500 pull requests, about 240 of them can have comments with
`fixed`, and about 40 with `sync`. For more, choose longer intervals. A run over the limit
fails, and the next one starts from the beginning.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a token that acts as them.
The shared token of a repository would show them everything:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_BITBUCKET_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:bitbucket-docs:alice` to
Alice.
