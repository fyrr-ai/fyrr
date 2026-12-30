# Bitbucket Cloud connector

> **In short**
>
> - **Reads** open, merged, declined and superseded pull requests in one or more
>   repositories, including pull requests from forks. Comments are optional.
> - **Private repositories come along.** With `fixed`, everyone in `readers` sees
>   every selected pull request and comment, including those in private repositories
>   added later.
> - **Leaves out** draft pull requests, pending and deleted comments, diffs, commits and
>   attachments.
> - **Needs** a bearer token that can read pull requests and, for `repositories`,
>   [list workspace repositories](https://developer.atlassian.com/cloud/bitbucket/rest/api-group-repositories/).
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. For one repository, create a repository access token with pull request read access.
   For a workspace, use a [workspace access token](https://support.atlassian.com/bitbucket-cloud/docs/workspace-access-token-permissions/)
   (Premium) or a workspace OAuth bearer token with read access to repositories and
   pull requests (`repository` and `pullrequest`). Put it into `FYRR_BITBUCKET_TOKEN`
   in the writer's environment. The connector does not renew it.
2. Take the workspace ID and repository slug from a repository URL.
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

### Read a workspace (needs v0.3.0)

Replace the scope above with this one to read every repository the token can open.

```toml
[sources.scope]
workspace = "fyrr"
repositories = ["*"]
# exclude = ["secret-*"]
# comments = true
```

Use `repositories = ["docs-*"]` for one prefix or mix slugs and patterns, for
example `["handbook", "docs-*"]`. A `*` matches any number of characters and a
`?` matches one. `exclude` wins. Comments are off unless you set `comments = true`.

Every scan lists the workspace again. A new match joins on the next run. An
incomplete or empty list, an empty selection or any pattern or slug in either
list with no match on the main account stops the run before it changes access
or deletes documents. A personal token may see fewer repositories.

Two complete scans must miss a repository or pull request before its documents
are deleted. If Bitbucket refuses one repository (403 or 404), fyrr keeps its
documents and revokes their synced access. A server error (500) keeps existing
grants for unchanged versions. The other repositories continue in both cases.

## Documents

Each pull request is one document with its title and summary. When enabled, each published
comment is a document of its own, inline comments and replies included.

| Field | Value |
| --- | --- |
| `source_type` | `bitbucket-pull-request` or `bitbucket-comment` |
| `project` | The workspace and the repository |
| `status` | The state of the pull request |
| `updated_at` | When the pull request or the comment last changed |

With `repository`, IDs still contain the workspace and slug. Existing sources
keep their IDs, revisions and requests, including comments. With `repositories`,
IDs use the repository UUID, so a rename keeps the same IDs if the new slug
still matches. Switching between the two modes changes IDs.

## Limits

Bitbucket allows [1,000 requests an
hour](https://support.atlassian.com/bitbucket-cloud/docs/api-request-limits/), or up to
10,000 for an access token of a workspace on a Standard or Premium plan with more than 100
paid users. Count one request per page of 50 workspace repositories in
`repositories` mode, then one per page of 50 pull requests in each selected
repository (at least one per repository). With comments, add one per page of
50 comments for each non-draft pull request unless Bitbucket reports zero.

For example, 150 repositories with 175 pull requests each and 50 with 225 each
give 37,500 pull requests in 200 repositories. At one content scan per hour,
the calculated cost without comments is 4 + 150 × 4 + 50 × 5 = 854 requests
per hour (about 850). With 22,150 comment pages it rises to 23,004 (about
23,000). That exceeds both the hourly limit and the connector's 10,000-request
limit per scan. [Split the source](README.md#what-every-connector-does) by
slug or prefix before reaching that limit or 100,000 documents. Sources using
the same token share its hourly budget.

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
