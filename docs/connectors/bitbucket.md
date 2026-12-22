# Bitbucket Cloud connector

One source reads the [pull requests and comments](https://developer.atlassian.com/cloud/bitbucket/rest/api-group-pullrequests/)
of one destination repository. It includes open, merged, declined and
superseded pull requests, including those from forks.

## Setup

Install the `bitbucket` extra as described in
[shared configuration](README.md#shared-configuration). Give the writer a
repository access token with pull request read access and put it in
`FYRR_BITBUCKET_TOKEN`. Use the workspace ID and repository slug from
the repository URL.

The connector sends all credentials as bearer tokens to
`https://api.bitbucket.org`. Only override `settings.api_endpoint` for a
trusted HTTPS origin or a loopback test server. The connector does not
perform a login or refresh expired tokens.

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

## Visibility and limits

**Every fixed reader can read every indexed document.** Keep readers aligned
with repository access. Fixed grants ignore membership changes.

Each pull request contributes its title and raw summary. Each published comment,
including inline comments and replies, is a separate document. Draft pull requests,
pending comments and deleted comments are excluded. The scan does not fetch
diffs, commits or attachments.

IDs include the workspace, repository slug, pull request number and, for comments,
the comment ID. Renaming or transferring a repository requires updating the
scope and changes document IDs. Each scan requests a comment list per included
pull request, except those that Bitbucket lists with a `comment_count` of 0.
The API must return numbered pages with `pagelen = 50` and a consistent
`size`. Missing pages, unexpected next links and ambiguous visibility fail the
scan. A previously indexed document can stay searchable until two complete
scans agree on the remaining IDs and the writer publishes the deletion.

The response limit is
16 MiB per request. A scan allows up to 10,000 requests including retries.
Each list page covers at most 50 entries. A scan makes one request per 50 pull
requests and at least one per included pull request with comments.

Bitbucket's own limit is lower: [1,000 requests per hour](https://support.atlassian.com/bitbucket-cloud/docs/api-request-limits/),
or up to 10,000 for an access token of a workspace with a Standard or Premium
plan and more than 100 paid users. A run that exceeds it fails, and the next one
starts from the first page. All scans with one token within an hour must fit.
Reconciliation makes two scans, permissions and members two each:

| Runs of a source, each every 15 minutes | Scans per hour with the primary token | Requests left per scan |
| --- | --- | --- |
| Content (the default) | 4 | 250 |
| Content, permissions and members | 20 | 50 |

With 15-minute intervals, a repository of 500 pull requests thus fits about
240 with comments for fixed readers, and about 40 with synchronized access.
Use longer intervals for more. A failed primary scan can delay revocations
until a complete scan succeeds.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token and add up to 64 profiles. Give each reader a unique, stable user ID
and a separate bearer token that acts as that reader. Verify the account
behind each token. A shared repository token can expose private content.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_BITBUCKET_ALICE" }
```

Link `usr:profile:bitbucket-docs:alice` to Alice in the directory.
Sync members and permissions and commit after changing a binding.

With profiles configured, permission and member runs scan the repository
twice as the primary account and each reader. Grants must agree across
passes. Each pull request and comment is checked separately. Its text
and metadata must match what the primary account sees and what the writer
indexed. A replacement needs fresh proof. Only readers with at least one
matching document appear in the member snapshot.

A missing personal token or failed personal scan, even on the last comments
page, excludes that reader from the whole source for that pass. A successful
permission sync can revoke access before content deletion. With no profiles,
it revokes all access. A primary read failure, duplicate credentials or
inconsistent grants stop the run and can leave earlier grants in effect.
