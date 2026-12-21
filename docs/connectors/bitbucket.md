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
pull request. The API must return numbered pages with `pagelen = 50` and
a consistent `size`. Missing pages, unexpected next links and ambiguous
visibility fail the scan. A previously indexed document can stay searchable
until two complete scans agree on the remaining IDs and the writer publishes
the deletion.

The response limit is
16 MiB per request. A scan allows up to 10,000 requests including retries.
Each list page covers at most 50 entries. With no drafts, retries or
extra comment pages, 9,803 pull requests need 197 listing requests and
9,803 comment requests. One more pull request exceeds the budget. A
failed primary scan can delay revocations until a complete scan succeeds.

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
