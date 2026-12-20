# Confluence Cloud connector

> **In short**
>
> - Reads current pages, including nested pages, in selected spaces.
> - Choose per-page permission checks or a single fixed audience.

## Setup

Use a dedicated service account. In `fixed` mode, grant it access only to
pages the whole reader group may see. In this mode, fyrr does not copy
Confluence space or page restrictions. Removing a reader's Confluence access
does not revoke their access in fyrr. Use separate sources and credentials
for different audiences.

1. Create a [scoped service-account API token](https://support.atlassian.com/user-management/docs/manage-api-tokens-for-service-accounts/)
   with `read:page:confluence`. Store it in the writer's environment.
2. Get the site's `cloudId` from `https://<site>.atlassian.net/_edge/tenant_info`.
   Use the canonical site origin without `/wiki` or a trailing slash.
3. Choose 1–256 distinct positive numeric space IDs. Use the `spaceId` from
   a [Confluence v2 page](https://developer.atlassian.com/cloud/confluence/rest/v2/api-group-page/)
   in each space. Space keys and page IDs are different identifiers.

## Configuration

See [shared configuration](README.md#shared-configuration) for installing
the `confluence` extra and for `settings.api_endpoint`. The default gateway
is `https://api.atlassian.com`. An override receives the bearer token.
Use HTTPS. Plain HTTP is allowed only on loopback for tests.

```toml
[[sources]]
id = "engineering-wiki"
type = "confluence"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
site_url = "https://acme.atlassian.net"
cloud_id = "11111111-1111-4111-8111-111111111111"
api_token = { env = "FYRR_CONFLUENCE_TOKEN" }

[sources.scope]
spaces = [12345, 67890]
```

## Documents and limits

Each page becomes one `confluence-page` document. Its root ID is
`confluence:<cloud-id>:page:<page-id>`, stable across renames and moves
between selected spaces. The space ID becomes `project` and the current
version's creation time becomes `updated_at`. The title precedes the plain
text rendered from Atlassian Document Format. Media, attachments, comments,
blog posts and page history are excluded. The connector does not expand
macros or fetch linked content.

Each scan reads up to 25 pages per request and checks the site, space and
page status. A `Link` header with `rel="base"` identifies the site even on
the final page. It must match the configured site with its `/wiki` path.
Only the [pagination cursor](https://developer.atlassian.com/cloud/confluence/rest/v2/intro/)
is reused from a next link. Conflicting cursors or an unreadable space
abort the scan. A missing or malformed document body also aborts the
scan. Two complete scans must agree on the page IDs before
fyrr deletes a page that disappeared, was archived or became invisible
to the service account.

## Page permissions

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). List up to 64
distinct Atlassian account IDs under `[sources.scope]`, for example
`account_ids = ["account-id"]`. An empty list revokes all grants on the
next successful permissions sync and commit.

The service account needs `read:content.permission:confluence` and
Confluence Administrator permission to check other users. Each permissions
or members run scans twice and requests an effective
[read permission check](https://developer.atlassian.com/cloud/confluence/rest/v1/api-group-content-permissions/)
per eligible page and account on each pass. Only pages matching the
writer's revision count. With at least one account, the maximum number
of eligible pages is 10,000 divided by the number of accounts, rounded
down. For example, 64 accounts allow 156 pages per pass. Leave room for
retries, which also count against the 10,000 requests.

If the minimum number of checks exceeds the limit, the connector fails
before sending any permission checks. The SDK raises `PermissionCheckLimit`.
The CLI reports `provider_failure`, which can also indicate other errors.
Check the page and account counts, then reduce the account list or split
the spaces into disjoint sources if necessary.
A failed request, malformed decision or disagreement between grant sets
also aborts the run. **Published grants do not expire on failure.**
[Monitor the age of permission reads](../operations.md#alert-on-source-reads)
and [retire the source](../security.md#revocation) if access must stop
before a successful permissions sync and commit.

Both passes must allow access to the indexed revision. A new or changed
page starts with no readers. A successful scan removes access to stale
revisions. Only accounts with at least one matching page appear in the
member snapshot. Link each `usr:atlassian.net:<cloud-id>:<account-id>`
to a canonical user in a [directory snapshot](../identity.md).
