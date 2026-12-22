# GitBook connector

Each source reads one GitBook space at its active revision. This can
include private content. The connector never lists change requests or
fetches their drafts.

## Setup

Create a [personal access token](https://gitbook.com/docs/developers/gitbook-api/authentication)
for an account with read access to the space. Store it in
`FYRR_GITBOOK_TOKEN`. Use **Copy space ID** in the space menu to get
the [space ID](https://gitbook.com/docs/developers/gitbook-api/concepts).

```toml
[[sources]]
id = "gitbook-handbook"
type = "gitbook"
permissions = "fixed"
readers = ["grp:docs"]

[sources.settings]
api_endpoint = "https://api.gitbook.com"
access_token = { env = "FYRR_GITBOOK_TOKEN" }

[sources.scope]
space_id = "abc123"
```

The example shows the default API origin. A custom `api_endpoint`
receives every account's token. Use only a trusted HTTPS origin without
a path or trailing slash. Install the `gitbook` extra as described in
[shared configuration](README.md#shared-configuration).

## Readers and visibility

**Every fixed reader can read every indexed page.** Choose readers
authorized for all content the account can see, including hidden pages
and content with visitor conditions. GitBook membership, navigation
visibility and search exclusions do not restrict access in fyrr.

## Documents and limits

The connector reads the space ID and active revision from
`GET /v1/spaces/{spaceId}`. It uses that revision for the entire
[page tree and each page](https://gitbook.com/docs/developers/gitbook-api/api-reference/spaces/space-content).
Groups organize pages. Links, comments and attachments are not fetched.
Each document page contributes its title, optional description and
Markdown. The connector requests `dereferenced=false` to keep references
literal. The root ID is `gitbook:{spaceId}:{pageId}`. Metadata includes
the GitBook app URL, the space ID as `project` and the page update time
when available.

Missing Markdown, an incomplete tree, an unsupported page type or a
mismatched detail response fails the scan. Empty Markdown is valid.
A failed scan can leave older pages searchable. Deletion requires two
complete scans that both miss the page and a writer commit.

Each pass makes one space request, one tree request and one request for
each document page per account. The response limit is
16 MiB per request. A scan allows up to 10,000 requests including retries.

Without retries, that leaves room for at most 9,998 document pages per account.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token. Add up to 64 profiles with unique, stable user IDs. Use a separate
environment variable and a distinct personal token for each account.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GITBOOK_ALICE" }
```

Verify that Alice owns the token before linking
`usr:profile:gitbook-handbook:alice` to her in the directory. An incorrect
binding can expose private pages. API access can include pages hidden
from site visitors.

With profiles configured, permission and member runs read the space twice
as the primary account and each available reader. The grants must agree
across both passes. A reader gets only pages whose extracted text and
metadata match both the primary view and the version published in fyrr.
New or changed pages require fresh proof. Only readers with at least one
matching page appear as members.

A complete tree with fewer pages proves access to that subset. A missing
personal token or a failed personal read excludes the reader from the
whole pass. An empty profile list grants nobody access. A successful
permission sync and commit can revoke access before content deletion.
A failed primary read, reused credentials or inconsistent grants can stop
the run and leave previous grants in effect.
