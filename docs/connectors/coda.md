# Coda connector

One source reads visible canvas pages from one Coda document (Superhuman
Docs). Each page becomes a separate document in fyrr.

## Setup

Generate a [Coda API token](https://coda.io/developers/apis/v1#section/Authentication)
with read access to the document and store it in `FYRR_CODA_TOKEN`.
Use the [Doc ID Extractor](https://coda.io/developers/apis/v1#section/Using-the-API/Doc-IDs)
to get the document ID from its URL. Open the document in your workspace
and copy its URL. For example, `/d/Handbook_dAbCDeFGH/Guide_sP1` has the
document ID `AbCDeFGH`. The connector reads the document by ID without
listing other documents.

```toml
[[sources]]
id = "coda-handbook"
type = "coda"
permissions = "fixed"
readers = ["grp:docs"]

[sources.settings]
api_endpoint = "https://coda.io"
api_token = { env = "FYRR_CODA_TOKEN" }

[sources.scope]
doc_id = "AbCDeFGH"
```

The example shows the default API origin. A custom `api_endpoint`
receives all configured tokens. Use only a trusted HTTPS origin without a path.
Install the `coda` extra as described in [shared configuration](README.md#shared-configuration).

## Readers and visibility

**Every fixed reader can read every indexed page.** Choose readers
authorized for the entire document. Coda sharing changes do not update
individual grants in fyrr. The connector skips embedded and synced pages
and pages hidden directly or by a parent. Hiding a page does not
immediately remove it from search.

## Documents and limits

The connector [lists pages](https://coda.io/developers/apis/v1#operation/listPages)
and reads [plain text lines](https://coda.io/developers/apis/v1#operation/listPageContent)
with `GET`. It never starts an export or separately fetches tables, comments
or attachments. Each document includes the title, optional subtitle and
lines in API order. An empty page still has a title. The stable root ID is
`coda:{docId}:{pageId}`. Metadata includes the page link, the document ID
as `project` and the page update time when available.

Each request asks for the latest document version. After an edit, the
[API](https://coda.io/developers/apis/v1) can return HTTP 400 while its
snapshot catches up. Retry the sync after the update. Edits can still occur
between requests. A stale-version error, ambiguous visibility, missing
line text, mismatched API link or broken pagination fails the scan. Previously
indexed content can remain searchable after a failed scan. Deletion
requires two complete scans that both miss the page and a writer commit.

A scan allows up to 10,000 requests including retries, 100,000 pages per
document and 100,000 lines per page. The byte limit is
16 MiB per response and per page of line text.
The writer's document limit also applies to the combined title, subtitle
and lines. Each visible canvas needs at least one content request, so the
request budget allows fewer than 10,000 visible canvases per scan.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token and document ID. Add up to 64 profiles with unique, stable user IDs.
Use a separate environment variable and a distinct personal token for
each account.

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_token = { env = "FYRR_CODA_ALICE" }
```

Verify who owns the token before linking `usr:profile:coda-handbook:alice`
to Alice in the directory. A wrong binding can expose private pages.

With profiles configured, permission and member runs read the document
twice as the primary account and each available reader. Both passes must
agree on grants. A reader gets only visible pages whose text and metadata
match the primary view and the published revision. Only readers with at
least one match appear as members.

A missing personal token or a failed personal read excludes that reader
from the whole pass, including pages already read. An empty profile list
grants nobody access. A successful permission sync and commit can revoke
access before a content deletion. Shared tokens, a failed primary scan or
inconsistent grants can stop the run and leave previous grants in effect.
