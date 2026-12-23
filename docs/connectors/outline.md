# Outline connector

Each source reads published documents in one Outline collection, including
nested documents. Each document becomes one searchable item.

## Setup

Use an account that can read the intended workspace collection. Find the collection's
full UUID with `collections.list`. In **Settings → API Keys**, create an
[API key](https://docs.getoutline.com/s/guide/doc/api-1rEIXDfLF6) scoped to
`documents.list` and `documents.users` for permission sync. The account must
also be allowed to list workspace users. Set the key in the writer's
environment as `FYRR_OUTLINE_API_KEY`.

Install the `outline` extra and set the
[identity encryption key](README.md#shared-configuration) for this example.

```toml
[[sources]]
id = "outline-handbook"
type = "outline"
permissions = "sync"

[sources.intervals]
permissions = "15m"
members = "15m"

[sources.settings]
api_endpoint = "https://app.getoutline.com"
api_key = { env = "FYRR_OUTLINE_API_KEY" }

[sources.scope]
collection_id = "11111111-1111-4111-8111-111111111111"
```

For self-hosted Outline, use the HTTPS origin without a path or trailing
slash. Supply the collection UUID in lowercase with hyphens.

Before enabling sync, check the collection and a restricted document with
the same API key. Confirm that `documents.list` includes the intended pages
and that `documents.users` lists only users who can read each page. The
connector relies on Outline to resolve inherited and group access.

## Readers and visibility

With `permissions = "sync"`, the connector asks
[`documents.users`](https://github.com/outline/outline/blob/v1.13.0/server/routes/api/documents/documents.ts)
for each eligible document. In Outline v1.13.0, workspace-wide access
excludes guests. A guest can still appear through direct or group
membership on the document or collection. Only users with a valid activity
timestamp, an explicit unsuspended state and no deletion timestamp receive
grants. Map trusted Outline identities to `usr:outline:<host>:<user-uuid>`
using the lowercase configured host including any explicit port.
The connector grants no groups or anonymous links directly.

New and changed documents start without readers. Each permissions or
members run scans twice. A document qualifies only when its current content
and metadata match the writer's revision. Two matching reads grant access
to that revision alone. A successful permissions sync and commit revoke
grants for absent documents, changed revisions and users missing from the
document's reader list. An incomplete read or inconsistent grants abort the
run. **Previous grants remain in effect on failure.** Monitor
[permission reads](../operations.md#alert-on-source-reads) and
[retire the source](../security.md#revocation) if access must stop sooner.

For a fixed audience set `permissions = "fixed"` and
`readers = ["grp:handbook"]` under `[[sources]]`. This requires only
`documents.list` access. **Every fixed reader can search every indexed
document**, including private documents. Removing a user's Outline access
does not revoke fixed grants in fyrr.

## Documents and limits

The connector calls [Outline's API](https://www.getoutline.com/developers)
with `POST /api/documents.list` in creation order, 25 documents per request.
It indexes the title and Markdown text directly from the listing. Empty
titles appear as `Untitled`. Metadata includes the document URL, update time
and collection UUID as `project`. The key `outline:document:{uuid}` survives
renames. Drafts, archived and deleted documents, templates, comments and
attachment contents are excluded.

The API must return Markdown in `text`, publication and deletion fields,
and an exact `pagination.total`. Documents created during the scan join
at the end and do not abort it. A short page before the end, a total that
shrinks or a document outside the requested collection or publication state
does. Two complete listings must both miss a document
before the connector deletes it. Each permission pass
can make up to 10,000 user-list requests including retries. More than 10,000
matching documents abort the pass before any user lists are requested.
Each document costs `max(1, ceil(users / 25))` requests before retries.
For example, 400 documents with 600 users each need 9,600 requests per
pass. An exhausted budget leaves previous grants in effect.
