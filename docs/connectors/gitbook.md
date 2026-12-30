# GitBook connector

> **In short**
>
> - **Reads** current pages in one space or across an organization (needs v0.3.0).
> - **Leaves out** change requests, drafts, comments and attachments.
> - **Needs** a personal access token. With `fixed`, every reader sees all selected pages, including private ones.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a [personal access
   token](https://gitbook.com/docs/developers/gitbook-api/authentication) for an account
   that can read the space. Put it into `FYRR_GITBOOK_TOKEN` in the writer's environment.
2. Choose **Copy space ID** in the space's menu.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "gitbook-handbook"
type = "gitbook"
permissions = "fixed"
readers = ["grp:docs"]

[sources.settings]
access_token = { env = "FYRR_GITBOOK_TOKEN" }

[sources.scope]
space_id = "abc123"
```

**Readers also get pages that the site hides.** Pages hidden from the navigation or from
search, and content shown only to some visitors, are indexed like any other.

## Read an organization (needs v0.3.0)

Use a non-admin account. An administrator's token also opens spaces set to **No access**.
Give the account access only to spaces you want to index.

Replace the whole `[sources.scope]` table above. In a GitBook app URL of the form
`https://app.gitbook.com/o/ORG/s/SPACE/`, use the ID after `/o/` for the organization
and the ID after `/s/` for a space.

```toml
[sources.scope]
organization_id = "ORG"
spaces = ["*"]
exclude = ["sp_hr"]
```

`["*"]` picks up new spaces on the next run. For a fixed list use
`spaces = ["sp_1", "sp_2"]`. Both forms omit style-guide spaces and any ID in
the optional `exclude` list. Keep `space_id` on its own to read just one space.

The main account must be able to list every ID in `spaces` and `exclude`. If an
ID is missing or no spaces remain after filtering, the run stops before reading
pages. Check the IDs and the account's access. Reader profiles can see fewer spaces.

Each content run lists the organization again. It skips the tree and pages of an
unchanged space when the saved revision and indexed pages still match. A new or
changed space gets a full read. The cursor holds up to 494 space revisions.
fyrr rereads any that do not fit. A full rescan reads every selected space.

If a space or page returns 403, 404 or 500, fyrr keeps the indexed pages of that
space, reports it as unread and continues with the others. Two complete walks
must both miss a page or space before fyrr removes it.

## Documents

Each page is one document with the ID `gitbook:<space-id>:<page-id>`. It holds the title, the
description and the Markdown of the page. References in the Markdown stay as they are written.

| Field | Value |
| --- | --- |
| `source_type` | `gitbook-page` |
| `project` | The space ID |
| `updated_at` | When the page last changed, if GitBook says so |

Each space is read at one revision. Groups only organize pages and are no documents.

## Requests and time

A first content walk makes one request per 1,000 spaces listed, one per selected
space for its tree and one per document page. With `space_id`, two requests plus
one per page leave room for 9,998 pages under the [10,000-request limit](README.md#what-every-connector-does).

For **10,000 pages** in 100 spaces of 100 pages each, 10,101 requests exceed that
limit. Split the spaces into five sources of 20 explicit IDs each. The first
read takes 5 × 2,021 = 10,105 requests, about 2 hours and 1 minute at
[GitBook's rate of 5,000 requests per hour](https://gitbook.com/docs/developers/gitbook-api/rate-limiting).
That is the request time at a steady rate, excluding retries, embedding and commit.
With no changes, the next content run takes five requests in total.

Reconciliation walks twice and keeps its own cursor. The first reconciliation
takes 4,042 requests per source. Schedule it in a separate hourly quota window
from the first content run. With `sync`, permissions and members each make two
fresh walks for the main account and each reader profile. Include these reads
when sizing a source.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal access token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GITBOOK_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:gitbook-handbook:alice` to Alice.
A profile that cannot read one space can still search the others it can read.
GitBook's API can also show her pages that the site hides from visitors.
