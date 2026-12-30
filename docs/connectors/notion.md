# Notion connector

> **In short**
>
> - **Reads** selected pages or all pages shared with the integration (needs v0.3.0),
>   including the pages and database rows beneath them.
> - **With `root_pages = ["*"]`**, any workspace member can share a private page
>   with the integration. Everyone in `readers` can then see its contents in fyrr.
> - **Leaves out** files and media, except their captions, and relations between rows.
> - **Needs** the secret of an internal Notion integration.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

`fyrr writer check handbook` [checks the connection](../cli.md#check-a-source) and counts
roots after you add the source below (needs v0.3.0).
On v0.2.1, [run `fyrr writer sync handbook --dry-run`](../cli.md#sync-sources).
With `permissions = "sync"`, add `--kind content` to skip the permission proof
that requires an index. A dry run can read the entire source. Neither command
writes to the index.

1. In Notion, create an internal integration that may read content. Put its secret into
   `FYRR_NOTION_TOKEN` in the writer's environment.
2. Share each page you want to index with the integration. That shares everything
   beneath it too.
3. Copy each page link (needs v0.3.0) or its ID, the 32 hexadecimal characters
   at the end of the path before any `?` or `#`.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "handbook"
type = "notion"
permissions = "fixed"
readers = ["grp:staff"]

[sources.settings]
token = { env = "FYRR_NOTION_TOKEN" }

[sources.scope]
root_pages = ["11111111-2222-3333-4444-555555555555"]
```

`root_pages` takes IDs with or without dashes. You can also paste a page link
(needs v0.3.0), for example
`root_pages = ["https://app.notion.com/p/Handbook-11111111222233334444555555555555"]`.
Use the page's own link. A block link selects the whole page.

If a selected root is deleted or not shared with the integration, a content sync fails.
A page that you forgot to share never looks like an empty one. With `sync`, a
permissions run goes on without that page, and nobody reads the pages under it
any more.

### Read the whole workspace (needs v0.3.0)

Replace the scope above to follow new shares automatically.

```toml
[sources.scope]
root_pages = ["*"]
exclude = ["https://app.notion.com/p/HR-11111111222233334444555555555555"]
```

Use `"*"` alone with `permissions = "fixed"`. It does not support
`permissions = "sync"`. The optional `exclude` list takes page IDs or links
only with `"*"`. It skips each listed page and everything beneath it,
including database rows. Changing the list makes the next content sync walk
the roots again, even if the pages have no recent edits.

With any exclusions, the connector must be able to trace every page's parents
up to the workspace. It skips a shared subpage if an ancestor is inaccessible
or its parent type is unknown. The next complete listing removes any such
page already in the index.

Each run searches for shared pages and database sources. The highest page
or database the integration can open is the root. A top-level database counts
as one root. The connector queries its rows, including those absent from search.
The next content sync reads a newly shared root once it appears in search.
**A new root that Notion's search never lists is not found** unless search
finds one of its descendants. For a page, you can list its ID explicitly.

Search can also miss a page that fyrr already indexed. A complete listing
checks each missing page by ID and keeps it if it is still readable and in
scope. A failed search cannot authorize deletions.

## Documents

Each page and each database row is one document. Its ID is the Notion page ID with
dashes.

| Field | Value |
| --- | --- |
| `source_type` | `notion-page` or `notion-row` |
| `project` | The title of its root page or database |
| `author` | The name of the person who created it, if Notion gives it |
| `created_at`, `updated_at` | When it was created and last edited |

- **Text** keeps its order, with one section for each heading. Lists, to-dos, quotes,
  code, equations and tables keep light Markdown marks. A bookmark or an embed gives
  its address.
- **A database row** starts with its properties, one `Name: value` line for each. Rows
  of a database inside a [wiki](https://www.notion.com/help/wikis-and-verified-pages)
  are read too.
- **A page without any text** is not indexed.

## When changes arrive

- **Edits** arrive with the next content sync. Notion rounds the time of an edit to
  the minute, so a page edited in the last two minutes is read once more by the next
  run.
- **Pages in the trash** are removed as soon as the connector sees them.
- **Pages that were moved away or are no longer shared** are removed by the next
  complete listing, once a day by default.
- **Pages beneath a known root that Notion's search misses** arrive with
  `fyrr writer sync handbook --full`. So do the rows of a database that somebody moved
  into a wiki.

## Limits

- Plan for about 500 roots per source. The cursor holds the root IDs
  and progress through unfinished trees. If it overflows, split the roots
  across sources.
- At about three requests a second, reading 10,000 pages takes about two hours
  for one page request and one block request per page. Nested blocks, extra
  result pages and retries add time. Allow a longer `--timeout` for
  `fyrr writer sync --kind reconcile`.
- When [Notion stops a query at 10,000 rows](https://developers.notion.com/guides/data-apis/query-large-data-sources),
  the connector starts another query at the last row's creation time and skips
  repeated IDs. If it cannot advance past that time, the sync fails. An incomplete
  listing never authorizes deletions.
- A listing counts pages, rows and blocks separately for each root (needs v0.3.0)
  and fails above 100,000 in one tree. Pages may be 100 levels deep. Split a
  larger tree into several sources.
- A page that is moved during a listing can disappear and come back with the next sync.

## Synchronized access

Each person needs a [personal access
token](https://developers.notion.com/guides/connections-and-tokens/personal-access-tokens)
of their own. Whether they can create one depends on the workspace's plan and policy. The
token of an integration does not work here, because it does not follow what the person may
open.

1. Call [`GET /v1/users/me`](https://developers.notion.com/reference/get-self) with
   the person's token and copy `bot.owner.user.id`.
2. Use this source:

   ```toml
   [[sources]]
   id = "handbook"
   type = "notion"
   permissions = "sync"

   [sources.intervals]
   permissions = "15m"
   members = "15m"

   [sources.settings]
   token = { env = "FYRR_NOTION_TOKEN" }

   [[sources.settings.profiles]]
   user_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
   token = { env = "FYRR_NOTION_ALICE" }

   [sources.scope]
   root_pages = ["11111111-2222-3333-4444-555555555555"]
   ```

3. [Connect](access.md#connect-accounts-to-people) `usr:notion:<user_id>` to the person.

[`me` as author](../mcp-tools.md#find-your-own-documents-needs-v030) (needs v0.3.0)
uses the creator ID. Upgrading keeps existing page revisions and access proofs.
Older pages join the filter when their content is next published.

What to know before you rely on it:

- A person needs access to the selected page, to every page on the way down, and to the
  whole page itself. When part of it is hidden from them, such as its author or a synced
  block, they do not find the page.
- When a synced block changes, Notion does not mark the pages that show it as edited.
  Such a page can stay hidden until somebody edits it.
- **After you add a person**, pages that nobody could read before may be missing, because
  [maintenance removes their text](../operations.md#documents-without-readers). First
  publish the new rights, then bring back the text:

  ```sh
  fyrr writer sync handbook && fyrr writer commit
  fyrr writer sync handbook --kind content --full && fyrr writer commit
  ```

A Notion source may have up to 16,384 people, not 64 as most others.
