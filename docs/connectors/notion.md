# Notion connector

> **In short**
>
> - Reads the pages and database rows beneath configured root pages through an
>   internal Notion integration.
> - Use `sync` to check what each personal access token can read, or
>   `fixed` to grant the same readers every document.

## Setup

1. Create an internal integration in the workspace with read content
   capabilities.
2. Share each root page with the integration; sharing a page shares its
   subtree.
3. Put the integration secret in an environment variable.

## Configuration

See [shared configuration](README.md#shared-configuration) for installing the
`notion` extra and `settings.api_endpoint`.

```toml
[[sources]]
id = "notion"
type = "notion"
permissions = "fixed"
readers = ["grp:staff"]

[sources.settings]
token = { env = "FYRR_NOTION_TOKEN" }

[sources.scope]
root_pages = ["11111111-2222-3333-4444-555555555555"]   # page IDs, dashes optional
```

## Checking each reader's access

Use a distinct [Notion personal access token](https://developers.notion.com/guides/connections-and-tokens/personal-access-tokens)
with read access for each reader. These tokens inherit the creator's current
access. Availability depends on the workspace plan, member type and policy.
An OAuth connection can keep access separately from its installer. Never
substitute a connection token for a personal token. The operator must verify
the token type when provisioning the secret.

With each personal token call [`GET /v1/users/me`](https://developers.notion.com/reference/get-self)
and take the ID in `bot.owner.user.id`. Configure the
[identity encryption key](README.md#shared-configuration) and map that
person explicitly to `usr:notion:<user_id>` using the lowercase dashed ID.
The writer makes no email-based links.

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
token = { env = "FYRR_NOTION_READER_TOKEN" }

[sources.scope]
root_pages = ["11111111-2222-3333-4444-555555555555"]
```

Repeat the profile table per reader. An empty list grants nobody access.
Maintenance removes the text of pages that no profile can read. To serve them
to a profile that you add later, sync permissions and members, commit, then run
`fyrr writer sync SOURCE --kind content --full` once.
With profiles, `api_endpoint` must use HTTPS except on loopback.
Each permissions or members run checks the profile owner and reads the
trees twice under the integration and each personal token. The reader
needs access to the root, path and full page or row. Its rendered text and
metadata must match the integration and the writer's revision. A hidden
author or changed synced block can prevent a match. If the rendered page
changes without an edit timestamp update, access can remain denied until
the page or its ancestor is edited and content and permissions sync again.
For N profiles, budget for 2 × (1 + N) tree scans per run. Running both
members and permissions doubles that work.

A missing page or root clears its grants on a successful permissions sync.
A failed personal scan or an owner mismatch excludes the profile. A failed
primary request or inconsistent grants abort publication and can
leave the previous grants in effect. After changing access, run content,
members and permissions and commit the results.

## Documents

Authors use `created_by.name` when present, otherwise null.

- A document is a page under a root (a sub-page at any block depth, a row
  of a database under a root, and the pages beneath those). [`root_id`](../architecture.md#terms) is
  the dashed page ID; `source_type` is `notion-page` or `notion-row`;
  `project` is the root page's title; `connector_map` holds the page, root
  and database IDs.
- A database inside a [wiki](https://www.notion.com/help/wikis-and-verified-pages)
  is read like one on a page: its rows are documents, and each needs its own
  way up to a root.
- A standalone page's title is the first line of its first section, above
  its blocks, so a word that occurs only in a title is searchable and the
  title is part of the first chunk's embedding. A page whose first line
  already is the title is not repeated, and the title counts toward
  `document_max_bytes`. A database row needs none: its `properties` section
  starts with the title property.
- Blocks render in document order with one section per heading. Rich text
  keeps light Markdown marks for lists, to-dos, quotes, code, equations and
  table rows; bookmarks and embeds give their URL; media and file blocks
  only their caption. A database row starts with a `properties` section
  (`Name: value` per non-empty typed property; relations are skipped). A page without text is not
  published.
- Content and reconcile first read every root: a root that answers 404 (not shared,
  deleted, wrong workspace) fails the run, so a wrong token never looks
  like an empty scope.
- Incremental syncs use Notion's search as a change hint with a one-hour
  overlap for index lag, reread each candidate by ID, and walk the subtree
  beneath a changed page in full. Notion stamps edits to the minute, so a
  page read within two minutes of its stamp is reread on the next run.
- Trashed pages are deleted when seen; pages that vanished, lost their
  sharing or left the roots are removed at the next complete listing,
  which is the full walk without text.

## Limits

- At most about three requests per second; 429, 409, 5xx and transport
  errors back off with jitter and `Retry-After` for six attempts, then the
  primary run fails with the cursor unmoved. A personal token failure excludes
  that reader. On the primary token, 401 and 403 fail the run except that a missing or unshared parent
  during an ancestry lookup places the page outside the configured roots.
- Responses stop at 16 MiB, lists at 10,000 pages of up to 100 entries, each tree run at
  100,000 visited entries, parent walks at 100 levels; reaching a bound
  fails the pass and never marks a listing complete.
- The full listing reads every block list, so a large workspace needs a
  matching `--timeout` for `fyrr writer sync --kind reconcile`.
- A page moved between branches during a walk can be missing from that
  listing and reappear on the next sync. Pages that Notion's search never
  reports arrive with `fyrr writer sync --full`. So do the unchanged rows of
  a database that was moved into a wiki, or with the next edit of the page that
  holds the wiki: the search covers pages only.
