# monday.com connector

One source reads active items on one board. Each document includes the
item name followed by nonempty text and long text values in configuration
order. It links to the item and keeps the root ID
`monday:board:<board_id>:item:<item_id>` across renames.

## Setup

Store the dedicated account's [API v2 token](https://developer.monday.com/api-reference/docs/authentication)
in `FYRR_MONDAY_TOKEN`. Give the account read access to the board, items
and selected columns. Use the numeric board ID from the URL and one to 32
unique [column IDs](https://developer.monday.com/api-reference/reference/columns).
Use internal IDs such as `notes` even if a column has a different display name.
See [shared configuration](README.md#shared-configuration) to install
the `monday` extra.

```toml
[[sources]]
id = "monday-plans"
type = "monday"
permissions = "fixed"
readers = ["grp:team"]

[sources.settings]
api_token = { env = "FYRR_MONDAY_TOKEN" }

[sources.scope]
board_id = 42
column_ids = ["notes"]
```

## Visibility and limits

**Every fixed reader can search every included item and selected column.**
Changes to monday.com board, item or column permissions do not update these
grants. Update the readers, sync content and commit when access changes.
Check for quarantined items that retain the last good revision.

The connector sends read-only GraphQL queries to `https://api.monday.com/v2`
using [API version](https://developer.monday.com/api-reference/docs/api-versioning)
`2026-10`. An override of `settings.api_endpoint` receives all configured
tokens. Use a trusted HTTPS origin. HTTP is allowed only on loopback for tests.

The connector reads [board items](https://developer.monday.com/api-reference/reference/items-page)
and follows [cursors](https://developer.monday.com/api-reference/reference/next-items-page).
It does not request updates, attachments, mirrored values or separate subitem
boards. Use boards where `items_count` matches the active items available
to the account. GraphQL errors even with HTTP 200, repeated cursors,
inconsistent counts, missing columns or unexpected column types stop the scan.
Previously indexed items may stay visible until two complete scans agree on
the remaining IDs and the writer commits the deletion.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token and board scope. Add up to 64 profiles with unique, stable user IDs.
Use a distinct personal token and environment variable for each account.

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_token = { env = "FYRR_MONDAY_ALICE" }
```

Verify who owns each token and explicitly link `usr:profile:monday-plans:alice`
to Alice in the directory. Binding a service token to a reader can expose
private items. After changing a binding, sync members and permissions and commit.

Permissions and members runs read the board twice as the primary account and
as each reader. The grants must agree across passes. An item requires the
same rendered text and metadata in the personal, primary and published
revisions. A missing personal token or failed personal scan, even on the last
page, excludes that reader from the whole board for that pass. Only readers
with a matching item appear in the member snapshot. An empty profile list
grants nobody access.

A primary read failure, conflicting grants or duplicate token values stop
the run. Previously published grants can remain in effect.
