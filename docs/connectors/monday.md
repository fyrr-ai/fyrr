# monday.com connector

> **In short**
>
> - **Reads** the active items of one board, with the text columns you select.
> - **Leaves out** updates, attachments, mirrored values and subitems.
> - **Needs** an API token of an account that can read the board and the columns.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Get the [API token](https://developer.monday.com/api-reference/docs/authentication) of
   an account that can read the board. Put it into `FYRR_MONDAY_TOKEN` in the writer's
   environment.
2. Copy the board ID from the board's URL.
3. Find the [column IDs](https://developer.monday.com/api-reference/reference/columns).
   The ID, such as `notes`, can differ from the name that monday.com shows.
4. Add the source, then [try it and publish it](README.md#add-a-source).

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

`column_ids` holds 1 to 32 columns of the types text and long text.

## Documents

Each item is one document with the ID `monday:board:<board_id>:item:<item_id>`. It holds
the item's name and the values of your columns, in your order. Empty values are left out.
The ID stays when the item is renamed.

| Field | Value |
| --- | --- |
| `source_type` | `monday-item` |
| `project` | The board ID |
| `updated_at` | When the item last changed |

## Limits

The account must be able to read every active item. If the number of items that monday.com
reports for the board does not match the number read, the scan fails.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs an API token of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_token = { env = "FYRR_MONDAY_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:monday-plans:alice` to Alice.
