# Airtable connector

> **In short**
>
> - **Reads** every record in one table or across a base (multiple tables need v0.3.0).
> - **Ignores** view filters. A column hidden in a view is indexed too.
> - **Needs** `data.records:read` on each token. Only `tables` also needs `schema.bases:read`.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a [personal access token](https://airtable.com/create/tokens) with
   `data.records:read` for the base. Put it into `FYRR_AIRTABLE_TOKEN` in the writer's
   environment.
2. Copy the [IDs](https://support.airtable.com/articles/4688931572-finding-airtable-ids).
   The table's URL holds the base ID and the table ID. For a field, use **Copy field
   ID** in the column's menu. IDs stay the same when somebody renames a field.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "inventory"
type = "airtable"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
token = { env = "FYRR_AIRTABLE_TOKEN" }

[sources.scope]
base_id = "app00000000000001"
table_id = "tbl00000000000002"
fields = [
  { id = "fld00000000000001", label = "Product" },
  { id = "fld00000000000002", label = "Quantity" },
]
```

Select 1 to 64 fields. The `label` is the name that readers see in fyrr.

Select only fields with text, numbers, checkboxes or lists of these. Attachments and
people fail this scan. Records linked from a field are not followed.

## Read a whole base (needs v0.3.0)

To pick up new tables and fields on the next run, give each token
`schema.bases:read` and replace the entire `[sources.scope]` above.

```toml
[sources.scope]
base_id = "app00000000000001"
tables = ["*"]
exclude = ["tbl00000000000009"]
exclude_fields = ["fld00000000000007"]
```

You can list table IDs in `tables` instead of `"*"`. Both exclusions are optional.
Use `exclude` to skip tables and `exclude_fields` to skip columns across the base.
The indexer's token must see every table ID in `tables` and `exclude`. If an ID is
missing, the schema is empty or no tables remain selected, the run stops with
`airtable_table_missing`. Check the token's access and correct any stale IDs.
Review hidden columns before the first sync. Anyone in `readers` can see every
indexed field with fixed permissions.

Each walk reads the [base schema](https://airtable.com/developers/web/api/get-base-schema).
fyrr uses the field names and order from Airtable. It reads text, numbers (including `count`), dates,
choices, checkboxes, barcode text and simple formula or rollup results. It skips
attachments, people, linked records, buttons and unknown field types.

## Documents

Each record is one document with the ID `airtable:<base_id>:<table_id>:<record_id>`.
The title is the first field, such as `Product: Lamp`, or the record's ID when the field is
empty. The other fields follow as `label: value` lines, in your order. Empty cells are left
out, and so are unchecked boxes.

| Field | Value |
| --- | --- |
| `source_type` | `airtable-record` |
| `project` | The table ID |

A record keeps its ID when you switch to `tables`. Two complete walks must miss a
record before fyrr removes it. With `tables = ["*"]`, this includes a table that
disappears while others remain selected. You can also remove an ID from `tables`
or add an existing table to `exclude`. Keep at least one table selected.
If a table returns `403` on its first page, fyrr keeps its indexed records and
continues with the other tables. A later page failure stops the walk without
deleting anything.

## Limits

Each walk takes one request per 100 records, rounded up per table (at least one),
plus one schema request with `tables`. A content sync takes one walk, or two to
confirm deletions. Reconciliation always takes two.

For two tables of up to 100 records each with `tables = ["*"]` and fixed readers,
budget three calls per walk. With daily reconciliation and two walks per content
sync, these [intervals](../configuration.md#sources) fit a 31-day month.

| [Workspace plan](https://support.airtable.com/articles/7735693959-managing-api-call-limits-in-airtable) | Monthly calls available | `intervals.content` | Calls used |
| --- | ---: | --- | ---: |
| Free | 1,000 | `"6h"` | 930 |
| Team | 100,000 | `"5m"` | 53,754 |

Leave room for retries and other integrations in the workspace. With `sync`,
each permissions or members run adds two walks per account, including the indexer.
All accounts share five requests per second per base. On a rate limit without
a retry time, fyrr waits 30 seconds before retrying the same page.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal access token of
their own, with `data.records:read` for the base and `schema.bases:read` only with
`tables`. A reader can see fewer tables than the indexer and still search the
ones they can open. They get a record only when their token returns the same indexed
content. If it hides a populated field, the reader loses access to that record.

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_AIRTABLE_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:inventory:alice` to Alice.
