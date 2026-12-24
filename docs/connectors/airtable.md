# Airtable connector

> **In short**
>
> - **Reads** the fields you select from every record of one table.
> - **Ignores** views: their filters and hidden columns do not limit what is read.
> - **Needs** a personal access token with `data.records:read`.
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

## Documents

Each record is one document with the ID `airtable:<base_id>:<table_id>:<record_id>`.
The title is the first field, such as `Product: Lamp`, or the record's ID when the field is
empty. The other fields follow as `label: value` lines, in your order. Empty cells are left
out, and so are unchecked boxes.

| Field | Value |
| --- | --- |
| `source_type` | `airtable-record` |
| `project` | The table ID |

Select only fields with text, numbers, checkboxes or lists of these. Attachments and
people fail the scan. Records linked from a field are not followed.

## Limits

- One request reads 100 records. All sources that use a base share [its
  quota](https://support.airtable.com/articles/7735693959-managing-api-call-limits-in-airtable).
- When Airtable refuses a request without saying how long to wait, the connector waits
  30 seconds before retrying the same page. Once a workspace has used up its monthly
  quota, the run fails.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal access token of
their own, with `data.records:read` for the base:

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_AIRTABLE_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:inventory:alice` to Alice.
