# Snowflake connector

> **In short**
>
> - **Reads** the columns you select from one Snowflake view. Each row is a document.
> - **Leaves out** every other column. It accepts no SQL of your own: the view decides which
>   rows and values it sees.
> - **Needs** an OAuth access token and a role that may only read the view.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Create a view with nothing but the data you want to index. Convert dates and other formatted
   values to text in the view.
2. Create a role with `USAGE` on the warehouse, the database and the schema, and `SELECT` on
   this view only.
3. Get an [OAuth access
   token](https://docs.snowflake.com/en/developer-guide/sql-api/authenticating) and put it
   into `FYRR_SNOWFLAKE_TOKEN` in the writer's environment.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "snowflake-guides"
type = "snowflake"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
api_endpoint = "https://example-org-account.snowflakecomputing.com"
access_token = { env = "FYRR_SNOWFLAKE_TOKEN" }
warehouse = "FYRR_WH"
role = "FYRR_READER"

[sources.scope]
database = "DOCS"
schema = "PUBLIC"
view = "GUIDES"
key = "ID"
columns = ["TITLE", "BODY"]
```

- **`key`** is a unique column that is never empty and never changes. Readers see it in the
  document's ID and link.
- **`columns`** holds 1 to 64 columns without the key. The first one is the title.
- **Names** of the warehouse, the roles, the database, the schema, the view and the
  columns have up to 63 capital ASCII letters, digits or underscores, and do not start
  with a digit.

The connector does not renew the token: replace it before it expires.

## Documents

Each row is one document with the ID `snowflake:<database>.<schema>.<view>:<key>`. The title is
the value of the first column, or the key when it is empty. Every other column that has a value
gives a line `name: value`.

| Field | Value |
| --- | --- |
| `source_type` | `snowflake-row` |
| `project` | `<database>.<schema>.<view>` |

A row has no web address, so its link is `urn:fyrr:<source>:<document>`. An empty view removes
every document of the source.

## Limits

- One scan reads up to 100,000 rows.
- A key that is empty or repeated, or a document ID over 512 bytes, fails the scan. Special
  characters in a key count for more, because the ID holds them percent-encoded.
- The query must finish within 25 seconds, so keep the view small.
- Every scan runs two queries, and with reader profiles two more for each person in each pass.
  They use warehouse credits.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal OAuth token for
the same Snowflake account, and a role:

```toml
[[sources.settings.profiles]]
user_id = "ALICE"
access_token = { env = "FYRR_SNOWFLAKE_ALICE_TOKEN" }
role = "GUIDES_READER"
```

`user_id` is exactly what `CURRENT_USER()` returns for the person. The connector checks
both the user and the role. [Connect](access.md#connect-accounts-to-people)
`usr:profile:snowflake-guides:ALICE` to Alice.

- A person finds a row only when they see the same values in all selected columns. A
  masked value hides the whole row from them.
- Choose roles for which your row and masking policies apply. Check the secondary roles of each
  person too.
- The user of the main token cannot also be one of the profiles. The run would fail.
