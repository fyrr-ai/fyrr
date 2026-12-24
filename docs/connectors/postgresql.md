# PostgreSQL connector

> **In short**
>
> - **Reads** the columns you select from one table or view. Each row is a document.
> - **Leaves out** every other column. It accepts no SQL of your own: use a view to
>   choose rows or to format values.
> - **Needs** a login role that may only read, over TLS.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a login role for fyrr. Grant it `CONNECT` on the database, `USAGE` on the
   schema, and `SELECT` on nothing but the key and the columns you select. Put its
   password into `FYRR_POSTGRESQL_PASSWORD` in the writer's environment.
2. Turn on TLS at the server, with a certificate for its host name. Put the CA
   certificate into `$HOME/.postgresql/root.crt` of the account that runs the writer.
   The connection is refused without
   [certificate verification](https://www.postgresql.org/docs/current/libpq-ssl.html),
   even on the same machine.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "postgres-handbook"
type = "postgresql"
permissions = "fixed"
readers = ["grp:staff"]

[sources.settings]
host = "db.example.com"
port = 5432
database = "work"
username = "fyrr_reader"
password = { env = "FYRR_POSTGRESQL_PASSWORD" }

[sources.scope]
schema = "docs"
table = "articles"
key = "id"
columns = ["title", "body"]
```

- **`table`** is a table or a view.
- **`key`** is a unique column that is never empty and never changes, usually the
  primary key. Readers see it in the document's ID.
- **`columns`** holds 1 to 64 columns without the key. The first one is the title.
- **Names** of the schema, the table and the columns have up to 63 ASCII letters, digits or
  underscores, and do not start with a digit. Upper and lower case matter.

The connector uses a password over TLS. The server must ask for it with `scram-sha-256` or
`password`: a login with `md5` fails. The connector does not use client certificates, and it
ignores `PGSSLROOTCERT`.

## Documents

Each row is one document with the ID `postgresql:<schema>.<table>:<key>`. The title is the
value of the first column, or the key when it is empty. Every other column that has a value
gives a line `name: value`. Times are in UTC.

| Field | Value |
| --- | --- |
| `source_type` | `postgresql-row` |
| `project` | `<schema>.<table>` |

A row has no web address, so its link is `urn:fyrr:<source>:<document>`. A row with a new
key is a new document.

## Limits

- One scan reads up to 100,000 rows and may take at most 60 seconds.
- A row over 16 MiB, a key that is empty or repeated, or a document ID over 512 bytes fails
  the scan. Special characters in a key count for more, because the ID holds them
  percent-encoded.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a login role of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
username = "alice_reader"
password = { env = "FYRR_POSTGRESQL_ALICE_PASSWORD" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:postgres-handbook:alice` to
Alice.

- A person finds a row only when they see the same values in all selected columns. A masked
  value hides the whole row from them, and a column they may not read hides all rows.
- **Try the query under each role first.** Superusers, owners of the table, roles with
  `BYPASSRLS` and views that run with their owner's rights are not bound by row policies.
