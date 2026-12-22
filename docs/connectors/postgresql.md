# PostgreSQL connector

Each source streams one table or view from a trusted PostgreSQL server.
It reads a row key and an explicit list of columns in one read-only
`SELECT`. Use a view to select rows or format values. The connector
does not accept SQL or a connection string.

## Setup

1. Install the `postgresql` extra as described in
   [shared configuration](README.md#shared-configuration).
2. Give a dedicated login role `CONNECT` on the database, `USAGE` on
   the schema and `SELECT` only on the key and selected columns. Review
   which rows the role can see through the table or view. Set
   `FYRR_POSTGRESQL_PASSWORD` in the writer's environment.
3. Configure [libpq certificate verification](https://www.postgresql.org/docs/current/libpq-ssl.html)
   on the writer. PostgreSQL must present a certificate trusted by libpq
   that matches the host name or IP address, even on loopback. Install
   the trusted CA certificates in `$HOME/.postgresql/root.crt` for the
   writer account. The writer does not pass `PGSSLROOTCERT` from its
   environment to the connector. Use SCRAM-SHA-256 or password
   authentication over TLS. The connector disables client certificates and
   refuses passwordless logins.
4. Choose `fixed` readers who may see all selected data, including row
   keys. PostgreSQL grants and row-level policies apply to the connector
   role. They do not update fixed grants.

## Configuration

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

The port defaults to 5432. Use exact, case-sensitive identifiers of up to
63 ASCII letters, digits or underscores, starting with a letter or
underscore. Choose a unique, stable, non-null key, typically a primary key.
List 1 to 64 distinct columns excluding the key. Database and login names
allow up to 63 ASCII letters, digits, underscores, dots, hyphens and
`@` signs, starting with a letter, digit or underscore.

## Documents and deletions

Each `postgresql-row` has the root ID
`postgresql:<schema>.<table>:<percent-encoded-key>`. The source URI
is a URN including the source ID and root ID. A changed key creates a new
identity. PostgreSQL casts each selected value to text, using UTC for
timestamps with time zones. The first value is the title, with the key as
fallback. Remaining non-null values appear in column order with labels.

Each scan allows 60 seconds for the
statement and 100,000 rows. A projected text array larger than 16 MiB,
an empty, blank, null or duplicate key, or a root ID exceeding 512 bytes
fails the scan. Normal document size limits still apply. Use a narrower
view if these limits are exceeded. Losing access to the relation fails
the scan. Rows hidden by a policy or view filter can be removed after two
complete scans without them. Previously published data remains readable until changes
are committed.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the service
account. Add up to 64 reader profiles with distinct, stable IDs. Give each
account its own login, environment variable and password.

```toml
[[sources.settings.profiles]]
user_id = "alice"
username = "alice_reader"
password = { env = "FYRR_POSTGRESQL_ALICE_PASSWORD" }
```

Verify who owns the login before linking `usr:profile:postgres-handbook:alice`
to Alice in the directory. Test the projection under each role. Superusers,
table owners, roles with `BYPASSRLS` and views running with owner rights
can bypass row policies.

With profiles configured, permission and member runs read the projection
twice as the service account and each available reader. Each query has
its own snapshot. Both passes must agree on grants. A reader gets only
rows whose indexed text and metadata match both the service account's
view and the stored revision. Masking a body field can hide the entire
row. Losing access to a selected column can fail the entire reader query.
Only readers with a matching row appear as members.

A missing password or failed personal query excludes that reader from
the pass, including rows returned before an error. Empty profiles grant
nothing. A successful permission sync and commit can revoke access before
content deletion. Changed content needs fresh proof. A failed service
query, reused passwords or inconsistent grants can stop a run and leave
previous grants in effect.
