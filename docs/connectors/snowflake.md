# Snowflake connector

One source reads selected columns from one Snowflake view with the
[SQL API](https://docs.snowflake.com/en/developer-guide/sql-api/submitting-requests).
The connector generates two read-only statements. It checks the view in
[INFORMATION_SCHEMA.VIEWS](https://docs.snowflake.com/en/sql-reference/info-schema/views)
and reads the requested projection from that view. It accepts no SQL
expressions, filters or user-supplied queries.

**Every fixed reader can search every selected row.** Create a dedicated
view containing only approved data. Use a dedicated role with USAGE on
the warehouse, database and schema, and SELECT on just that view. Keep the
key stable, unique, non-null and safe to expose in document IDs and links.
Snowflake policies apply to the account and role making the query.
Changes to individual reader grants in Snowflake do not update fixed
access in fyrr.

## Setup

Set `FYRR_SNOWFLAKE_TOKEN` to an
[OAuth access token](https://docs.snowflake.com/en/developer-guide/sql-api/authenticating)
on the writer and renew it externally. Set `api_endpoint` to the trusted
account HTTPS origin without a path. This origin receives the token.

Use uppercase names of up to 63 ASCII letters, digits or underscores,
starting with a letter or underscore. Select 1–64 unique columns excluding
the key. The first is the title, falling back to the key when blank. Cast
dates and other formatted values to display text in the view. For setup
and intervals see [shared configuration](README.md#shared-configuration).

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

## Documents and deletions

Each `snowflake-row` has the root `snowflake:<database>.<schema>.<view>:<encoded-key>`
and a source URN. Each non-null column after the title contributes a
line with the column name and value.

Each scan runs queries that can consume warehouse credits. Use a small
view that supports synchronous responses within 25 seconds. The connector
checks the returned column order and counts every
[result partition](https://docs.snowflake.com/en/developer-guide/sql-api/handling-responses).
The response limit is 16 MiB per request. A scan allows up to 10,000 requests including retries.
Async responses, truncated results, duplicate keys and views over 100,000
rows fail the scan. Two complete scans must agree on the remaining keys
before deletion. An empty view can remove every indexed row on commit.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
integration account. Add up to 64 personal OAuth profiles for the same
account origin and warehouse. Use a distinct environment variable and token
per user. Set `user_id` to the exact name returned by `CURRENT_USER()`.
Bind the corresponding principal, for example
`usr:profile:snowflake-guides:ALICE`, only to that person.

```toml
[[sources.settings.profiles]]
user_id = "ALICE"
access_token = { env = "FYRR_SNOWFLAKE_ALICE_TOKEN" }
role = "GUIDES_READER"
```

Choose roles that enforce the intended row and masking policies. Check
secondary role grants as well. The view query checks the active role and
user. The primary user cannot be a reader profile. Each personal read
repeats the projection with that user's token and role. A row is granted
only when its rendered content and metadata match the primary and indexed
revision. Changed content needs fresh proof. Only readers with matching
rows appear as members.

Permission and member scans make two passes, each of which can run two
queries per account plus partition requests. A missing token, wrong user
or role, denied query or incomplete personal read excludes that reader
for the whole pass. Both passes must agree on grants. A successful
permission sync and commit can revoke access before content deletion.
Removing all profiles revokes all grants on the next such commit.
A failed primary read, reused credential or unstable grant set can stop
publication and leave previous grants in effect. Monitor failures and
renew tokens externally.
