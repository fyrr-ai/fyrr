# Airtable connector

Each source reads all records from one table. Only the fields listed in
`scope.fields` are requested and indexed. View filters and hidden columns
do not restrict the scan.

## Setup

1. Create a [personal access token](https://airtable.com/create/tokens)
   with `data.records:read` for the selected base. Set `FYRR_AIRTABLE_TOKEN`
   in the writer's environment.
2. Copy the [base, table and field IDs](https://support.airtable.com/articles/4688931572-finding-airtable-ids).
   The table URL contains the base and table IDs. Use **Copy field ID**
   in each column's menu. IDs keep the selection stable across renames.
3. For `fixed`, choose readers who may see the selected fields of **every row**.
   Removing a reader in Airtable does not revoke fixed access in fyrr.
   Update the readers, sync content and commit. Check for quarantined
   records that may retain previous grants. For per-reader checks, use
   [synchronized access](#synchronized-access).

## Configuration

Install the `airtable` extra as described in
[shared configuration](README.md#shared-configuration). The default
`settings.api_endpoint` is `https://api.airtable.com`. A replacement
origin receives all bearer tokens. Use HTTPS. Plain HTTP is allowed
only on loopback for tests.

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

## Documents and deletions

Select 1 to 64 unique field IDs. Each `airtable-record` document uses the
first field's label and value as its title, falling back to the record ID.
Remaining values appear under their configured labels in order. Airtable
omits empty cells, including unchecked boxes. Text, numbers, booleans and
lists of these values are supported. Object values, including attachments
and collaborator profiles, fail the scan. Linked records are not followed.

The root ID is `airtable:<base_id>:<table_id>:<record_id>`. Metadata links
to the record and uses the table ID as the project.

Each sync [lists records](https://airtable.com/developers/web/api/list-records)
in pages of 100. Account for other sources using the same
[base quota](https://support.airtable.com/articles/7735693959-managing-api-call-limits-in-airtable).
Unexpected fields, malformed records or broken pagination abort the scan.
Two complete scans must agree on the record IDs before deletion. Previously
indexed records can remain readable until a successful sync removes them.

If Airtable returns HTTP 429 without `Retry-After`, the connector waits
30 seconds before retrying the same page. Repeated rate limits can exhaust
the retry budget, including when a workspace reaches its monthly quota.

## Synchronized access

Keep the primary token and table settings. Set `permissions = "sync"`,
remove `readers` and configure [identity and intervals](README.md#shared-configuration).
Add up to 64 profiles with unique, stable IDs. Each reader needs their own
personal access token with `data.records:read` for the base. Use a distinct
environment variable and token for each account, including the primary.

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_AIRTABLE_ALICE" }
```

Link `usr:profile:inventory:alice` to Alice in the directory. The operator
must verify who owns the token. Never use a service account token to
represent someone with narrower access.

Each permissions or members run with profiles scans the table twice with
the primary token and twice per reader. Both passes must agree on grants.
A record qualifies only if its selected text and metadata match across
the reader, primary and published revisions. A denied or incomplete
profile scan excludes that reader from the whole table for that pass.
Only readers with a qualifying record appear as members. An empty profile
list revokes all grants on a successful permissions sync.

A failed primary scan, reused token or disagreement between passes aborts
the run. Previous grants may remain in effect. After changing a binding,
sync members and permissions and commit.
