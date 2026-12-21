# Salesforce connector

Each source reads selected records and fields from one Salesforce object.
The connector uses [sObject Collections Retrieve](https://developer.salesforce.com/docs/platform/api-rest/guide/resources-composite-sobjects-collections-retrieve-post.html).
It accepts no SOQL and follows no links in the response.

## Setup

1. Give an integration user API access and read access to the selected
   records and fields. Obtain an OAuth access token for that user and set
   `FYRR_SALESFORCE_ACCESS_TOKEN` in the writer's environment. Rotate the
   token externally when it expires.
2. Set `settings.api_endpoint` to the HTTPS origin from the OAuth response's
   `instance_url`. It receives every bearer token and supplies the base
   URL for record links. Plain HTTP is allowed only on loopback for tests.
3. Choose `fixed` readers who may see every selected field of every selected
   record. Fixed grants ignore Salesforce sharing and field permissions.
   To revoke access in fyrr, update the readers, sync content and commit.
   Quarantined records can retain previous grants.

## Configuration

Install the `salesforce` extra as described in
[shared configuration](README.md#shared-configuration).

```toml
[[sources]]
id = "sales-accounts"
type = "salesforce"
permissions = "fixed"
readers = ["grp:sales"]

[sources.settings]
api_endpoint = "https://example.my.salesforce.com"
access_token = { env = "FYRR_SALESFORCE_ACCESS_TOKEN" }

[sources.scope]
object_name = "Account"
record_ids = ["001000000000001AAA", "001000000000002AAA"]
fields = ["Name", "Industry", "AnnualRevenue"]
```

Use the exact API names of the object and 1 to 64 distinct scalar fields.
Omit `Id`, which is always retrieved, and the reserved `attributes` key.
Supply 1 to 2,000 distinct [18-character record IDs](https://developer.salesforce.com/docs/platform/object-reference/guide/field-types.html)
from that object. Each scan retrieves the collection in one read-only POST.
The response limit is 16 MiB per collection. Reduce the selection if needed.

## Documents and deletions

Each `salesforce-record` has root ID `salesforce:<object_name>:<record_id>`
and uses the object API name as its project. The first field's name and
value form the title, falling back to the record ID for a blank or null
value. Remaining non-null fields appear in order. Text, numbers and booleans
are supported. The connector expects one result per ID in request order.
Nested values, unexpected or missing fields, a mismatched object or ID
and incomplete responses fail the scan before it emits any records.

Salesforce can return a null entry for an invalid or inaccessible record.
fyrr treats that entry as absent. Two complete scans must agree on the
visible IDs before deletion. Previously indexed records can remain readable
until a successful sync removes them.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
integration account. Give each reader their own OAuth access token obtained
through user authorization in the same organization. Request API and
OpenID access for the primary and personal tokens. All must support
`/services/oauth2/userinfo` and the selected sObject collection read.

Add up to 64 profiles. Use a distinct environment variable and token value
for each account. Set `user_id` to the reader's exact 18-character Salesforce
user ID. Link the corresponding principal, for example
`usr:profile:sales-accounts:005000000000001AAA`, only to that person.

```toml
[[sources.settings.profiles]]
user_id = "005000000000001AAA"
access_token = { env = "FYRR_SALESFORCE_ALICE_TOKEN" }
```

Never use a client credentials token with a Run As service account as
proof of a person's access. UserInfo identifies the effective account.
It cannot establish how the token was obtained or who owns the account.
Verify each binding and that personal API reads enforce record sharing
and field permissions before enabling sync.

With profiles configured, permission and member runs make two passes.
Each pass checks the primary identity and collection, then checks each
available reader. A reader must be active, match the configured user ID,
belong to the primary organization and differ from the primary user.
The connector reads the same records and fields with that reader's token.
A null record proves nothing for that ID. A grant requires matching text
and metadata in the personal, primary and indexed revisions. A replacement
needs a fresh grant. Only readers with a match appear as members.

A missing token, invalid identity or failed or incomplete personal read
excludes that reader for the entire pass. Both passes must agree on grants.
A successful permissions sync and commit can revoke access before content
deletion. Clearing all profiles revokes all grants on the next such commit.
A failed primary check, reused credentials or inconsistent grants can stop
the run and leave previous grants in effect. Monitor failed permission
runs and renew the primary token externally. An expired primary token
can delay revocations until a successful sync and commit. If the primary
account loses access and two complete reads return only null records,
the next content commit can remove the entire selection from the index.
