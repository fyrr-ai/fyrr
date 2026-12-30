# Salesforce connector

> **In short**
>
> - **Reads** selected fields of every matching record the integration user can open
>   in the objects you name (needs v0.3.0), or a list of IDs from one object.
> - **With `fixed`**, everyone in `readers` sees all selected data, including private records.
> - **Leaves out** files, child objects and related records.
> - **Needs** an integration user with a pasted access token or an
>   [OAuth app](#renew-the-content-token) (needs v0.3.0).
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create an integration user that may use the API and read the records and fields. Get an
   OAuth access token for it and put it into `FYRR_SALESFORCE_ACCESS_TOKEN` in the writer's
   environment.
2. Copy `instance_url` from the OAuth response into `api_endpoint`.
3. Choose the objects and fields by API name, then [try the source and publish it](README.md#add-a-source).
   The example reads all accounts and open cases.

```toml
[[sources]]
id = "sales-accounts"
type = "salesforce"
permissions = "fixed"
readers = ["grp:sales"]

[sources.settings]
api_endpoint = "https://example.my.salesforce.com"
access_token = { env = "FYRR_SALESFORCE_ACCESS_TOKEN" }

[[sources.scope.objects]]
object_name = "Account"
fields = ["Name", "Industry", "AnnualRevenue"]

[[sources.scope.objects]]
object_name = "Case"
fields = ["Subject", "Description", "Status"]
where = "IsClosed = false"
```

List each object once. Select 1 to 64 text, number or yes/no fields. Leave out
`Id` and `attributes`. The first field supplies the title. The connector builds
a [SOQL query](https://developer.salesforce.com/docs/platform/api-rest/guide/resources-query.html)
for each object. Omit `where` to read every visible record, or supply a single
filter without the `WHERE` keyword. Keep it on one line. Subqueries, comments,
semicolons and clauses such as `LIMIT` and `FOR UPDATE` are rejected.

[Replace a pasted token](#replace-a-pasted-token) before it expires.

## Select records by ID

To read 1 to 2,000 records of one object, replace **all** the
`[[sources.scope.objects]]` tables with this scope. Existing sources keep their
document IDs, revisions and single collection request per walk.

```toml
[sources.scope]
object_name = "Account"
record_ids = ["001000000000001AAA", "001000000000002AAA"]
fields = ["Name", "Industry", "AnnualRevenue"]
```

Use the [18-character IDs](https://developer.salesforce.com/docs/platform/object-reference/guide/field-types.html).

## Renew the content token

**Needs v0.3.0.** The writer can use the integration account throughout a long scan
without storing a new token. We tested this flow only against a simulated service.

1. In Salesforce Setup, create an External Client App or open an existing Connected App.
   Enable OAuth and the [client credentials flow](https://help.salesforce.com/s/articleView?id=xcloud.remoteaccess_oauth_client_credentials_flow.htm&language=en_US&type=5).
   Add the `api` scope and, for synchronized access, `openid`. In the app's policies,
   enable the flow and set **Run As** to the integration user.
2. Set `api_endpoint` to the HTTPS origin from **Setup → My Domain**, such as
   `https://example.my.salesforce.com` or `https://example--dev.sandbox.my.salesforce.com`.
   Use no port or path. The writer ignores `instance_url` and follows no redirects.
3. Put the consumer secret in `FYRR_SALESFORCE_SECRET` on the writer. Replace the
   `access_token` line with this block, using the consumer key as `client_id`.

```toml
[sources.settings.app]
client_id = "your-consumer-key"
client_secret = { env = "FYRR_SALESFORCE_SECRET" }
```

The writer renews the token in memory before expiry when Salesforce supplies
`expires_in`. With or without a lifetime, it renews and retries once on HTTP 401.
If `fyrr writer status --sources` shows `salesforce_token_refused`, check My Domain,
the app credentials and Run As user, or replace the pasted token. Published records
stay in place. For HTTP 403, see [Limits](#limits).

## Documents

Each record is one document with the ID `salesforce:<object>:<record-id>`. The title is the
first field, such as `Name: Acme`, or the record's ID when the field is empty. Every other
field with a value gives a line.

| Field | Value |
| --- | --- |
| `source_type` | `salesforce-record` |
| `project` | The API name of the object |

Every run reads the selection again. A new matching record appears on the next
content sync and commit. Two complete walks must miss a record before the writer
deletes it. A record can disappear because it was deleted, no longer matches
the filter or is no longer visible to the integration user.

An ordinary HTTP 403 on the first query for an object keeps its indexed documents
and reports the object as `forbidden`. Other objects continue, including deletions.
With `sync`, a denial for the integration user closes access to that object for
everyone. A failed next page stops the run before any deletions.

## Limits

Salesforce returns up to 2,000 records per page, sometimes fewer. The connector
follows [next pages](https://developer.salesforce.com/docs/platform/api-rest/guide/resources-query-more-results.html)
only under `/services/data/` on the configured origin. Each page costs one request
and its answer may have 16 MiB. Select fewer fields if it is larger.

A walk over 100,000 documents fails with `document_limit`. A run over 10,000
requests fails with `request_limit`. Split a large object across sources with
different IDs and non-overlapping filters, for example
`where = "CreatedDate < 2026-01-01T00:00:00Z"` and
`where = "CreatedDate >= 2026-01-01T00:00:00Z"`.

Salesforce shares its [24-hour API allowance](https://developer.salesforce.com/docs/platform/salesforce-app-limits-cheatsheet/guide/salesforce-app-limits-platform-api.html)
across the organization. HTTP 403 with `REQUEST_LIMIT_EXCEEDED` stops the run
with `salesforce_daily_rate_limited`. Check the organization's API usage before
retrying. A limit failure deletes no records and publishes no access changes.

## Synchronized access

First [set up `sync`](access.md#set-it-up). The app renews only the content token.
Each reader needs a separate personal OAuth token from the same organization.
A refused personal token excludes that reader. Each permissions or members run
reads the selection twice with the integration token and each reader's own token.
A reader must see the same record and selected field values as the indexed
revision. A different value hides the whole document.

If Salesforce refuses a reader's identity check (HTTP 401, 403 or 404) or
returns 401 on an initial object request, only that reader loses access.
On the first request for an object, HTTP 403 or 404 or a 400 with
`INVALID_FIELD` or `INVALID_TYPE` hides just that object from the reader.
Quota errors, service failures and failed continuations stop the run and
leave published rights in place.

In a live test organization we verified two filtered objects, revocation and
restoration of one private record, and continued access to the other object.
Pagination, field differences, HTTP 403 and quota failures were tested against
a simulated service.

```toml
[[sources.settings.profiles]]
user_id = "005000000000001AAA"
access_token = { env = "FYRR_SALESFORCE_ALICE_TOKEN" }
```

1. `user_id` is the person's 18-character Salesforce user ID. The connector checks it.
2. Request the scopes for the API and for OpenID, for every token of the source, also for the
   main one. The connector asks `/services/oauth2/userinfo` whose token it is.
3. [Connect](access.md#connect-accounts-to-people)
   `usr:profile:sales-accounts:005000000000001AAA` to the person.

A client credentials token that runs as a service account proves nothing about a person. Do
not use one in a profile. Check for each person that the API applies the sharing rules and
field permissions you expect.

## Replace a pasted token

Keep the source's environment references. With the [namespace and encryption
key](../cli.md#store-a-credential) ready, map each pasted token to a stored name.
Omit the first line under `[writer.credentials]` when you use `app`.

```toml
[writer.credentials]
FYRR_SALESFORCE_ACCESS_TOKEN = "sales-content"
FYRR_SALESFORCE_ALICE_TOKEN = "sales-alice"
```

Put each new token in its variable and run the matching command before expiry.
Repeat with the same name to replace it for the next sync.

```sh
fyrr writer credential --name sales-content --from-env FYRR_SALESFORCE_ACCESS_TOKEN
fyrr writer credential --name sales-alice --from-env FYRR_SALESFORCE_ALICE_TOKEN
```
