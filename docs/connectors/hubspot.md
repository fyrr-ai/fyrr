# HubSpot connector

Each source reads a selection of [deals](https://developers.hubspot.com/docs/api-reference/2026-03/crm/objects/deals/guide)
or [companies](https://developers.hubspot.com/docs/api-reference/2026-03/crm/objects/companies/guide)
from one HubSpot account. Only the properties you list become document text.
The connector skips associations, notes and property history.

## Setup

1. In **Development → Keys → Service keys**, create a
   [service key](https://developers.hubspot.com/docs/apps/developer-platform/build-apps/authentication/account-service-keys)
   with `crm.objects.deals.read` or `crm.objects.companies.read` for the
   selected object type. Set `FYRR_HUBSPOT_TOKEN` to the key in the writer's
   environment. Existing private app tokens with these scopes also work.
2. Copy the Record IDs from that account and the internal names of the
   properties to index. Use a separate source for each account. Record IDs
   can repeat across accounts.
3. Choose `fixed` readers who may see all selected properties of every
   selected record. Fixed grants ignore HubSpot access changes. Removing a user's
   HubSpot access does not revoke their access in fyrr. Update the readers,
   sync content and commit. Quarantined records can retain previous grants.

## Configuration

Install the `hubspot` extra as described in
[shared configuration](README.md#shared-configuration).
`settings.api_endpoint` defaults to `https://api.hubapi.com`. Only use a
trusted HTTPS origin as a replacement. It receives every bearer token.
Plain HTTP is allowed only on loopback for tests.

```toml
[[sources]]
id = "renewals"
type = "hubspot"
permissions = "fixed"
readers = ["grp:sales"]

[sources.settings]
access_token = { env = "FYRR_HUBSPOT_TOKEN" }

[sources.scope]
object_type = "deals"
record_ids = ["123", "456"]
properties = ["dealname", "dealstage", "amount"]
```

Set `object_type` to `deals` or `companies`. Select 1 to 100 unique positive
decimal IDs as strings (up to 20 digits, no leading zeros) and 1 to 64
unique property names using ASCII letters, digits and underscores.
For companies, use names such as `name` and `domain`.

## Documents and deletions

Each `hubspot-record` has root ID `hubspot:<object_type>:<record_id>`.
The first property's name and value form the title, falling back to the
record ID for a blank value. Other nonempty values follow in configured
order. The object type is the project. The source link opens the HubSpot
record when the response includes a matching HubSpot record URL. Otherwise
it identifies the record's API endpoint.

Each scan makes one [batch read](https://developers.hubspot.com/docs/api-reference/2026-03/crm/using-object-apis).
The response limit is 16 MiB per batch.
An unset property (`null`) is valid. Missing properties, incomplete batches,
errors, warnings and duplicate, unexpected or archived records fail the scan
before any document is emitted.

A missing ID can also mean lost access. If you delete, archive or merge a
record in HubSpot, remove its old ID from the selection. Previously indexed
records may remain readable until two complete scans confirm their absence
and the writer commits the deletion.

## Synchronized access

For `sync`, the primary account must be able to query the
[resource permissions API (beta)](https://developers.hubspot.com/docs/api-reference/2027-03-beta/account/settings/user-provisioning/public-permissions).
Use an OAuth or private app token with the matching CRM read scope. Verify
that the account supports the beta before enabling sync. The service key
in the fixed example is insufficient evidence of a user's access.

For each reader, use a [user-level app](https://developers.hubspot.com/changelog/fall-2026-spotlight)
with `isUserLevel: true` and an OAuth access token obtained by that reader
in the same account. Supply fresh access tokens to the writer before
expiry. Never use account-level tokens as reader credentials. The connector
cannot verify the token type, owner or account. Record-level `VIEW` alone
does not prove access to restricted properties. Verify that batch reads
under the reader token exclude inaccessible records and properties before
linking identities. If you cannot guarantee this, use `fixed` with readers
authorized for every selected property.

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Add up to 64
profiles with numeric HubSpot user IDs. Use distinct environment variables
and token values for every profile and the primary account.

```toml
[[sources.settings.profiles]]
user_id = "101"
access_token = { env = "FYRR_HUBSPOT_ALICE" }
```

Link `usr:profile:renewals:101` to Alice only after verifying that 101 is
her HubSpot user ID. After changing a binding, sync members and permissions
and commit.

With profiles configured, each permissions or members run makes two passes.
Each pass reads the selected batch as the primary account and each available
reader. A missing credential, denied request or incomplete reader batch
excludes that reader for the pass. For matching records, the primary account
also checks the HubSpot users with `VIEW` in batches of up to 20 records,
following each page of users. A grant requires both an explicit `VIEW` and
the same selected text and metadata in the primary, reader and published
revisions. Only readers with a qualifying record appear as members.

An unavailable or invalid permission listing discards the entire pass's
grants. Two agreeing empty passes revoke all grants on a successful
permissions commit, including when profiles are cleared. A failed primary
CRM read, reused credential or disagreement between passes aborts the run
and can leave previous grants in effect.
