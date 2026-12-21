# Dynamics 365 connector

Each source reads selected active
[Dataverse accounts](https://learn.microsoft.com/en-us/power-apps/developer/data-platform/webapi/reference/account?view=dataverse-latest)
from one Dynamics 365 environment. Each document contains the account
name and description. The connector does not expand contacts, owners,
related activities or attachments.

## Setup

1. Install the `dynamics-365` extra as described in
   [shared configuration](README.md#shared-configuration).
2. Give the integration identity read access to the selected account rows
   and their `accountid`, `name`, `description` and `statecode` fields.
   Obtain a Microsoft Entra access token for the organization and set
   `FYRR_DYNAMICS_365_TOKEN` on the writer. Renew the token externally.
3. Use the trusted organization HTTPS origin without the API path. It
   receives every bearer token. Plain HTTP is allowed only on loopback
   for tests. Copy 1 to 64 unique lowercase account GUIDs into `account_ids`.

**All fixed readers can search all selected accounts.** Choose readers
authorized to see the full descriptions. Fixed grants ignore Dataverse
row and field security. To revoke fixed access, update the readers, sync
content and commit. Quarantined records can retain previous grants.

```toml
[[sources]]
id = "dynamics-365-sales"
type = "dynamics-365"
permissions = "fixed"
readers = ["grp:sales"]

[sources.settings]
api_endpoint = "https://example.crm.dynamics.com"
access_token = { env = "FYRR_DYNAMICS_365_TOKEN" }

[sources.scope]
account_ids = ["11111111-1111-4111-8111-111111111111"]
```

## Documents and deletions

Each `dynamics-365-account` uses `dynamics-365:account:<accountid>` as its
root and links to the account record. Renaming an account keeps its ID.
A null description produces a title-only document. A missing field or
blank name fails the scan before the first account is emitted.

The connector requests a single page of active rows and verifies the
[matching row count](https://learn.microsoft.com/en-us/power-apps/developer/data-platform/webapi/query/count-rows),
each ID and the active state. The response limit is 16 MiB per request.
A continuation, duplicate ID or incomplete response fails the scan.
Deactivated, deleted and inaccessible accounts may remain visible until
two complete scans agree on the remaining IDs and the writer commits
the deletion. Loss of primary read access can remove the entire selection
if the API returns two complete empty listings.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
integration token. Add up to 64 profiles, each with a personal delegated
token for this environment. Use distinct environment variables and token
values. Set `user_id` to the lowercase Dataverse system user GUID returned
as `UserId` by `/api/data/v9.2/WhoAmI`. An Entra object ID is a different ID.

```toml
[[sources.settings.profiles]]
user_id = "22222222-2222-4222-8222-222222222222"
access_token = { env = "FYRR_DYNAMICS_365_ALICE_TOKEN" }
```

Link `usr:profile:dynamics-365-sales:22222222-2222-4222-8222-222222222222`
only to that reader. Never assign application or shared service tokens to
readers. `WhoAmI` identifies the effective user. It cannot verify who owns
the account or how the token was obtained.

Permission and member syncs with profiles check `WhoAmI` for the primary
and each available reader. A reader must match the configured user ID,
differ from the integration user and belong to the same organization.
The connector repeats the account query with that reader's token.
A grant requires identical rendered text and metadata in the personal,
primary and indexed revisions. A hidden description that changes the text
blocks the grant. Replacements need fresh proof. Only readers with at least
one match appear as members.

A missing personal token, mismatched identity or failed personal scan
excludes that reader. Two passes must agree on grants. A successful
permissions sync and commit can revoke access before content deletion.
Clearing profiles revokes all grants on the next such commit. Reusing tokens,
a failed primary check or inconsistent grants can stop a run and leave
previous grants in effect. Monitor failures and renew tokens externally.
