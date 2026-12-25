# HubSpot connector

> **In short**
>
> - **Reads** the properties you select from the
>   [deals](https://developers.hubspot.com/docs/api-reference/2026-03/crm/objects/deals/guide) or
>   [companies](https://developers.hubspot.com/docs/api-reference/2026-03/crm/objects/companies/guide)
>   you list, in one HubSpot account.
> - **Leaves out** associations, notes and the history of properties.
> - **Needs** a service key.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles) and a HubSpot beta API.

## Setup

1. In **Development → Keys → Service keys**, create a [service
   key](https://developers.hubspot.com/docs/apps/developer-platform/build-apps/authentication/account-service-keys)
   with `crm.objects.deals.read` or `crm.objects.companies.read`. Put it into
   `FYRR_HUBSPOT_TOKEN` in the writer's environment. The token of a private app with this
   scope works too.
2. Copy the Record IDs, and the internal names of the properties.
3. Add the source, then [try it and publish it](README.md#add-a-source).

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

- **`object_type`** is `deals` or `companies`.
- **`record_ids`** holds 1 to 100 IDs. Keep the quotes.
- **`properties`** holds 1 to 64 names. For companies, use names such as `name` and `domain`.

Use one source for each HubSpot account, because record IDs can repeat between accounts.

## Documents

Each record is one document with the ID `hubspot:<object_type>:<record_id>`. The title is
the first property, such as `dealname: Renewal`, or the record's ID when the property is
empty. The others follow as `name: value` lines, in your order. Empty ones are left out.

| Field | Value |
| --- | --- |
| `source_type` | `hubspot-record` |
| `project` | `deals` or `companies` |

## Limits

An archived record, a missing property or a record that HubSpot identifies as missing
goes into quarantine (needs v0.3.0). The next run tries it again even if it has not
changed. Remove obsolete IDs from `record_ids` to remove their last good versions.

In a multi-status response (`207`), HubSpot must identify missing records by ID.
The scan fails if the batch does not account for each ID exactly once or if every
record goes into quarantine. This includes records whose text exceeds
`writer.document_max_bytes` or that cannot fit in `writer.commit.group_max_bytes`
after encoding and allowing space for each chunk and its vectors.

With `fixed`, readers keep the last good version. With `sync`, the next
[permissions run](access.md#what-readers-see-when-something-changes) hides it until
access to the current version is confirmed.

## Synchronized access

For each record, the person's token must return the same properties and values as the
integration token. HubSpot must also confirm the person's `VIEW` right to that record.

1. [Set up `sync`](access.md#set-it-up), and check that your account has HubSpot's
   [resource permissions API
   (beta)](https://developers.hubspot.com/docs/api-reference/2027-03-beta/account/settings/user-provisioning/public-permissions),
   and that the main token of the source can call it. Use the token of an OAuth or private
   app as the main token, with the scope from **Setup**. Do not use a service key here.
2. Create a [user-level app](https://developers.hubspot.com/changelog/fall-2026-spotlight)
   with `isUserLevel: true`. Each person gets an OAuth access token from it, for the same
   HubSpot account.
3. Add a profile for each person. `user_id` is their numeric HubSpot user ID:

   ```toml
   [[sources.settings.profiles]]
   user_id = "101"
   access_token = { env = "FYRR_HUBSPOT_ALICE" }
   ```

4. [Connect](access.md#connect-accounts-to-people) `usr:profile:renewals:101` to Alice.

**Test it before you connect anybody.** Read a record that a person may not see with their
token, and a property that is hidden from them. Both must be missing from HubSpot's
answer. The connector cannot tell a user's token from an account's token, and the `VIEW`
right says nothing about hidden properties. If you cannot be sure, use `fixed`.

If HubSpot cannot list the rights to records in both passes, nobody can read the source
until a later run succeeds.
