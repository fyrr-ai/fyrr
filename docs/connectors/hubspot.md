# HubSpot connector

> **In short**
>
> - **Reads** selected properties of deals or companies by ID. To read all
>   records of several types, including tickets and contacts, use
>   [object lists](#read-all-records-of-a-type-needs-v030) (needs v0.3.0).
> - **Leaves out** associations, notes and the history of properties.
> - **Needs** a service key.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles) and a HubSpot beta API.

## Setup

1. In **Development → Keys → Service keys**, create a [service
   key](https://developers.hubspot.com/docs/apps/developer-platform/build-apps/authentication/account-service-keys)
   with read access to each type, such as `crm.objects.deals.read` or
   `crm.objects.companies.read`. Put it into
   `FYRR_HUBSPOT_TOKEN` in the writer's environment. The token of a private app with this
   scope works too.
2. Copy the internal property names. For a fixed list of records, copy their IDs too.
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

Keep each source within one HubSpot account. Record IDs can repeat between accounts.

## Read all records of a type (needs v0.3.0)

To pick up new records on the next run, replace the entire `[sources.scope]`
table above with one entry per type. Keep the source ID and property order
to keep the same document IDs and revisions for unchanged records.

```toml
[[sources.scope.objects]]
object_type = "deals"
properties = ["dealname", "dealstage", "amount"]

[[sources.scope.objects]]
object_type = "tickets"
properties = ["subject", "content"]
```

Choose each of `deals`, `companies`, `tickets` and `contacts` at most once.
**Contacts are personal data.** Only `object_type = "contacts"` reads them.
There is no wildcard. Notes stay out. Each type needs 1 to 64 property
names. Do not combine `objects` with `record_ids` or other scope settings.

Each run reads all pages. Above 100,000 records across the source, the run
fails with `document_limit`. Split the types across separate sources with
distinct source IDs. If one type alone exceeds the limit, use a smaller
selection by ID for deals or companies.

If HubSpot returns `403` on the first page of a type, fyrr keeps its indexed
documents and continues with the other types. With `sync`, the next
permissions run blocks access to the refused type. A failed later page
stops the scan without deleting anything. A record leaves the index only
when two complete walks miss it.

## Documents

Each record is one document with the ID `hubspot:<object_type>:<record_id>`. The title is
the first property, such as `dealname: Renewal`, or the record's ID when the property is
empty. The others follow as `name: value` lines, in your order. Empty ones are left out.

| Field | Value |
| --- | --- |
| `source_type` | `hubspot-record` |
| `project` | The object type, such as `deals` |

## Limits

An archived record, a missing property or a record that HubSpot identifies as missing
goes into quarantine (needs v0.3.0). The next run tries it again even if it has not
changed. With `record_ids`, remove obsolete IDs to remove their last good versions.

For `record_ids` in a multi-status response (`207`), HubSpot must identify missing records by ID.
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

With `objects`, a `403` on a `VIEW` check blocks access to that type, even
for records checked earlier in the run. Other `VIEW` failures stop the run
and leave the last published rights in force. With `record_ids`, if the
rights check fails in both passes, nobody can read the source until a
later run succeeds.

### Request count for object lists (needs v0.3.0)

For 100,000 records and ten people with `sync`, budget **65,000 requests**
for one content run, one permissions run and one members run. This example
assumes everyone sees all records, full pages of 100 records per type,
one page of users per group of 20 records and no retries or deletions.

| Run | Requests | How to count them |
| --- | ---: | --- |
| Content | 1,000 | One walk with the main token |
| Permissions | 32,000 | Two passes, each with 11 walks (11,000 requests) and 5,000 `VIEW` checks |
| Members | 32,000 | The same two passes again |

Content and permissions alone take 33,000 requests. Confirming deletions
takes another content walk. Each type starts a new page and a new group
of `VIEW` checks, so partially filled pages or groups can cost more.

Check [HubSpot's app and account limits](https://developers.hubspot.com/docs/developer-tooling/platform/usage-guidelines).
Private apps get 100 or 190 requests per ten seconds. At that rate, 32,000
requests through one app take about 28 to 53 minutes before network delays
and retries. The default [`--timeout`](../cli.md#sync-sources) of `10m`
can stop the worker before it finishes checking access. Raise it for
`writer sync` or `writer serve` to cover all runs due together. Start with
`--timeout 3h` for this example and measure a full sync.

Private apps share a daily account quota of 250,000 requests on Free or
Starter, 625,000 on Professional and 1,000,000 on Enterprise. Scheduling
all three runs every `15m` would need 6,240,000 requests a day. Setting
`content`, `permissions` and `members` to `"12h"` in `[sources.intervals]`
uses 130,000 a day before reconciliation, retries and other apps. Longer
intervals delay revocations. If access must change sooner, reduce the scope
or the number of profiles and [monitor permission reads](../operations.md#alert-on-source-reads).
