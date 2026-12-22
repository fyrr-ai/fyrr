# Guru connector

One source reads knowledge cards from one Guru collection. Each active
`TEAM` or `PUBLIC` card becomes a document.

## Setup

Install the `guru` extra as described in [shared configuration](README.md#shared-configuration).
Create a read-only [collection token](https://developer.getguru.com/docs/user-tokens-vs-collection-tokens)
and set `FYRR_GURU_TOKEN` in the writer environment. Find the collection's
lowercase UUID with `GET /api/v1/collections` using a user token during
setup. The writer uses the collection ID and collection token as the
[HTTP Basic credentials](https://developer.getguru.com/docs/getting-started).

```toml
[[sources]]
id = "guru-handbook"
type = "guru"
permissions = "fixed"
readers = ["grp:docs"]

[sources.settings]
api_endpoint = "https://api.getguru.com"
collection_token = { env = "FYRR_GURU_TOKEN" }

[sources.scope]
collection_id = "11111111-1111-4111-8111-111111111111"
```

The example shows the default API origin. Only set `api_endpoint` to an
HTTPS origin you trust with both collection and personal tokens.

## Readers and visibility

**Every fixed reader can read every indexed card.** Choose readers
authorized for the entire collection. Guru folder permissions, group
membership and changes to individual access do not update these readers.
Private and archived cards are excluded. An unexpected card type, draft, unknown visibility or
collection mismatch stops the scan.

## Documents and limits

The title comes from `preferredPhrase`. The connector extracts text from
`content` without fetching attachments, comments or linked pages. Metadata
includes the card URL, modification time and collection ID as `project`.
The key `guru:card:{id}` survives renames.

Each scan [lists cards](https://developer.getguru.com/reference/getv1searchquerysearch)
in pages of up to 50. Only a [pagination link](https://developer.getguru.com/docs/paging)
to the same origin and search path with a single token can continue the
scan. Guru signals completion by omitting the Link header. A malformed
link, repeated token, empty continuation page or duplicate card ID fails
the scan. Deletion requires two complete scans that both miss the card and
a writer commit. A failed scan can leave older content searchable.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the collection
token. Add up to 64 profiles with unique user IDs and Guru logins. Use
distinct environment variables and token values for every account.

```toml
[[sources.settings.profiles]]
user_id = "alice"
username = "alice@example.org"
user_token = { env = "FYRR_GURU_ALICE_TOKEN" }
```

A [personal token](https://developer.getguru.com/docs/getting-started)
can authorize writes. The connector only reads. Verify who owns the token
before linking `usr:profile:guru-handbook:alice` to Alice in the directory.
A wrong binding can expose restricted cards.

Permission and member runs make two passes. Each pass lists the collection
and requests [individual cards](https://developer.getguru.com/reference/getv1cardsgetextendedfact)
by ID with each available personal token. Each account has a limit of
10,000 requests per pass including retries. Keep collections small enough
for one detail request per eligible card per reader in each pass.
Exhausting that budget excludes the reader from the whole pass. If every
reader exceeds it in both passes, a successful sync revokes all grants.

The extracted text and metadata must match what the collection token sees
and the published revision. A replacement needs fresh proof. Only readers
with at least one match appear as members. HTTP 403, 404 or 410 denies
that card alone. A missing personal token, malformed response or other
personal read failure excludes the reader from the whole pass.

A successful permission sync and commit revoke unmatched grants, including
for quarantined cards. Empty profiles revoke all grants. A collection read
failure, shared credentials or inconsistent grants can stop the run and
leave previous grants in effect.
