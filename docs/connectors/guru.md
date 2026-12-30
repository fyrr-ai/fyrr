# Guru connector

> **In short**
>
> - **Reads** published cards in one collection or several (multiple collections need v0.3.0).
> - **Leaves out** private, archived and draft cards, attachments, comments and linked pages.
> - **Needs** a collection token for one collection or a user token for discovery.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against a stand-in. No live Guru account has been checked
>   ([what this means](README.md#all-connectors)).

## Setup

1. Create a read-only [collection
   token](https://developer.getguru.com/docs/user-tokens-vs-collection-tokens). Put it
   into `FYRR_GURU_TOKEN` in the writer's environment.
2. Find the collection's UUID with `GET /api/v1/collections`. This one request needs a
   user token.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "guru-handbook"
type = "guru"
permissions = "fixed"
readers = ["grp:docs"]

[sources.settings]
collection_token = { env = "FYRR_GURU_TOKEN" }

[sources.scope]
collection_id = "11111111-1111-4111-8111-111111111111"
```

With `fixed`, every reader gets all indexed cards, including those from newly discovered
collections. Guru folder and group permissions do not carry over.

## Multiple collections (needs v0.3.0)

Both `collections = ["*"]` and an explicit list of collection IDs require `username`
and `user_token`. A collection token opens only one collection. A
[user token](https://developer.getguru.com/docs/getting-started) can also write,
so use a dedicated account with read-only access. **Do not use an admin token with
`fixed` readers.** It can open restricted collections and expose their team cards
to every configured reader.

Put the token in `FYRR_GURU_USER_TOKEN`. To pick up new collections automatically,
replace the settings and scope tables above with these two tables.

```toml
[sources.settings]
username = "reader@example.org"
user_token = { env = "FYRR_GURU_USER_TOKEN" }

[sources.scope]
collections = ["*"]
exclude = ["33333333-3333-4333-8333-333333333333"]
```

Omit `exclude` to include every collection the account can open. The wildcard takes
only team cards (`shareStatus = "TEAM"`). To read team and public cards from specific
collections, replace the wildcard line with a list of IDs from
[`GET /api/v1/collections`](https://developer.getguru.com/reference/getv1collectionsgetcollections).

```toml
collections = ["11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"]
```

`exclude` always wins. Do not mix either field with `collection_id`. If the list or
selection is empty, incomplete or missing any named ID (including exclusions), the
run stops. Check the account's access and both lists before retrying.

With either permissions mode, a collection that returns `403` or `500` on opening keeps its
indexed cards while the others continue. A failed later page prevents deletions.
A card or collection must be absent from two complete walks before removal.

## Documents

Each card is one document with the ID `guru:card:<id>`. It holds the card's title and
text. Renaming a card keeps its ID. If Guru returns a draft in a published card
search, the run stops with `guru_visibility_invalid`.

| Field | Value |
| --- | --- |
| `source_type` | `guru-card` |
| `project` | The collection ID |
| `updated_at` | When the card last changed |

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a [user
token](https://developer.getguru.com/docs/getting-started) of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
username = "alice@example.org"
user_token = { env = "FYRR_GURU_ALICE_TOKEN" }
```

`username` is the person's Guru login. The connector only reads.

[Connect](access.md#connect-accounts-to-people) `usr:profile:guru-handbook:alice` to
Alice. The connector asks for every card with her token. A card that Guru refuses is
hidden from her alone. Invalid credentials hide the source from her until a later
run succeeds.

A reader denied one collection keeps access to matching cards in the others.
With `collections`, a `403` opening a collection on the main account revokes access
to its cards. A `500` opening a collection keeps its published grants and the last
member snapshot. Changes to access in other collections, including revocations,
still take effect. Other main account errors stop the permissions run.

## Requests and time

For 10,000 team cards split evenly between two collections, a first content walk
takes **201 requests**, about **two minutes at 100 requests a minute**. That assumes
one request to list both collections and 100
[searches](https://developer.getguru.com/reference/postv1searchquerysearchbyjsonforcardmanager)
of 50 cards per collection. A second walk to confirm deletions doubles the count.
These estimates exclude retries, embedding and commit.

With `sync`, each permissions or members run walks twice and adds one request per
indexed card per reader per walk. For one reader and 10,000 cards that means
20,402 requests, about 204 minutes at the same rate. **Keep synced sources well
below 10,000 cards.** Retries count toward the limit. If the main account or any
reader exceeds 10,000 requests in a walk, the run fails with `request_limit` and
the last published rights stay in effect. Split large sources by collection ID.
