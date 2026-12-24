# Guru connector

> **In short**
>
> - **Reads** the published cards of one Guru collection.
> - **Leaves out** private and archived cards, attachments, comments and linked pages.
> - **Needs** a read-only collection token.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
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

With `fixed`, readers get every card of the collection. The rights of Guru's folders and
groups are not copied.

## Documents

Each card is one document with the ID `guru:card:<id>`. It holds the card's title and
text. Renaming a card keeps its ID.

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

`username` is the person's Guru login. A user token may also be able to write; the
connector only reads.

[Connect](access.md#connect-accounts-to-people) `usr:profile:guru-handbook:alice` to
Alice. The connector asks for every card with her token. A card that Guru refuses is
hidden from her alone. Any other failure hides the whole source from her until a later run
succeeds.

**Keep the collection well under 10,000 cards.** Each card takes one request for each
person. A person who runs out of requests gets nothing, and if everybody does, nobody can
read the source.
