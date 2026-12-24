# Trello connector

> **In short**
>
> - **Reads** the open cards of one Trello board.
> - **Leaves out** archived cards and lists, comments, checklists, members and attachments.
> - **Needs** a Trello API key and a token that may only read.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a [Trello API key and a
   token](https://developer.atlassian.com/cloud/trello/guides/rest-api/authorization/)
   with the `read` scope, for an account that can open the board. Put them into
   `FYRR_TRELLO_KEY` and `FYRR_TRELLO_TOKEN` in the writer's environment.
2. Copy the board's full
   [`id`](https://developer.atlassian.com/cloud/trello/guides/rest-api/object-definitions/)
   from the API. It has 24 characters. The short name in the board's address does not work.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "trello-delivery"
type = "trello"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
api_key = { env = "FYRR_TRELLO_KEY" }
token = { env = "FYRR_TRELLO_TOKEN" }

[sources.scope]
board_id = "5abbe4b7ddc1b351ef961414"
```

## Documents

Each card is one document with the ID `trello:card:<card-id>`. It holds the card's name and
its Markdown description. A card without a name is titled `Card <short link>`.

| Field | Value |
| --- | --- |
| `source_type` | `trello-card` |
| `project` | The board ID |
| `updated_at` | When somebody last did something on the card |

**When somebody closes the board, all its documents are removed.**

## Limits

A board may have up to 999 open cards. Trello never returns more than 1,000 at once and does
not say that some are missing, so a larger board fails the scan.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs an API key and a token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_key = { env = "FYRR_TRELLO_ALICE_KEY" }
token = { env = "FYRR_TRELLO_ALICE_TOKEN" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:trello-delivery:alice` to Alice.
Both the key and the token must differ from everybody else's.
