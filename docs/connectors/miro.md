# Miro connector

> **In short**
>
> - **Reads** the text of sticky notes, text boxes, shapes, cards and frame titles on one Miro board.
> - **Leaves out** comments, images, attachments, embeds, and how the board is laid out.
> - **Needs** an access token with `boards:read`.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Get an access token for [Miro's REST
   API](https://developers.miro.com/docs/rest-api-reference-guide) with `boards:read`. Put
   it into `FYRR_MIRO_TOKEN` in the writer's environment. The connector does not renew it:
   replace it before it expires.
2. Copy the board ID from the URL, after `/app/board/`. Keep a trailing `=`.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "miro-planning"
type = "miro"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_MIRO_TOKEN" }

[sources.scope]
board_id = "uXjVexample="
```

With `fixed`, readers also get the content of hidden frames, if the token can read them.

## Documents

Each item with text is one document with the ID `miro:<board-id>:<item-id>`. The link of a
search result opens the board at that item.

| Field | Value |
| --- | --- |
| `source_type` | The kind of item, such as `miro-sticky-note` |
| `project` | The board ID |
| `updated_at` | When the item last changed, if Miro supplies it |

With v0.3.0, an item without `data` or a sticky note without `content` goes
into quarantine. The scan continues and retries the item on the next run.
If a whole page lacks `data`, the scan fails because the list may be incomplete.

## Limits

One request reads 50 items. Miro has a [quota for each
minute](README.md#what-every-connector-does). When Miro says how many items the board has,
the scan fails if it read another number, or if the number changes meanwhile.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs an access token of their own
with `boards:read`:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_MIRO_ALICE_TOKEN" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:miro-planning:alice` to Alice.
