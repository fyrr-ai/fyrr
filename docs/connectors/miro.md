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

1. [Choose a token lifetime](#choose-a-token-lifetime) and get a
   [Miro OAuth access token](https://developers.miro.com/docs/getting-started-with-oauth)
   with `boards:read` for the account that reads the board. Put it in
   `FYRR_MIRO_TOKEN` on the writer.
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

## Choose a token lifetime

[Miro's REST API](https://developers.miro.com/reference/overview) requires a user's
authorization. There is no separate service account or client credentials flow.
Choose the lifetime when you [create the app](https://developers.miro.com/docs/rest-api-build-your-first-hello-world-app).
You cannot change it later.

- Leave **Expire user authorization token** unchecked for a **non-expiring OAuth
  access token**. It needs no stored change until revoked or the app is uninstalled.
  Miro issues no refresh token. After reinstalling the app, store the new access token.
- Check the box for expiring tokens, which Miro recommends. The access token lasts
  one hour and the refresh token lasts 60 days. Each
  [refresh](https://developers.miro.com/reference/get-new-access-token-using-refresh-token)
  invalidates both old tokens. The connector cannot store the replacement refresh
  token. Run an external job before expiry for each account. Save the new refresh
  token securely outside fyrr and [replace the access token](#replace-an-access-token)
  in fyrr.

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

First [set up `sync`](access.md#set-it-up). Each person needs a separate access token
with `boards:read` in `settings.profiles`. Never reuse the content token.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_MIRO_ALICE_TOKEN" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:miro-planning:alice` to Alice.

If Miro refuses Alice's token on both [passes](access.md#what-a-run-costs), the
permissions run succeeds and the next commit removes only Alice's access. After
replacement, a successful permissions check and commit can restore it. If the
passes find different readers, the run fails and published rights stay in force.

## Replace an access token

Keep the environment references above. With the [namespace and encryption
key](../cli.md#store-a-credential) ready, map the variables to stored credentials.
Omit Alice's entry with `fixed`.

```toml
[writer.credentials]
FYRR_MIRO_TOKEN = "miro-content"
FYRR_MIRO_ALICE_TOKEN = "miro-alice"
```

Put each access token in its variable and run the matching command. Repeat with
the same name to replace it for the next sync without restarting the writer.
A scan already in progress keeps its original token.

```sh
fyrr writer credential --name miro-content --from-env FYRR_MIRO_TOKEN
fyrr writer credential --name miro-alice --from-env FYRR_MIRO_ALICE_TOKEN
```

## If the content token fails

Run `fyrr writer status --sources` on the writer host (needs v0.3.0).
`miro_token_refused` means Miro returned HTTP 401. Replace the expired or revoked
token and rerun the failed sync. For `miro_token_invalid`, supply the token alone
without whitespace. A successful run of the failed kind clears the failure.

An incomplete board scan cannot delete missing items or grant new access.
A failed permissions check on the content account leaves published rights in
force. The writer can still commit updates read before the failure. With
`permissions = "sync"`, new and changed items stay hidden until a permissions run
confirms access to those versions.
