# Miro connector

> **In short**
>
> - Reads sticky notes, text, shapes, cards and frame titles from one board.
> - Every fixed reader can search every indexed item on that board.
> - Synchronized access checks each reader's own view of each item.

## Setup

1. Obtain a [Miro REST API](https://developers.miro.com/docs/rest-api-reference-guide)
   access token with `boards:read` for the intended board. Supply the token
   in the writer's environment and replace it before expiry.
2. Copy the board ID from the URL after `/app/board/`. Keep any trailing `=`.
3. Choose fixed readers allowed to see the entire board, including hidden
   frames accessible to the token. Fixed mode does not sync board roles
   or visibility settings. Removing a member in Miro does not revoke their
   access in fyrr.

## Configuration

Install the `miro` extra as described in [shared configuration](README.md#shared-configuration).
`settings.api_endpoint` defaults to `https://api.miro.com`. Use only a trusted
HTTPS origin for an override. It receives every account's bearer token.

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

## Documents and limits

Each item has the root ID `miro:<board-id>:<item-id>` and the board ID
as `project`. The item type determines `source_type`, for example
`miro-sticky-note`. The source URI links to the board item and `modifiedAt`
becomes `updated_at`. The connector extracts plain text from item HTML
without fetching links, attachments, images or embeds. Items without
text are skipped. The visual arrangement and comments are excluded.

Each scan requests up to 50 items at a time and follows the cursor on
the configured origin. The response limit is
16 MiB per request. A scan allows up to 10,000 requests including retries.
A scan can index up to 100,000 documents. If the API reports a total,
it must stay constant across pages and match the number of items returned,
including items skipped during text extraction.
A repeated cursor, a next link without a cursor, an inconsistent size or
an unexpected page field stops the scan. A failed scan can leave older
content searchable. Deletion requires two complete scans that both
miss the item and a writer commit.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token. Add up to 64 profiles with unique, stable user IDs. Each reader
needs their own `boards:read` token. Use a distinct environment variable
and value for each account.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_MIRO_ALICE_TOKEN" }
```

Verify who owns each token before linking a principal such as
`usr:profile:miro-planning:alice` to a directory user. A wrong binding
can expose private board items.

With profiles configured, permission and member runs scan the board twice
as the primary account and each available reader. Both passes must agree
on grants. A reader can see an item only when its extracted text and
metadata match the primary view and the published revision. A replacement
needs a fresh grant. Only readers with a match appear as members.

A complete personal scan can prove access to a subset of items. A missing
token or a failed personal page excludes that reader from the whole pass.
An empty profile list grants nobody access. A successful permission sync
and commit can revoke access before content deletion. A failed primary
scan, shared credentials or inconsistent grants can stop the run and
leave previous grants in effect.
