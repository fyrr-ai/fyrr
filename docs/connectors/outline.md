# Outline connector

> **In short**
>
> - **Reads** published documents, including nested ones, from one or more collections.
> - **Leaves out** drafts, templates, comments, attachments, and archived or deleted
>   documents.
> - **Needs** an API key that can read the selected collections.
> - **Rights with `sync`** come from Outline itself, for each document.

## Setup

1. In Outline, open **Settings → API Keys** and create an
   [API key](https://docs.getoutline.com/s/guide/doc/api-1rEIXDfLF6). Allow `documents.list`.
   Add `collections.list` for `collections` and `documents.users` for `sync`. Put the key
   into `FYRR_OUTLINE_API_KEY` in the writer's environment.
2. To name or exclude collections, find their full lowercase UUIDs with dashes using
   [`collections.list`](https://www.getoutline.com/developers).
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "outline-handbook"
type = "outline"
permissions = "fixed"
readers = ["grp:handbook"]

[sources.settings]
api_endpoint = "https://app.getoutline.com"
api_key = { env = "FYRR_OUTLINE_API_KEY" }

[sources.scope]
collection_id = "11111111-1111-4111-8111-111111111111"
```

- **`api_endpoint`** is the address of your Outline, without a path or a trailing slash.
- **`collection_id`** reads only that collection. It needs no `collections.list` access.

## Several collections

Replace the entire scope above to pick up new collections on the next run. Remove
`exclude` to keep every eligible collection.

```toml
[sources.scope]
collections = ["*"]
exclude = ["22222222-2222-4222-8222-222222222222"]
```

To select collections individually, use their IDs instead of `"*"`.

```toml
[sources.scope]
collections = [
  "11111111-1111-4111-8111-111111111111",
  "33333333-3333-4333-8333-333333333333",
]
```

Use either `collection_id` or `collections`. With `collections`, `exclude` always wins.
fyrr lists the collections the account can open and skips personal collections
(`ownerId` is set). For `"*"`, the server must return both `ownerId` and `permission`
on every collection. If either is missing, the run stops with `outline_visibility_invalid`.

- With **`fixed`**, everyone in `readers` gets every indexed document. `"*"` skips
  private collections (`permission` is `null`). Name a private collection only if
  all those readers may open every document in it.
- Use **`sync`** when readers differ. `"*"` includes private collections the account
  can open. A person who can open only one collection keeps access to its documents.
  Follow [Synchronized access](#synchronized-access) below.

## Documents

Each Outline document is one document with the ID `outline:document:<uuid>`. It holds the
title, or `Untitled`, and the Markdown text. The ID stays when the document is renamed.

| Field | Value |
| --- | --- |
| `source_type` | `outline-document` |
| `project` | The collection ID |
| `updated_at` | When the document last changed |

## Synchronized access

Outline itself says who can read each document, directly, through the collection or
through a group:

1. Use an account that may list the workspace's users, and allow its API key to call
   `documents.users`.
2. Check a restricted document first: `documents.users` must list only people who can
   really open it. fyrr relies on this answer.
3. Set the [encryption key](access.md#set-it-up), and the mode and the intervals instead
   of `readers`:

   ```toml
   permissions = "sync"

   [sources.intervals]
   permissions = "15m"
   members = "15m"
   ```

4. [Connect](access.md#connect-accounts-to-people) `usr:outline:<host>:<user-uuid>` to
   each person. The host is the one in `api_endpoint`, in lowercase, with its port if it
   has one.

- **Who is left out:** suspended and deleted users, and people who have never been active.
  Outline counts guests only when they were added to the document, the collection or one
  of its groups. Public share links give no access in fyrr.
- **How large a source can be:** each document takes one request for every 25 users, and
  one pass may make 10,000. So 400 documents with 600 users each need 9,600. Above the
  limit the run fails and the last published rights stay in force.

## Requests and time

With `collections`, each content walk reads up to 100 collections per request, then
up to 100 published documents per request across the workspace. Excluded documents
still count toward the page total. With `collection_id`, each request reads up to
25 documents from that collection. A page of 100 large documents can exceed the
[16-mebibyte response limit](README.md#what-every-connector-does) even when 25 fit.

For 10,000 published pages in one collection, a first content walk with `collections`
makes 101 requests (one for the collection and 100 for the pages). At a sustained
100 requests a minute, allow about one minute for those requests. With
`collection_id`, allow four minutes for 400 requests at the same rate. These
estimates exclude retries, embedding and commit.

fyrr restarts the listing if the document count drops or publishing an older draft
causes pages to overlap as the count grows. A deletion needs two complete walks that both miss
the document. Each permissions or members run also walks twice. With up to 25 users
per document and all 10,000 documents indexed, that adds 10,000 `documents.users`
requests per walk, reaching the limit above.
