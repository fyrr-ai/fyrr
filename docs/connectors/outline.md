# Outline connector

> **In short**
>
> - **Reads** the published documents of one Outline collection, nested ones too.
> - **Leaves out** drafts, templates, comments, attachments, and archived or deleted
>   documents.
> - **Needs** an API key that can read the collection.
> - **Rights with `sync`** come from Outline itself, for each document.

## Setup

1. In Outline, open **Settings → API Keys** and create an
   [API key](https://docs.getoutline.com/s/guide/doc/api-1rEIXDfLF6). Limit it to
   `documents.list`, and add `documents.users` for `sync`. Put it into
   `FYRR_OUTLINE_API_KEY` in the writer's environment.
2. Find the collection's full ID with
   [`collections.list`](https://www.getoutline.com/developers). Use another key for this one
   call: the connector never makes it.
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
- **`collection_id`** is in lowercase, with dashes.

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
