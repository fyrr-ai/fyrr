# OneNote connector

> **In short**
>
> - **Reads** the pages of one OneNote section: titles and text.
> - **Leaves out** images, attachments and handwriting.
> - **Needs** a Microsoft Graph token of a work or school account.
> - **Rights with `sync`** come from
>   [reader profiles with Microsoft accounts](access.md#microsoft-accounts).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Get a delegated Microsoft Graph token of an account that can open the section. Put it
   into `FYRR_ONENOTE_TOKEN` in the writer's environment. It needs the permission
   `Notes.Read` for the account's own notebooks, or `Notes.Read.All` for shared ones.
2. Find the owner of the notebook: `owner_id` is their Microsoft Entra object ID, in
   lowercase.
3. [List the owner's
   sections](https://learn.microsoft.com/en-us/graph/api/onenote-list-sections?view=graph-rest-1.0)
   with `GET /v1.0/users/{owner_id}/onenote/sections` and copy the `id` of the section
   into `section_id`.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "onenote-handbook"
type = "onenote"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_ONENOTE_TOKEN" }

[sources.scope]
owner_id = "11111111-1111-4111-8111-111111111111"
section_id = "1-11111111-1111-4111-8111-111111111111"
```

[Microsoft ended app-only access to OneNote](https://learn.microsoft.com/en-us/graph/integrate-with-onenote)
on 31 March 2025. Use a delegated token even with `fixed`. Replace it before
it expires and restart the writer.

## Documents

Each page is one document with the ID `onenote:page:<owner-id>:<page-id>`. It holds the
title, or `(Untitled)`, and the page's text. When the ID would be too long, a SHA-256 hash
stands in for the page ID.

| Field | Value |
| --- | --- |
| `source_type` | `onenote-page` |
| `project` | The section ID |
| `updated_at` | When the page last changed |

A document links to the page's address in Microsoft Graph, not to the OneNote app. A page
that is deleted or moved to another section is removed.

## Limits

If a listed page cannot be opened, has invalid content or changes during the read,
it goes into [quarantine](../architecture.md#terms) while the other pages sync
(needs v0.3.0). The next run retries it even if it has not changed. With `fixed`,
readers keep the last good version. With `sync`, the next permissions run hides it
until both accounts confirm access to the indexed version.

Each page takes up to two requests before retries. A scan may make 10,000 requests.
The scan fails if every page goes into quarantine, Graph refuses the token, or a
rate limit or outage persists. The page list must be complete for safe deletions.
A duplicate ID, a page in the wrong section or a null title or modification date
in the list stops the scan.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a delegated token of their
own, with `Notes.Read.All` for a notebook that somebody else owns. [Microsoft
accounts](access.md#microsoft-accounts) shows how to find their ID and connect them:

```toml
[[sources.settings.profiles]]
user_id = "44444444-4444-4444-8444-444444444444"
access_token = { env = "FYRR_GRAPH_ALICE" }
```
