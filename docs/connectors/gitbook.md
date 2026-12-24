# GitBook connector

> **In short**
>
> - **Reads** the current pages of one GitBook space, also of a private one.
> - **Leaves out** change requests, drafts, comments and attachments.
> - **Needs** a personal access token that can read the space.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a [personal access
   token](https://gitbook.com/docs/developers/gitbook-api/authentication) for an account
   that can read the space. Put it into `FYRR_GITBOOK_TOKEN` in the writer's environment.
2. Choose **Copy space ID** in the space's menu.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "gitbook-handbook"
type = "gitbook"
permissions = "fixed"
readers = ["grp:docs"]

[sources.settings]
access_token = { env = "FYRR_GITBOOK_TOKEN" }

[sources.scope]
space_id = "abc123"
```

**Readers also get pages that the site hides.** Pages hidden from the navigation or from
search, and content shown only to some visitors, are indexed like any other.

## Documents

Each page is one document with the ID `gitbook:<space-id>:<page-id>`. It holds the title, the
description and the Markdown of the page. References in the Markdown stay as they are written.

| Field | Value |
| --- | --- |
| `source_type` | `gitbook-page` |
| `project` | The space ID |
| `updated_at` | When the page last changed, if GitBook says so |

One scan reads one version of the whole space. Groups only organize pages and are no documents.

## Limits

Each page takes one request, so a space can have at most 9,998 pages.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal access token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GITBOOK_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:gitbook-handbook:alice` to Alice.
GitBook's API can also show her pages that the site hides from visitors.
