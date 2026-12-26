# Box connector

> **In short**
>
> - **Reads** the `.txt` and `.md` files directly in one Box folder, and
>   [PDF and Office files](#pdf-and-office-files) if you turn them on.
> - **Leaves out** subfolders, web links, comments and other formats.
> - **Needs** a Box access token with read access.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a Box account for the connector that can list the folder and download its
   files. Give the app only the
   [read scope](https://developer.box.com/guides/api-calls/permissions-and-errors/scopes)
   (`root_readonly`).
2. Put a Box access token into `FYRR_BOX_TOKEN` in the writer's environment. The
   connector does not renew it: replace it before it expires.
3. Open the folder in Box. In `https://app.box.com/folder/123456789`, the number is the
   `folder_id`. The root folder `0` is refused, because it is a different folder for
   every account.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "engineering-docs"
type = "box"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_BOX_TOKEN" }

[sources.scope]
folder_id = "123456789"
```

The writer needs to reach `api.box.com` and the subdomains of `boxcloud.com`, where Box
sends every download.

## Documents

Each file is one document with the ID `box:<folder-id>:<file-id>`. It holds the file's
name and its text; Markdown stays as it is. Renaming a file keeps its ID.

| Field | Value |
| --- | --- |
| `source_type` | `box-file` |
| `project` | The folder ID |
| `updated_at` | When the file last changed |

A file disappears from fyrr when it leaves the folder, gets another extension or no
longer holds any text. If nothing at all is left in the folder, see
[An empty folder or prefix](README.md#an-empty-folder-or-prefix).

Content sync checks the Box file version in the listing and skips unchanged
indexed files (needs v0.3.0).
The first run after upgrade reads every file once more. With `permissions = "sync"`,
run permissions sync after the content commit to restore access.

## PDF and Office files

Set `include_documents = true` under `[sources.scope]` and install the extra
`documents`. [PDF and Office files](README.md#pdf-and-office-files) says what is read.

## Limits

- Box redirects downloads, so each takes two requests. A content sync can continue on
  the next run. For full reads or synchronized access, keep the folder under 5,000 files
  so each pass fits in 10,000 requests.
- The folder may hold up to 100,000 items, counting subfolders and files that are not read.
- A file over 16 MiB or `writer.document_max_bytes` goes into quarantine and is not
  downloaded.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a Box access token of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_BOX_ALICE_TOKEN" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:engineering-docs:alice` to
Alice. A new version of a file must be confirmed again for each person, even when its
text is the same.

Each [reader profile](access.md#what-a-run-costs) must download the listed
version in both passes and get the same bytes as the indexer (needs v0.3.0).
