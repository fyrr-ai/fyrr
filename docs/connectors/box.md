# Box connector

> **In short**
>
> - **Reads** `.txt`, `.md`, [HTML](README.md#html-files-needs-v030)
>   and [subtitle files](README.md#subtitles-needs-v030) in
>   one Box folder. You can include
>   [subfolders or the whole account](#scope) and
>   [PDF and Office files](#pdf-and-office-files).
> - **Leaves out** web links, shortcuts, comments and other formats.
> - **Needs** a Box access token or a [Box app](#renew-the-content-token) (needs v0.3.0).
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a Box account for the connector that can list the folder and download its
   files. Give the app only the
   [read scope](https://developer.box.com/guides/api-calls/permissions-and-errors/scopes)
   (`root_readonly`).
2. Put a Box access token into `FYRR_BOX_TOKEN` in the writer's environment. Replace
   this token before it expires, or use an app for unattended syncs.
3. Open the folder in Box. In `https://app.box.com/folder/123456789`, the number is the
   `folder_id`. To start at the account root, see [Scope](#scope).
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

## Renew the content token

**Needs v0.3.0.** A [Client Credentials Grant (CCG) app](https://developer.box.com/guides/authentication/client-credentials)
lets fyrr request a new token before expiry, even during a long scan. There
is no refresh token to store or rotate. We have tested CCG with a simulated
service only. We have not tested it against a live Box account.

1. Create a [server app](https://developer.box.com/guides/authentication#client-credentials-grant)
   with the `root_readonly` scope and have a Box admin authorize it.
   Give the app's service account access to the folder.
2. Put the client secret in `FYRR_BOX_CLIENT_SECRET` on the writer.
3. Replace the content `access_token` setting with this block. Use the client
   ID and enterprise ID from Box. Leave `api_endpoint` at its default.

```toml
[sources.settings.app]
client_id = "yourclientid"
client_secret = { env = "FYRR_BOX_CLIENT_SECRET" }
subject_type = "enterprise"
subject_id = "123456"
```

To read as a user, set `subject_type = "user"` and `subject_id` to that user's
numeric Box ID. In the Box Developer Console, enable **Generate User Access
Tokens**. For managed users, also select **App + Enterprise Access**. Have an
admin reauthorize the app after changing these settings. Check that the
selected account can list the folder and download a file.

If a content read fails, run `fyrr writer status --sources` on the writer.
For `box_token_refused`, check the app credentials, authorization and subject
or replace the pasted token. For denied access, check the folder permissions.
The table and `--json` both give the next step when known.

## Scope

By default, fyrr reads only files directly in `folder_id`.

**Needs v0.3.0.** Set `include_subfolders = true` under `[sources.scope]` to
include all folders below it, including new ones. To read everything under
the connector account's [Box root](https://developer.box.com/reference/get-folders-id-items),
omit `folder_id` as well. Replace the scope above with this one.

```toml
[sources.scope]
include_subfolders = true
```

With fixed readers, everyone listed in `readers` can read every indexed file.
Use [synchronized access](#synchronized-access) to respect different folder rights.
If the connector cannot finish listing a folder, the run stops without deleting
any documents.

## Documents

Each file is one document with the ID `box:<folder-id>:<file-id>`. The first ID is
the configured folder or `0` for the whole account. Moving or renaming a file or
folder within the scope keeps the document ID. The document holds the file's
name and text. Markdown stays as it is.

| Field | Value |
| --- | --- |
| `source_type` | `box-file` |
| `project` | The ID of the folder that contains the file |
| `updated_at` | When the file last changed |

A file disappears from fyrr when it leaves the scope, gets another extension or no
longer holds any text. If nothing at all is left in the folder, see
[An empty folder or prefix](README.md#an-empty-folder-or-prefix).

Content sync checks the Box file version in the listing and skips unchanged
indexed files (needs v0.3.0).
The first run after upgrade reads every file once more. With `permissions = "sync"`,
run permissions sync after the content commit to restore access.

## PDF and Office files

Set `include_documents = true` under `[sources.scope]` and install the extra
`documents`. [PDF and Office files](README.md#pdf-and-office-files) says what is read.

**Sync counts (needs v0.3.0).** A complete listing reports how many files in scope
it [found](../cli.md#sync-sources). **Without text** counts files that yielded only
whitespace or no text on the last content read. The next commit removes any old
text. For a scan, add a text layer with OCR, then sync and commit again.

## Limits

- Each account has 10,000 requests per walk, including listing pages, retries and
  redirects. Each folder needs at least one request. A download usually takes
  two. If downloads exhaust the budget (`request_limit`, needs v0.3.0),
  a content sync can resume on the next run. Listings, full reads and synchronized access must
  fit within the budget. Choose a smaller scope if they do not.
- Each walk can list up to 100,000 items, including folders, links and skipped files.
  With `include_subfolders = true` (needs v0.3.0), this limit covers the entire tree.
  A tree can have up to 10,000 folders including the starting folder and up to
  100 levels below it. If you hit `box_tree_limit`, split the tree into sources.
- A file over 16 MiB or `writer.document_max_bytes` goes into quarantine and is not
  downloaded.

## Synchronized access

First [set up `sync`](access.md#set-it-up). The app renews only the content
token. Each reader needs a separate personal Box token. A refused token
excludes that reader.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_BOX_ALICE_TOKEN" }
```

To replace Alice's token without editing her profile, add this mapping once
and [set up encrypted credentials](../cli.md#store-a-credential).

```toml
[writer.credentials]
FYRR_BOX_ALICE_TOKEN = "box-alice"
```

Put Alice's new token in `FYRR_BOX_ALICE_TOKEN` and run the command below.
Repeat it with the same name before each expiry. The next permissions sync
uses the replacement.

```sh
fyrr writer credential --name box-alice --from-env FYRR_BOX_ALICE_TOKEN
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:engineering-docs:alice` to
Alice. A new version of a file must be confirmed again for each person, even when its
text is the same.

Each [reader profile](access.md#what-a-run-costs) must download the listed
version in both passes and get the same bytes as the indexer (needs v0.3.0).

With `include_subfolders = true` (needs v0.3.0), each profile checks the folders
where the connector found files. A person can read a shared subfolder even
without access to its parent. If Box denies a profile access to a folder or
file, that person keeps access to other files they can read.
