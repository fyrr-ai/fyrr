# Dropbox connector

> **In short**
>
> - **Reads** the `.txt` and `.md` files directly in one Dropbox folder, and
>   [PDF and Office files](#pdf-and-office-files) if you turn them on.
> - **Leaves out** subfolders, symlinks and files that need an export.
> - **Needs** an OAuth access token of a Dropbox app.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Create a [Dropbox app](https://www.dropbox.com/developers/apps) with the permissions
   `files.metadata.read` and `files.content.read`. Choose **App Folder** access if the files
   can live in the app's own folder.
2. Put an access token into `FYRR_DROPBOX_TOKEN` in the writer's environment. The connector
   does not renew it: replace it before it expires.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "team-docs"
type = "dropbox"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_DROPBOX_TOKEN" }

[sources.scope]
folder_path = "/Docs"
```

`folder_path` starts with a slash and has none at its end. With App Folder access, `/Docs` is
a folder inside the app's folder. The root itself is refused.

The writer needs to reach `api.dropboxapi.com` and `content.dropboxapi.com`.

## Documents

Each file is one document with an ID such as `dropbox:id:abc`, made from
[Dropbox's own file ID](https://developers.dropbox.com/dbx-file-access-guide). It holds the
file's name and its text; Markdown stays as it is. Renaming a file keeps its ID.

| Field | Value |
| --- | --- |
| `source_type` | `dropbox-file` |
| `project` | The folder path |

A file disappears from fyrr when it leaves the folder or no longer holds any text. If nothing
at all is left in the folder, see
[An empty folder or prefix](README.md#an-empty-folder-or-prefix).

Content sync checks the Dropbox revision in the listing and skips unchanged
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

- The folder may hold up to 100,000 entries, counting subfolders and files that are not read.
- A file over 16 MiB or `writer.document_max_bytes` goes into quarantine and is not
  downloaded.
- The connector uses the default root of each token. It cannot select another team space.
- **Needs v0.3.0.** If a file disappears, changes during download or cannot be read,
  fyrr puts it in [quarantine](../architecture.md#terms) and continues. The file stays
  in the listing. Quarantine grants no new access.
- After a completed scan, the next content sync retries quarantined files, including
  up to 251 whose revision still matches the index. If more fail under the same
  revision or a full scan stops early, use `--full` to check them all.
- fyrr skips the download and quarantines names with slashes, backslashes, control
  characters, spaces at either end or a percent-encoded dot, slash, backslash or
  percent sign. It also skips names when Dropbox and Python differ on the lowercase
  spelling of the same letters. If `path_lower` and the file name still disagree
  after Unicode case folding, the listing is inconsistent and the scan stops.
- If every matching file fails, the run stops before deleting anything. Refused
  credentials, rate limits, outages and incomplete or conflicting listings also
  stop the run.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs an OAuth token of their own,
for which `folder_path` is the same folder:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_DROPBOX_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:team-docs:alice` to Alice. Groups
and shared links are not read. A new version of a file must be confirmed again for each
person, even when its text is the same.

Each [reader profile](access.md#what-a-run-costs) must download the listed
version in both passes and get the same bytes as the indexer (needs v0.3.0).
