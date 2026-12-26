# Nextcloud connector

> **In short**
>
> - **Reads** the `.txt` and `.md` files directly in one Nextcloud folder, and
>   [PDF and Office files](#pdf-and-office-files) if you turn them on.
> - **Leaves out** subfolders and other formats.
> - **Needs** an app password of an account that can read the folder.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Choose a Nextcloud account that can list the folder and download its files.
2. In the account's settings, open **Security** and create an app password under **Devices
   & sessions**. Put it into `FYRR_NEXTCLOUD_PASSWORD` in the writer's environment.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "nextcloud-team-docs"
type = "nextcloud"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
api_endpoint = "https://cloud.example.org"
username = "alice"
app_password = { env = "FYRR_NEXTCLOUD_PASSWORD" }

[sources.scope]
folder = "Team/Docs"
```

- **`api_endpoint`** is the HTTPS address of the server. Nextcloud must run at its root,
  not under a path.
- **`username`** is the user ID as it stands in the account's WebDAV address.
- **`folder`** is the path among the account's files, without a slash at either end. Upper
  and lower case matter. Write it as it is, not URL-encoded. The account's root and public
  links do not work.

## Documents

Each file is one document. It holds the file's name and its text; Markdown stays as it is.
Its ID is `nextcloud:` and Nextcloud's own file ID, so renaming a file keeps it.

| Field | Value |
| --- | --- |
| `source_type` | `nextcloud-file` |
| `project` | The folder |

A file disappears from fyrr when it leaves the folder or no longer holds any text. If nothing
at all is left in the folder, see
[An empty folder or prefix](README.md#an-empty-folder-or-prefix).

## PDF and Office files

Set `include_documents = true` under `[sources.scope]` and install the extra
`documents`. [PDF and Office files](README.md#pdf-and-office-files) says what is read.

**Sync counts (needs v0.3.0).** A complete listing reports how many files in scope
it [found](../cli.md#sync-sources). **Without text** counts files that yielded only
whitespace or no text on the last content read. The next commit removes any old
text. For a scan, add a text layer with OCR, then sync and commit again.

## Limits

- **Needs v0.3.0.** If a file cannot be opened, changes during the read or cannot
  be parsed, fyrr puts it in [quarantine](../architecture.md#terms) and continues.
  The file stays in the listing. Quarantine grants no new access.
  After a completed scan, the next content sync retries failed files, including
  up to 251 whose listed version still matches the index. If more fail under
  the same version or a scan stops early, run `--full` to recheck them all.
- If every matching file fails, the run fails before deleting anything. Refused
  credentials, rate limits, outages and incomplete or conflicting listings also
  stop the run.
- With `permissions = "sync"`, each account has 10,000 requests per source in each
  permissions pass. One folder listing leaves room for 9,999 downloads, fewer with
  retries. If the account runs out of requests or the service fails, the run stops
  and the last published permissions stay in effect.
- The listing must fit in 16 MiB and 200,000 XML elements. If the main account
  exceeds either limit, the run stops. If one person's folder exceeds either limit,
  only that person loses access (needs v0.3.0).
- **Needs v0.3.0.** A file with an unsafe name, such as a path containing `..`,
  goes into quarantine without a download. A missing or duplicate file ID still
  stops the run because fyrr cannot tell which document to keep. An unsafe
  subfolder name also stops the run because the connector must verify the
  folder paths and counts before accepting the listing.
- A file over 16 MiB or `writer.document_max_bytes` goes into quarantine and is not downloaded.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a Nextcloud account and an
app password of their own:

```toml
[[sources.settings.profiles]]
user_id = "bob"
username = "bob"
app_password = { env = "FYRR_NEXTCLOUD_BOB_PASSWORD" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:nextcloud-team-docs:bob` to
Bob. The folder must have the same path among his files as among those of the main
account. A file that is saved again must be confirmed again for each person, even when its
text is the same.
