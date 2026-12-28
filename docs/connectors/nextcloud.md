# Nextcloud connector

> **In short**
>
> - **Reads** the `.txt`, `.md`, [HTML](README.md#html-files-needs-v030)
>   and [subtitle files](README.md#subtitles-needs-v030)
>   directly in one Nextcloud folder, and
>   [PDF and Office files](#pdf-and-office-files) if you turn them on.
> - **Leaves out** other formats and, by default, subfolders. You can
>   [include a whole tree](#read-a-tree-needs-v030).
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
  and lower case matter. Write it as it is, not URL-encoded. Public links do not work.

## Read a tree (needs v0.3.0)

By default, `folder` is required and only files directly in it are read.
Add `include_subfolders = true` under `[sources.scope]` to read all folders below
`Team/Docs`, including new ones. To start at the account's files root, omit
`folder` as well.

Choose the starting folder carefully. With fixed readers, everyone in `readers`
can read every indexed file. Use [synchronized access](#synchronized-access)
when subfolders have different readers.

The server must report mount points (`nc:is-mount-root`). If an older server
omits this property, tree sync stops. Leave `include_subfolders` off and select
one folder at a time until the server supports it.

The scan skips mounts under the starting folder, including incoming shares.
To index a shared folder, select it directly with `folder`. The connector does
not follow redirects.

## Documents

Each file is one document. It holds the file's name and its text; Markdown stays as it is.
Its ID is `nextcloud:` and Nextcloud's own file ID. Moving or renaming a file or its
folder inside the scope keeps that ID. After sync and commit only the new path remains.

| Field | Value |
| --- | --- |
| `source_type` | `nextcloud-file` |
| `project` | The configured folder, absent when starting at the files root |

A file disappears from fyrr when it leaves the scope or no longer holds any text. If nothing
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
- A tree can have 100 levels below the starting folder and 100,000 entries in all,
  counting files, subfolders and skipped entries. Exceeding either limit stops
  the scan with `nextcloud_tree_limit`. Choose a smaller folder.
- Each scan allows 10,000 requests per account, including retries. Each folder
  costs one listing, including the starting folder. That leaves at most 9,999
  subfolders without downloads, or 9,999 downloads without subfolders.
  If content sync stops with `request_limit` (needs v0.3.0), retry it to skip
  unchanged indexed files. If the listings alone exceed the budget, choose a smaller tree.
  A full read and each permissions pass must fit in the budget. A failed
  permissions run leaves the last published rights in effect.
- The listing must fit in 16 MiB and 200,000 XML elements per folder.
  If the main account exceeds either limit (`nextcloud_xml_limit`), cannot open
  a folder or gets fewer files or folders than Nextcloud reports, the scan
  stops without deleting anything. If a reader exceeds the XML limit, that
  reader loses access to the affected folder and everything below it (needs v0.3.0).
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

In a tree, each reader must be able to open the file at the same relative path.
A shared subfolder in a reader's account must also have the same folder ID.
A refusal or missing path (HTTP 403 or 404) on one subfolder or file excludes
that reader there. Other branches remain accessible. The connector checks
each file with the reader's own credentials in both permissions passes.
