# OneDrive connector

> **In short**
>
> - **Reads** the `.txt`, `.md`, [HTML](README.md#html-files-needs-v030)
>   and [subtitle files](README.md#subtitles-needs-v030)
>   directly in one OneDrive folder, and
>   [PDF and Office files](#pdf-and-office-files) if you turn them on.
> - **Leaves out** shortcuts and, by default, subfolders. You can also
>   [read a tree](#read-a-tree-needs-v030).
> - **Needs** a Microsoft Graph token or [automatic renewal](#automatic-renewal-needs-v030).
> - **Rights with `sync`** come from
>   [reader profiles with Microsoft accounts](access.md#microsoft-accounts).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

### Browser sign-in

**Needs v0.3.0.** For a work or school account, connect a top-level folder
in your own drive. The writer needs an existing namespace and
[`identity.encryption_key`](../cli.md#store-a-credential).

1. [Register an app](https://learn.microsoft.com/en-us/graph/auth-register-app-v2)
   in Microsoft Entra for accounts in any organizational directory. Under API
   permissions keep only Microsoft Graph **delegated** `Files.Read`.
2. In the [manifest](https://learn.microsoft.com/en-us/graph/api/resources/publicclientapplication?view=graph-rest-1.0)
   set `publicClient.redirectUris` to `["http://127.0.0.1/callback"]`.
   [Use the manifest for HTTP loopback](https://learn.microsoft.com/en-us/entra/identity-platform/reply-url#prefer-127001-over-localhost).
   fyrr picks a free port and uses authorization code with PKCE (S256).
   Do not create a client secret.
3. Set `CLIENT_ID` to the Application (client) ID. Choose the [fixed readers](access.md)
   who may read **all** indexed files in this folder.

   ```sh
   fyrr writer connect onedrive --client-id "$CLIENT_ID" --reader grp:engineering
   ```

4. Confirm the permission, sign in and pick a folder. **Over SSH**, add
   `--no-browser`. From your laptop, run the printed `ssh -N -L` command
   with the writer host in place of `HOST`. Leave it running while you open
   the printed link locally. If five minutes pass, restart with the new port.
5. Copy the output into `fyrr.toml`, merging the mapping into any existing
   `[writer.credentials]` table. [Try it and publish it](README.md#add-a-source).
   Before expiry, repeat with the same folder to replace its token. Keep the
   existing block and restart the writer.

Compared with [manual setup](#manual-setup), registration takes extra time once.
Each subsequent login replaces copying a token and looking up two IDs.
Both routes still need a sync and commit. Time to the first searchable file
has not been measured on a live tenant.

### Manual setup

1. Get a delegated Microsoft Graph token of an account that can open the folder. Put it
   into `FYRR_ONEDRIVE_TOKEN` in the writer's environment. It needs this permission:
   - [`Files.Read`](https://learn.microsoft.com/en-us/graph/permissions-reference#filesread)
     for the account's own files;
   - [`Files.Read.All`](https://learn.microsoft.com/en-us/graph/permissions-reference#filesreadall)
     for files that others share with it.
2. [Look up the
   folder](https://learn.microsoft.com/en-us/graph/api/driveitem-get?view=graph-rest-1.0)
   with the same token, for example `GET /v1.0/me/drive/root:/Engineering/Guides`. Copy
   its `id` into `folder_id` and its `parentReference.driveId` into `drive_id`, exactly as
   they are.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "engineering-guides"
type = "onedrive"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_ONEDRIVE_TOKEN" }

[sources.scope]
drive_id = "b!ExampleDriveId"
folder_id = "01EXAMPLEFOLDERID"
```

Replace a pasted token before it expires and restart the writer.

The writer needs to reach `graph.microsoft.com` and the hosts that serve the files:
`*.sharepoint.com`, `*.files.1drv.com` and `my.microsoftpersonalcontent.com`.

### Automatic renewal (needs v0.3.0)

[App registration](README.md#microsoft-365-app-registration-needs-v030) requires
`permissions = "fixed"`. The app does not check each reader's Microsoft rights.
App-only renewal has not been tested against a real Microsoft tenant.

For OneDrive for Business, prefer
[`Sites.Selected`](https://learn.microsoft.com/en-us/graph/permissions-selected-overview)
with an explicit read grant on the drive's site if all the reads work.
Microsoft lists `Files.Read.All` as the least application permission for
[listing files](https://learn.microsoft.com/en-us/graph/api/driveitem-list-children).
Its [delta documentation](https://learn.microsoft.com/en-us/graph/api/driveitem-delta)
omits `Sites.Selected`. Try delta reads on a real tenant before relying on them.

## Read a tree (needs v0.3.0)

Set `include_subfolders = true` under `[sources.scope]` to include every folder
below `folder_id`. To read the whole drive, keep `drive_id` and omit `folder_id`.
Without this setting, `folder_id` is required and only direct files are read.
Shortcuts and items from other drives are never followed.

Moving or renaming a file or folder inside the tree keeps each file's document
ID. A file moved outside the tree leaves the index after two complete listings
miss it. If the main account cannot list a folder, the run stops without deleting
files.

## Documents

Each file is one document with the ID `onedrive:<drive-id>:<item-id>`. It holds the file's
name and its text; Markdown stays as it is. The ID stays [when the file is
renamed](https://learn.microsoft.com/en-us/graph/onedrive-addressing-driveitems).

| Field | Value |
| --- | --- |
| `source_type` | `onedrive-file` |
| `project` | The ID of the folder containing the file |
| `updated_at` | When the file last changed |

A file disappears from fyrr when it leaves the folder or no longer holds any text. If nothing
at all is left in the folder, see
[An empty folder or prefix](README.md#an-empty-folder-or-prefix).

Content sync checks the Graph `eTag` in the listing and skips unchanged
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

- **Trees (needs v0.3.0).** Up to 100 levels below the starting folder, 10,000
  folders including that folder, and 100,000 entries across the tree, including
  folders and skipped files. Each page of a folder listing uses one request,
  even for an empty folder. Starting at the drive root uses one more request.
  The listings must fit in the same 10,000 requests as the file reads.
- A download with a redirect and a version check takes three requests. A content sync
  can continue on the next run. For full reads or synchronized access, keep the folder
  under 3,300 files so each pass fits in 10,000 requests.
- A file over 16 MiB or `writer.document_max_bytes` goes into quarantine and is not
  downloaded. So does a file that Microsoft [marked as
  malware](https://learn.microsoft.com/en-us/graph/api/resources/malware?view=graph-rest-1.0).
- **Needs v0.3.0.** If a file cannot be opened, changes during the read or fails
  extraction, fyrr puts it in [quarantine](../architecture.md#terms) and continues.
  It keeps the last good version and grants no new access. It skips unsafe names
  without requesting the file. The next content sync retries failed downloads
  and extraction, even with the same `eTag`. After a full scan, up to 251 failed
  reads of already indexed versions are retried this way. Use `--full` to retry all.
- If no matching file is readable, the run fails before deleting anything.
  An incomplete or conflicting listing, refused credentials, a rate limit or
  an outage also stops the run.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a delegated token of their
own with the permission from [Setup](#setup). [Microsoft
accounts](access.md#microsoft-accounts) shows how to find their ID and connect them:

```toml
[[sources.settings.profiles]]
user_id = "44444444-4444-4444-8444-444444444444"
access_token = { env = "FYRR_GRAPH_ALICE" }
```

In a tree (needs v0.3.0), each profile checks the folders found by the main
account. A person can find files in a folder shared directly with them even if
they cannot list its parent. A refusal for one folder or file leaves their
access to the others intact.

A person who can open a file through a group finds it too. Groups and sharing links
themselves are not copied. A new version of a file must be confirmed again for each
person, even when its text is the same.

Each [reader profile](access.md#what-a-run-costs) must download the listed
version in both passes and get the same bytes as the indexer (needs v0.3.0).
