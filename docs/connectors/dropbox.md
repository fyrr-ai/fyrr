# Dropbox connector

> **In short**
>
> - **Reads** `.txt`, `.md`, [HTML](README.md#html-files-needs-v030)
>   and [subtitle files](README.md#subtitles-needs-v030) in
>   one Dropbox folder. You can include
>   [subfolders or the whole Dropbox root](#scope) and
>   [PDF and Office files](#pdf-and-office-files).
> - **Leaves out** symlinks and files that need an export.
> - **Needs** a Dropbox access token or [offline access](#renew-the-content-token) (needs v0.3.0).
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Create a [Dropbox app](https://www.dropbox.com/developers/apps) with the permissions
   `files.metadata.read` and `files.content.read`. Choose **App Folder** access if the files
   can live in the app's own folder.
2. For a trial, put an access token in `FYRR_DROPBOX_TOKEN` on the writer.
   Replace it before expiry. For unattended scans, use [offline access](#renew-the-content-token).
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

The writer needs to reach `api.dropboxapi.com` and `content.dropboxapi.com`.

## Renew the content token

**Needs v0.3.0.** The writer can renew the token for the account that reads
the files, even during a long scan. We have tested renewal with a simulated
service only. We have not tested it against a live Dropbox account.

1. Follow the [Dropbox OAuth guide](https://docs.dropboxapi.com/dropbox-api/docs/oauth).
   Request only `files.metadata.read` and `files.content.read`. Include
   `response_type=code` and `token_access_type=offline` in the authorization
   URL and sign in as the account that can read the folder.
2. Exchange the code at [Dropbox's token endpoint](https://www.dropbox.com/developers/documentation/http/documentation#oauth2-token)
   with `grant_type=authorization_code`. Put the returned `refresh_token`
   in `FYRR_DROPBOX_REFRESH_TOKEN` and the app secret in
   `FYRR_DROPBOX_CLIENT_SECRET` on the writer.
3. Replace the `[sources.settings]` block above with this one. Use the app
   key as `client_id`. Leave `api_endpoint` and `content_endpoint` at their defaults.

```toml
[sources.settings.app]
client_id = "your-app-key"
client_secret = { env = "FYRR_DROPBOX_CLIENT_SECRET" }
refresh_token = { env = "FYRR_DROPBOX_REFRESH_TOKEN" }
```

Dropbox lets the writer reuse the same refresh token until revoked. The
writer keeps each access token in memory and renews it before expiry. If
Dropbox returns 401 on a listing or download, the writer renews once and
retries that request. It never writes a replacement credential.

Run `fyrr writer status --sources` after a failure. For `dropbox_token_refused`,
check the app key and secret and repeat authorization if the refresh token
was revoked. If you pasted an access token, replace it. For denied access,
check the scopes and folder permissions. The table and `--json` both show
the next step when known.

## Scope

By default, fyrr reads only files directly in `folder_path`. Start the path with
a slash and leave off the trailing slash. With App Folder access, `/Docs` is
inside the app's folder.

**Needs v0.3.0.** Set `include_subfolders = true` under `[sources.scope]` to
include all folders below `/Docs`, including new ones. To start at the token's
root, omit `folder_path` as well. With App Folder access, this reads the whole
app folder. Replace the scope above with this one.

```toml
[sources.scope]
include_subfolders = true
```

With fixed readers, everyone listed in `readers` can read every indexed file.
Use [synchronized access](#synchronized-access) to respect different folder rights.
If the main account cannot finish listing a folder, the run stops without
deleting documents. For `dropbox_folder_unreadable`, give it full read access
to the subfolder or choose a smaller scope.

## Documents

Each file is one document with an ID such as `dropbox:id:abc`, made from
[Dropbox's own file ID](https://developers.dropbox.com/dbx-file-access-guide). It holds the
file's name and text. Markdown stays as it is. Moving or renaming a file or
folder within the scope keeps the file's ID.

| Field | Value |
| --- | --- |
| `source_type` | `dropbox-file` |
| `project` | The path to the containing folder, or `/` at the root |

A file disappears from fyrr when it leaves the scope or no longer holds any text. If nothing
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

- Each account can make 10,000 requests per walk, including listing pages,
  downloads and retries. Each folder needs at least one request. If downloads
  exhaust the budget (`request_limit`, needs v0.3.0), a content sync can resume
  on the next run.
  Listings, full reads and synchronized access must fit in the budget.
- Each walk can list up to 100,000 entries, including subfolders and skipped
  files. With `include_subfolders = true` (needs v0.3.0), this covers the whole
  tree. A tree can have up to 10,000 folders including the starting folder and
  up to 100 levels below it. For `dropbox_tree_limit`, split the tree into sources.
- A repeated folder ID, an unsafe folder name or a path outside the listed
  folder stops a tree walk with `dropbox_entry_invalid`.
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
  percent sign. It checks `path_lower` using Dropbox's Unicode 4.1 simple lowercase
  mappings. For example, `Σ` maps to `σ`, `İ` to `i` and `ẞ` stays unchanged.
  A file whose path matches only after Unicode case folding goes
  into quarantine. A mismatch after case folding stops the scan.
- If every matching file fails, the run stops before deleting anything. Refused
  credentials, rate limits, outages and incomplete or conflicting listings also
  stop the run.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each reader needs a separate
access token and the same paths to shared files. The content login does
not renew personal tokens. If Dropbox refuses a reader's token in both
passes, the next permissions commit removes that reader's access.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_DROPBOX_ALICE" }
```

To replace Alice's token without changing the profile, [set up encrypted
credentials](../cli.md#store-a-credential) and add this mapping once.

```toml
[writer.credentials]
FYRR_DROPBOX_ALICE = "dropbox-alice"
```

Put Alice's new access token in `FYRR_DROPBOX_ALICE` and run this command.
Repeat before each expiry. The next permissions sync uses the new token.

```sh
fyrr writer credential --name dropbox-alice --from-env FYRR_DROPBOX_ALICE
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:team-docs:alice` to Alice. Groups
and shared links are not read. A new version of a file must be confirmed again for each
person, even when its text is the same.

Each [reader profile](access.md#what-a-run-costs) must download the listed
version in both passes and get the same bytes as the indexer (needs v0.3.0).

With `include_subfolders = true` (needs v0.3.0), a denial for one file or
subfolder leaves that person's other files visible. If Dropbox gives a reader
[traversal rights only](https://docs.dropboxapi.com/dropbox-api/docs/file-access),
fyrr checks their access to folders below it and skips files directly inside it.

At the same path, a mounted shared folder can have a different local `id` in
each account. If either account reports a `shared_folder_id`, both must report
the same one. For other folders, fyrr compares the local IDs.

If either listing omits `no_access` or `traverse_only`, or `sharing_info` is absent
or null, the reader gets no files directly inside that folder. Unless Dropbox
denies access, fyrr still checks for shared subfolders. This works even when
each account has its own private parent folder at the same path.
