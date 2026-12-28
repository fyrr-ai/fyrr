# Google Drive connector

## Share a folder with the service account

**Needs v0.3.0.** To search a team's folder without domain-wide delegation,
use a dedicated service account and choose who can search its files in fyrr.
A daily test reads a Google Doc from Google Drive this way
([what this means](README.md#all-connectors)).

1. Enable the Google Drive API in your Google Cloud project. [Create a service
   account and a JSON key](https://developers.google.com/workspace/guides/create-credentials).
   Copy the `client_email` address from the key. If you saved the key as
   `fyrr-key.json`, set it in the writer's environment with
   `export FYRR_GDRIVE_SERVICE_ACCOUNT="$(cat fyrr-key.json)"`.
2. In Drive, share the folder or individual files with that address as a
   **Viewer**. The account can read files in subfolders too.

Add this source and replace `grp:team` with your readers. Leave out `owners`
and `admin_email`. Then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "drive"
type = "google-drive"
permissions = "fixed"
readers = ["grp:team"]

[sources.settings]
service_account = { env = "FYRR_GDRIVE_SERVICE_ACCOUNT" }
```

**Every listed reader can search every indexed file**, even if they cannot
open it in Drive. By default this includes files shared separately with the
account. To restrict the source to one folder, set `folders = ["FOLDER_ID"]`
under `[sources.scope]`. Use the ID after `/folders/` in its Drive URL.

fyrr reads Google Docs, Sheets and Slides by default. You can add uploaded
[CSV and plain text files](#csv-and-plain-text-needs-v030), PDF and Office files.
It skips shortcuts, images, speaker notes and other file types.

The writer [renews access tokens](https://developers.google.com/identity/protocols/oauth2/service-account)
with the same key during a scan. With `sync`, it acts as Workspace users and
the administrator. You do not store personal access tokens.

## Read a whole Google Workspace

To follow each person's Drive permissions, use `permissions = "sync"`.
This needs domain-wide delegation so fyrr can read the Workspace directory.
This mode has only been tested against an imitation of Google Drive, so start
with test data.

1. Create a service account and set the key as above. Enable the Drive API
   and the Admin SDK API.
2. In the Google Admin console, give the service account
   [domain-wide delegation](https://support.google.com/a/answer/162106) with these scopes:

   | Scope | Needed for |
   | --- | --- |
   | `https://www.googleapis.com/auth/drive.readonly` | Both modes |
   | `https://www.googleapis.com/auth/admin.directory.user.readonly` | `sync` |
   | `https://www.googleapis.com/auth/admin.directory.group.readonly` | `sync` |

3. For `sync`, choose an administrator who has the [Drive and Docs
   privilege](https://developers.google.com/workspace/drive/api/guides/manage-shareddrives#manage-administrators).
   The connector reads the directory and the members of shared drives in their name.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "drive"
type = "google-drive"
permissions = "sync"            # or "fixed" with readers

[sources.intervals]             # leave out with "fixed"
permissions = "15m"
members = "15m"

[sources.settings]
service_account = { env = "FYRR_GDRIVE_SERVICE_ACCOUNT" }
admin_email = "admin@example.com"

[sources.scope]
my_drive = true
shared_drives = ["*"]
owners = []
folders = []
extensions = ["gdoc", "gsheet", "gslides"]
```

| Key | Meaning |
| --- | --- |
| `settings.admin_email` | The administrator from step 3. Only for `sync` |
| `scope.my_drive` | Read files shared from My Drive with the service account, or files owned by the listed users. On by default |
| `scope.shared_drives` | Shared drive IDs. By default (`["*"]`) include files from any accessible shared drive. `[]` excludes them |
| `scope.owners` | Addresses of people to act as. Omitted or empty means the service account itself with `fixed` and every active user with `sync` |
| `scope.folders` | IDs of folders: only files beneath them are read. Empty means everywhere |
| `scope.shared_with_me` | Read files too that others shared with an owner. Only for `fixed`, off by default |
| `scope.extensions` | Types to read: `gdoc`, `gsheet`, `gslides`, `pdf`, `docx`, `xlsx`, `pptx`, `csv`, `txt`. By default the first three |

## CSV and plain text (needs v0.3.0)

To search uploaded files too, add `csv` or `txt` to `extensions` under
`[sources.scope]`. Keep the types you already read. For example, to keep
the defaults and add both, set `extensions = ["gdoc", "gsheet", "gslides", "csv", "txt"]`.
Neither type needs the `documents` extra.

fyrr uses the MIME type reported by Drive. `csv` reads `text/csv` and
`application/csv`. `txt` reads `text/plain`. Both use UTF-8 with an optional
byte order mark. Each file keeps its original text, including CSV quotes
and line breaks. When checking for empty files, fyrr treats commas, semicolons,
tabs and pipes as separators. A CSV with only blank cells counts as empty.

**Already indexed a drive?** Upgrading alone leaves the scope unchanged.
After widening it, a normal sync picks up new and changed files. To include
older files too, run `fyrr writer sync drive --full && fyrr writer commit` once.
This lists the source again and, with `sync`, reads permissions again.
It skips downloads and embedding for unchanged documents already indexed.
Each new upload normally takes one download and one version check. Multiple
edits can trigger extra requests. With embeddings enabled, the new text also
costs tokens.

## Documents

Each file is one document. Its ID is the Drive file ID.

| Field | Value |
| --- | --- |
| `source_type` | `google-doc`, `google-sheet`, `google-slides`, or `google-drive-` with `pdf`, `docx`, `xlsx`, `pptx`, `csv` or `txt` |
| `author` | The owner's e-mail address, or that of whoever changed the file last |
| `project` | The shared drive's name when the service account or delegated user is a member |
| `created_at`, `updated_at` | When the file was created and last changed |

- **Docs** are split at their headings.
- **Sheets** give one section for each group of rows of a sheet, up to 16 KiB. Each group
  repeats the header row. A row too long to fit beside the header stands alone, without it.
- **Slides** give one section for each slide.
- **Uploaded PDF and Office files** need the `documents` extra and their types in
  `extensions`. [PDF pages and DOCX headings](README.md#pdf-and-office-files) start
  new sections (needs v0.3.0). The upgrade does not download unchanged uploads or
  embed them again. The next edit picks up the new layout, with an embedding per
  new record if you use vectors.
- **XLSX, PPTX, CSV and plain text uploads** give one section per file.
- **The file's name** can be searched too. A file without any text is not published.

**Sync counts (needs v0.3.0).** A complete listing reports how many files in scope
it [found](../cli.md#sync-sources). **Without text** counts files that yielded only
whitespace or no text on the last content read. A changes-only read counts
only files it checked. The next commit removes any old
text. For a scan, add a text layer with OCR, then sync and commit again.

### When changes arrive

| What changed | When fyrr follows |
| --- | --- |
| A new or edited file | The next content sync |
| The service account loses access to a file or folder | The next complete listing and commit remove files it can no longer read. Listings run daily by default |
| Who can read a file with `sync` | The next permissions run. The text is not read again |
| A file in the trash | The next content sync |
| A file deleted for good, or moved out of the scope | The next complete listing, once a day by default |
| A suspended user | The next complete listing removes the files of their My Drive |

## Permissions

With `sync`, fyrr reads who each file is shared with:

| How the file is shared | Who reads it in fyrr |
| --- | --- |
| With a person, in any role | That person: `usr:<e-mail>` |
| With a group | The members of the group: `grp:<e-mail>` |
| With everybody in the domain, who can find it by search | Everybody in the domain: `grp:domain:<domain>` |
| With everybody in the domain who has the link, or with anybody who has it | Nobody, because a link is no invitation |
| With a deleted account, with an expiry date, or only for the published view | Nobody |
| Through a shared drive | The members of the drive, when Google shows that all of them can open the file. Otherwise only people with whom the file itself is shared |

People connect by themselves: somebody who signs in to fyrr with their Workspace address
needs no link. A suspended or archived user reads nothing, and an address from another
domain belongs to nobody.

### Shared drive settings (needs v0.3.0)

[Drive settings](https://support.google.com/a/users/answer/12380484) also apply
to shares on files and folders. With `sync`, the next permissions run checks
unchanged files again when a restriction changes. It reads permissions without
downloading the text.

- **Members only.** A file that inherits the drive uses its membership. In a
  limited-access folder, the same person or group must have both a share on
  the file or folder and a membership on the drive. A share to a person and
  membership through a different group do not establish that match.
- **Organization only.** fyrr checks the administrator's list of drives and
  the active Workspace directory. Only local users, groups and domains
  qualify. An account link alone does not establish membership. If fyrr
  cannot confirm the drive belongs to this organization, nobody gets access.
  If the group list is unavailable, group shares wait for a successful read.

Both restrictions apply together. When Google omits a setting, fyrr treats it
as enabled. Changes to membership or directory eligibility can also cause a
new permissions read of the affected drive.

### Keep a manager of every shared drive in scope

Google shows who may open a file [only to people who can edit
it](https://developers.google.com/workspace/drive/api/guides/ref-roles). The connector
reads a shared drive as one of its members among the `owners`, or among all active users
when `owners` is empty. These are the members in scope. When Google refuses to show that
person the list, it asks as a manager of the drive, or else as an editor. Without a
manager in scope, some files have no readers:

- **With an editor in scope:** files in folders with [limited
  access](https://developers.google.com/workspace/drive/api/guides/limited-expansive-access).
- **With viewers only:** every file that is new or changed. A file that does not change
  keeps the readers it had.

After you add a manager, the next permissions run reads the whole drive again, with one
request for each file. Maintenance may have removed the text of files that nobody could
read. Bring it back once:

```sh
fyrr writer sync drive && fyrr writer commit
fyrr writer sync drive --kind content --full && fyrr writer commit
```

Two more cases:

- Files in a folder with limited access that the reading member cannot open are not
  indexed at all.
- A drive that belongs to another organization does not show its members. Only people with
  access to the file itself, or to a folder above it, find it when both drive
  settings allow it.

With `fixed`, you can still use delegation to read as specific people.
List their addresses in `owners` and grant the `drive.readonly` scope.
The configured `readers` apply to every file.

## Limits

**Needs v0.3.0.** If Google refuses one person's Drive before the first page, the
content sync sets it aside and continues with the other drives. An unreadable file,
a download that Google marks as partial, a file over its download quota or an export
that keeps failing goes into quarantine.

With both `fixed` and `sync`, readers keep the last good version. With `sync`, changes
to who may read it still come from the permissions run. A complete listing
(`intervals.reconcile`, daily by default) includes the file while Google lists it.

The next **content sync** retries the file by ID even without an edit. It keeps
following new changes. If nothing changes, the retry skips duplicate quarantine
entries even when Google returns the files in a different order.

If the failed IDs do not fit in the cursor, the next content sync lists the
affected drives again from the latest change token. It skips exports of versions
already indexed. This fallback can report the same failures again, as can retries
that exceed the connector's memory budget.

`writer sync` counts these entries in `quarantined`. `writer status` counts them under
`document_invalid`. A refused drive counts once, since Google gave no file IDs.

- Google exports a document of up to 10 MB. A larger one goes into quarantine.
- CSV and plain text uploads must fit the [response size limit](README.md#what-every-connector-does).
  Both the download and the indexed text including the file name must fit
  [`writer.document_max_bytes`](../reader-writer.md#document-size).
  Invalid UTF-8 and binary control characters also send the file to quarantine.
- A workbook may have 20 million cells.
- A refused credential, an account rate limit or an outage stops the run. With
  `fixed`, Google can refuse the credential for a suspended owner (`invalid_grant`).
  A connection that keeps breaking during a download also stops the run because
  the connector cannot tell whether the service is down.
- A missing or contradictory page stops the run. A partial permissions list could
  give someone access, and a partial listing could delete files. Both runs must
  read every drive.
- The complete listing covers up to 200,000 files for the whole source. Above that it
  fails with `google_drive_aggregate_limit`. Files that were deleted for good or moved out
  of the scope then stay in the index. Split a larger source by `owners` or shared drives.
- With `sync`, all users, groups and memberships of the directory together may take 16 MiB as
  stored. Each user counts once more in their domain. Above that, the members run fails with
  `google_drive_aggregate_limit`, and the last published members stay in force. Splitting the
  source does not help.

A sync [names the error](README.md#when-a-connector-fails) after `provider_failure`.

| Error | What it means and what to do |
| --- | --- |
| `google_drive_sync_requires_directory_delegation` | Set `admin_email` and grant domain-wide delegation for the directory and Drive scopes above, or use `fixed` with `readers` |
| `google_drive_owner_invalid` | Remove blank addresses from `owners` |
| `google_drive_shared_with_me_requires_fixed_permissions` | `shared_with_me` works only with `fixed`. Google does not show reliably who else may open such a file |
| `google_drive_file_changed` | Google returned a different file ID after a download. The connector cannot tell which file it read |
| `google_drive_listing_invalid` | Google returned an incomplete or inconsistent list. Retry the run |
| `google_drive_no_readable_items` | Google refused every drive, or all attempted files failed and none were indexed. Check Drive access and file formats |
| `google_drive_cursor_too_large` | The source follows too many people and drives. Split it into several with different `owners` |
