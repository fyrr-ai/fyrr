# SMB connector

> **In short**
>
> - **Reads** `.txt`, `.md`, [HTML](README.md#html-files-needs-v030)
>   and [subtitle files](README.md#subtitles-needs-v030) in one
>   folder of an SMB 3 share. You can include
>   [subfolders or the whole share](#read-a-tree-needs-v030) and
>   [PDF and Office files](#pdf-and-office-files).
> - **Leaves out** links and shortcuts. DFS shares do not work.
> - **Needs** an SMB account that may only read, and a server that encrypts.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Give the main SMB account permission to list each folder in scope and read
   its files. Put its password into `FYRR_SMB_PASSWORD` in the writer's
   environment.
2. Turn on SMB encryption at the server. The connector refuses guest sessions and answers that
   are not encrypted.
3. Turn off links that the server follows by itself, such as [`follow symlinks` in
   Samba](https://www.samba.org/samba/docs/current/man-html/smb.conf.5.html#FOLLOWSYMLINKS).
   The connector cannot see them, so they could expose files outside the folder.
4. Add the source, then [try it and publish it](README.md#add-a-source).

This example reads `\\files.example.org\Team\Docs`:

```toml
[[sources]]
id = "smb-team-docs"
type = "smb"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
host = "files.example.org"
port = 445
username = "fyrr"
password = { env = "FYRR_SMB_PASSWORD" }

[sources.scope]
share = "Team"
folder = "Docs"
```

- **`host`** is a DNS name or an IPv4 address.
- **`share`** is a disk share. `IPC$` does not work.
- **`folder`** is one folder name directly under the share. By default, only files
  directly in this folder are read.

Kerberos on Linux needs the packages that
[`smbprotocol` lists](https://github.com/jborean93/smbprotocol#requirements).

## Read a tree (needs v0.3.0)

Add `include_subfolders = true` under `[sources.scope]` to include every folder
below `Docs`, including new folders. To read the whole share, omit `folder` too.
For example, replace the scope above with this one to read all of `Team`.

```toml
[sources.scope]
share = "Team"
include_subfolders = true
```

With fixed readers, everyone listed in `readers` can read every indexed file.
Use [synchronized access](#synchronized-access) to respect different folder rights.

## Documents

Each file is one document. It holds the file's name and its text; Markdown stays as it is.

| Field | Value |
| --- | --- |
| `source_type` | `smb-file` |
| `project` | The share |

The ID is `smb:` and a hash of the file's address. So an edited file keeps its ID, and a
move or rename of a file or its folder gives the file a new ID. After a successful
sync and commit, only the new path remains. Hidden files are read too. A file disappears
from fyrr when it leaves the scope or no longer holds any text. If the folder is empty, see
[An empty folder or prefix](README.md#an-empty-folder-or-prefix).

Content sync checks the file size, change time, last write time and, where available,
the file ID (needs v0.3.0). It skips unchanged indexed files. If the server replaces
the bytes but keeps all these values, use `--full` to read the files again.
The first run after upgrade reads every file once more. With `permissions = "sync"`,
run permissions sync after the content commit to restore access.

## PDF and Office files

Set `include_documents = true` under `[sources.scope]` and install the extra `documents`.
[PDF and Office files](README.md#pdf-and-office-files) says what is read.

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
  credentials, outages and incomplete or conflicting listings also stop the run.
- A single folder may hold up to 100,000 entries, including files that are skipped.
- A file over 16 MiB or `writer.document_max_bytes` goes into quarantine and is not read.
- The connector opens a file so that nobody can write to it at that moment.
- **Needs v0.3.0.** Links and unsafe names, such as a name with a path separator or
  a control character, go into quarantine without opening the file.

### Tree limits (needs v0.3.0)

Each account gets these limits per walk with `include_subfolders = true`.
Exceeding a limit stops the run before any deletions. Choose a smaller scope.

| Limit | Error |
| --- | --- |
| 100,000 entries across the tree, including subfolders and skipped files, excluding `.` and `..` | `invalid_snapshot` |
| 100 folder levels below the selected folder or share | `smb_invalid_listing` |
| 10,000 SMB requests after connecting to the share | `response_limit` |

Opening and closing each folder costs two requests, plus one per listing page
and one to detect the end. With one page per folder, that leaves room for about
2,500 folders before any file reads. Opening and closing a file costs two more, plus one
per read of at most 64 KiB. Unchanged files cost no extra requests during content
sync. [Permissions and members](access.md#what-a-run-costs) each take two walks
per account. File addresses longer than 4,096 bytes after URL encoding go into
quarantine.

If the main account cannot list even one subfolder, the run fails. For example,
an unreadable `lost+found` at the root of an ext4 share stops a whole-share scan.
A partial listing never removes documents. A failed permissions run leaves the
last published rights in place.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs an SMB account of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
username = "alice"
password = { env = "FYRR_SMB_ALICE_PASSWORD" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:smb-team-docs:alice` to Alice.

With `include_subfolders = true`, a person who cannot list a subfolder loses
access to that branch only. A file they cannot open is hidden from them.
Without this setting, the person must be able to list the folder and read every
file the server lists for them or they lose access to the whole source.
Each new version needs confirmation again, even when only its time changed.

[Listing a folder and reading a file](https://learn.microsoft.com/en-us/windows/win32/fileio/file-access-rights-constants)
require rights on different objects. Each profile must open the file with
`FILE_READ_DATA` and read the indexed bytes in both passes.
