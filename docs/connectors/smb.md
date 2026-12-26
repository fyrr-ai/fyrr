# SMB connector

> **In short**
>
> - **Reads** the `.txt` and `.md` files directly in one folder of an SMB 3 share, and
>   [PDF and Office files](#pdf-and-office-files) if you turn them on.
> - **Leaves out** subfolders and links. DFS shares do not work.
> - **Needs** an SMB account that may only read, and a server that encrypts.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Choose a folder directly under a share. Give an SMB account the right to list it and to read
   its files, nothing more. Put its password into `FYRR_SMB_PASSWORD` in the writer's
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
- **`folder`** is one name. The root of the share, a nested path and `IPC$` do not work.

Kerberos on Linux needs the packages that
[`smbprotocol` lists](https://github.com/jborean93/smbprotocol#requirements).

## Documents

Each file is one document. It holds the file's name and its text; Markdown stays as it is.

| Field | Value |
| --- | --- |
| `source_type` | `smb-file` |
| `project` | The share |

The ID is `smb:` and a hash of the file's address. So an edited file keeps its ID, and a
renamed one is a new document. Hidden files are read too. A file disappears from fyrr when
it leaves the folder or no longer holds any text. If nothing at all is left in the folder, see
[An empty folder or prefix](README.md#an-empty-folder-or-prefix).

Content sync checks the file size, change time, last write time and, where available,
the file ID (needs v0.3.0). It skips unchanged indexed files. If the server replaces
the bytes but keeps all these values, use `--full` to read the files again.
The first run after upgrade reads every file once more. With `permissions = "sync"`,
run permissions sync after the content commit to restore access.

## PDF and Office files

Set `include_documents = true` under `[sources.scope]` and install the extra `documents`.
[PDF and Office files](README.md#pdf-and-office-files) says what is read.

## Limits

- **Needs v0.3.0.** If a file cannot be opened, changes during the read or cannot
  be parsed, fyrr puts it in [quarantine](../architecture.md#terms) and continues.
  The file stays in the listing. Quarantine grants no new access.
  After a completed scan, the next content sync retries failed files, including
  up to 251 whose listed version still matches the index. If more fail under
  the same version or a scan stops early, run `--full` to recheck them all.
- If every matching file fails, the run fails before deleting anything. Refused
  credentials, outages and incomplete or conflicting listings also stop the run.
- The folder may hold up to 100,000 entries, counting files that are not read.
- A file over 16 MiB or `writer.document_max_bytes` goes into quarantine and is not read.
- The connector opens a file so that nobody can write to it at that moment.
- **Needs v0.3.0.** Links and unsafe names, such as a name with a path separator or
  a control character, go into quarantine without opening the file.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs an SMB account of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
username = "alice"
password = { env = "FYRR_SMB_ALICE_PASSWORD" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:smb-team-docs:alice` to Alice.

The person must be able to list the folder and to read every file that the server lists for
them. One file that they may not open costs them the whole source. A new version of a file must
be confirmed again for each person, even when only its time changed.

[Listing a folder and reading a file](https://learn.microsoft.com/en-us/windows/win32/fileio/file-access-rights-constants)
require rights on different objects. Each profile must open the file with
`FILE_READ_DATA` and read the indexed bytes in both passes.
