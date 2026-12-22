# SMB connector

> **In short**
>
> - Set `scope.include_documents = true` for [PDF and Office files](#pdf-and-office-files).
> - Reads UTF-8 `.txt` and `.md` files directly inside one folder on an
>   encrypted SMB 3 disk share.
> - Every fixed reader can search every indexed file. Choose [synchronized
>   access](#synchronized-access) to check each reader's SMB account.

## Setup

1. Select a dedicated folder whose contents all readers may see. Grant the
   SMB account list and read access only. Removing an individual reader's
   SMB permissions does not revoke that reader's fixed access in fyrr.
2. Use a trusted server with SMB encryption and authenticated sessions.
   After authentication the connector requires encrypted responses, including
   the connection to the share. Verify that the deployment supports the
   server's authentication method. Kerberos on Linux needs additional
   system and Python dependencies.
   Disable server-side link traversal, including
   [follow symlinks on Samba](https://www.samba.org/samba/docs/current/man-html/smb.conf.5.html#FOLLOWSYMLINKS).
   A server that silently resolves links can expose files outside the folder.
3. Install the `smb` extra as described in
   [shared configuration](README.md#shared-configuration) and set
   `FYRR_SMB_PASSWORD` in the writer's environment.

## Configuration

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

This example reads `\\files.example.org\Team\Docs`. Use a DNS name or IPv4
address and a TCP port (default `445`). Specify a single folder name directly
under the share. The share root, nested paths and `IPC$` are unsupported.

## Documents and limits

Each scan opens a fresh [SMB session](https://pypi.org/project/smbprotocol/)
and enumerates the folder to completion. The connector refuses guest sessions,
DFS shares, client-side symlink redirects and reported reparse points. It
rejects names with a character below U+0020 or any of `/ \ : * ? " < > |`,
duplicate entries and listings over 100,000 entries including directories and
unrelated files. A failed listing, denied read, short read or detected change in size or
timestamps stops the scan. Deletion requires two complete scans that agree on
the remaining IDs.

Extension matching ignores case. The connector skips subdirectories and
includes hidden files with matching extensions. It opens files for shared
reading only, which can conflict with concurrent writes. Invalid UTF-8 and
oversized documents go to quarantine. Files larger than
`writer.document_max_bytes` or 16 MiB go to quarantine without reading
their contents.

The title is the filename, followed in the document by the original text
including Markdown syntax. The project is the share. The root ID combines
`smb:` with the SHA-256 digest of the credential-free, percent-encoded
`smb://host:port/share/folder/filename` URI. Editing the file preserves its
ID. Renaming it creates a new ID and removes the old one after confirmation.

## PDF and Office files

Install `fyrr-connectors[smb,documents]` and set `include_documents = true`
under `[sources.scope]` for PDF, DOCX, XLSX and PPTX. A PDF needs a text
layer. Empty or whitespace-only text, including an empty extraction,
removes the previous document. Invalid files, parser timeouts (20 seconds)
and Linux CPU limit violations go to quarantine. A parser startup failure
or unexpected exit stops the scan.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
account and configure up to 64 personal accounts. Use distinct usernames,
passwords and environment variables for all accounts. Verify the owner of
each stable `user_id` and link the corresponding token in the directory.
For this source, Alice's token is `usr:profile:smb-team-docs:alice`.

```toml
[[sources.settings.profiles]]
user_id = "alice"
username = "alice"
password = { env = "FYRR_SMB_ALICE_PASSWORD" }
```

Member and permission runs repeat the primary and personal scans twice.
Each reader needs permission to list the folder and read all matching
files returned to that account. A denied login, missing personal password,
incomplete listing or denied file read excludes that reader from the whole
source for the pass. A primary read failure stops the run and previous
grants can remain in effect.

The file size, change time, last write time, text and metadata must match
the indexed revision. A replacement needs a new permission proof even
when only the timestamps changed. Only readers with a matching file appear
as members. An empty profile list grants nobody access. Run members and
permissions syncs and commit after changing a binding.
