# Nextcloud connector

> **In short**
>
> - Set `scope.include_documents = true` for [PDF and Office files](#pdf-and-office-files).
> - Reads UTF-8 `.txt` and `.md` files directly inside one Nextcloud folder.
> - Every fixed reader can search every indexed file, including shared files.

## Setup

1. Choose a Nextcloud account with permission to list the folder and download
   its files. Use a folder whose entire contents all fixed readers may see.
   Fixed grants ignore Nextcloud permissions. Revoking a reader's
   Nextcloud access leaves their access in fyrr unchanged.
2. In the account's personal settings, open **Security** and create an app
   password under **Devices & sessions**. Store it in the writer's environment.
3. Install the `nextcloud` extra as described in
   [shared configuration](README.md#shared-configuration).

## Configuration

Set `api_endpoint` to the trusted HTTPS origin hosting Nextcloud at its root.
Use the user ID from the account's WebDAV path as `username`. The connector
sends Basic credentials only to that origin and refuses redirects. HTTP is
allowed on loopback for local tests.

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

Use a case-sensitive path relative to the user's files, without URL encoding
or leading or trailing slashes. Empty components, `.`, `..`, backslashes,
surrounding whitespace, nonprintable characters and percent escapes are
rejected. The account root and public links are unsupported.

## Documents and limits

Each scan lists the folder with [WebDAV PROPFIND](https://docs.nextcloud.com/server/stable/developer_manual/client_apis/WebDAV/basic.html)
and `Depth: 1`. Nextcloud must return a readable collection and direct entries
with unique paths and IDs. The connector checks the number of files and
subfolders against `nc:contained-file-count` and `nc:contained-folder-count`
before downloading anything. A partial response, an out-of-scope path or an
unreadable entry stops the scan.

Filenames can contain Unicode spaces and literal text such as `%20`.
The title omits surrounding whitespace. The URL uses the exact name.
The connector rejects control characters, path separators and nested
escapes for separators, dots or percent signs.

The connector skips subfolders and other extensions. Extension matching
ignores case. Each download uses `If-Match` with the listed ETag. A changed
ETag or byte count stops the scan. Invalid UTF-8 and oversized documents go
to quarantine. The HTTP limits are
16 MiB per response and 10,000 requests per account and pass.
Files exceeding the response limit or `writer.document_max_bytes` enter
quarantine without a download. A content sync retains the last good revision.

A missing file or one containing only whitespace disappears after two
complete scans agree on the root IDs and the writer commits.

The document contains the filename followed by the original text, including
Markdown syntax. The title is the filename, `project` is the folder and the
source URI is the authenticated WebDAV path without credentials. A rename
within the folder preserves the root ID, `nextcloud:` followed by the
instance-qualified `oc:id`.

## PDF and Office files

In `connectors/`, run `uv sync --locked --extra nextcloud --extra documents`.
Set `include_documents = true` under `[sources.scope]` to extract text from
PDF, DOCX, XLSX and PPTX files. The full image includes both extras.
There is no OCR. Empty extractions remove the document. Invalid files
enter quarantine. A worker startup failure stops the scan.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure the
[identity key and intervals](README.md#shared-configuration).
Keep the primary account and add up to 64 profiles with distinct user IDs,
Nextcloud accounts, app passwords and environment variables.

```toml
[[sources.settings.profiles]]
user_id = "bob"
username = "bob"
app_password = { env = "FYRR_NEXTCLOUD_BOB_PASSWORD" }
```

Verify who owns each account before linking a token such as
`usr:profile:nextcloud-team-docs:bob` in the directory. An incorrect
binding can expose private files.

Permission and member syncs compare two passes with the primary account
and each available reader. The folder and filename must match under each
account's WebDAV root. A reader needs the same file ID, ETag and rendered
content as the primary and indexed revision. A new ETag requires fresh
proof even when the text stays the same. Only readers with a matching file
appear as members.

A missing personal password or failed personal scan excludes that reader.
An empty profile list grants nobody access. A successful permission sync
and commit can revoke access before a content deletion. Failed primary reads, reused
passwords or inconsistent results can stop the run and leave prior grants
in effect.
