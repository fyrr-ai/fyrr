# Dropbox connector

> **In short**
>
> - Set `scope.include_documents = true` for [PDF and Office files](#pdf-and-office-files).
> - Reads UTF-8 `.txt` and `.md` files directly inside one Dropbox folder.
> - Every fixed reader can search every indexed file, including private files.

## Setup

1. Create a [Dropbox app](https://www.dropbox.com/developers/apps) with
   `files.metadata.read` for [listing](https://docs.dropboxapi.com/dropbox-api/api-reference/user-endpoints/files/list-folder)
   and `files.content.read` for [downloads](https://docs.dropboxapi.com/dropbox-api/api-reference/user-endpoints/files/download).
   Prefer App Folder access if the files can live under the app's own folder.
2. Put the OAuth access token in the writer's environment. Replace it before
   expiry. The connector does not refresh tokens. If the primary token expires,
   permission updates stop and previous grants can remain in effect.
3. Choose a folder whose **entire contents** all configured readers may see.
   In fixed mode, every reader has the same access. It does not import
   Dropbox permissions. Revoking a reader's Dropbox access leaves their
   access in fyrr unchanged.

## Configuration

Install the `dropbox` extra as described in [shared configuration](README.md#shared-configuration).
Set `folder_path` relative to the token's root, starting with `/`. For App
Folder access, `/Docs` means the `Docs` folder inside the app folder. The root
itself, trailing slashes and `.` or `..` path components are refused.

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

By default, the connector lists files at `https://api.dropboxapi.com` and
downloads them from `https://content.dropboxapi.com`. A custom
`settings.api_endpoint` receives both requests and the bearer token. Use
only a trusted HTTPS origin. HTTP is accepted only on loopback. The connector
refuses redirects.

## Documents and limits

Each `dropbox-file` contains the filename followed by the file's text.
Markdown stays intact. The configured folder becomes `project`. The root ID
and source URI use the stable [Dropbox file ID](https://developers.dropbox.com/dbx-file-access-guide),
for example `dropbox:id:abc`. Renaming a file in the folder keeps its ID.
The URI identifies the file without creating a shared link.

The path is relative to each token's default root. The connector does not
select another team namespace. The returned `path_lower` must match the
configured folder and filename lowercased in Python. A difference in Unicode
case handling can stop the scan, including for a skipped file.

Each scan follows folder pages and downloads eligible files by ID. Extensions
are case-insensitive. Subfolders, symlinks and files requiring export are
excluded. The downloaded file's ID, parent path, name, revision and byte
count must match the listing. A mismatch stops the scan. Moves out of the folder, deletions
and files with no usable text remove the previous document after two
complete scans agree on the remaining IDs and the writer commits.

The response limit is 16 MiB per request. A scan allows up to 10,000 requests including retries.
Each folder page and each download counts as a request. Each account can
list up to 100,000 entries per scan, including skipped files and folders.
Invalid UTF-8 and oversized documents go to quarantine. Files above the
response limit or `writer.document_max_bytes` skip the download and go to
quarantine. The filename and separators count toward the text limit.

## PDF and Office files

Install both extras with `uv sync --locked --extra dropbox --extra documents`
in `connectors/` and set `include_documents = true` under `[sources.scope]`.
PDF, DOCX, XLSX and PPTX files use the same isolated extractor as Google
Drive. PDFs need a text layer. Empty output removes the document. Rejected
files and timeouts go to quarantine. An unexpected parser failure stops
the primary scan for retry.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token. Add one profile per reader with a unique, stable user ID and a
separate personal OAuth token. Each token must resolve the same folder path.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_DROPBOX_ALICE" }
```

Verify that Alice owns the token before linking
`usr:profile:team-docs:alice` to her in the directory. A wrong binding
can expose private files. Dropbox groups and shared links are not imported.

With profiles configured, permission and member runs scan the folder twice
as the primary account and each available reader. The grants must agree.
A reader must see the same file ID, Dropbox revision, metadata and extracted
text as the primary account and the indexed version. New revisions need
fresh proof even when the text stays the same. Only readers with at least
one matching document appear as members.

A missing personal token or failed personal scan excludes that reader from
the entire pass. An empty profile list grants nobody access. A successful
permission sync and commit can revoke access before a content deletion.
A failed primary scan, reused credentials or inconsistent grants can stop
the run and leave earlier grants in effect.
