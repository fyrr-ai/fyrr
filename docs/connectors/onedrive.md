# OneDrive connector

> **In short**
>
> - Set `scope.include_documents = true` for [PDF and Office files](#pdf-and-office-files).
> - Reads UTF-8 `.txt` and `.md` files directly inside one OneDrive folder.
> - Sync effective access for selected Microsoft Entra users or use fixed readers.
> - Every fixed reader can search every indexed file, including files with
>   individual sharing restrictions.

## Setup

1. Choose [delegated access checks](#delegated-access-checks) or a fixed
   reader list. In fixed mode, choose a folder whose entire contents all
   readers may see. Revoking a reader's OneDrive access does not change
   that list in fyrr.
2. Obtain a Microsoft Graph token with delegated
   [`Files.Read`](https://learn.microsoft.com/en-us/graph/api/driveitem-list-children?view=graph-rest-1.0)
   for the signed-in user's own files. For files shared with a work or school
   account, use delegated
   [`Files.Read.All`](https://learn.microsoft.com/en-us/graph/permissions-reference#filesreadall).
   The account must have access to the folder. Set the token in the writer's
   environment and replace it before expiry. The connector does not refresh it.
3. [Look up the folder](https://learn.microsoft.com/en-us/graph/api/driveitem-get?view=graph-rest-1.0)
   with the same account, for example `GET /v1.0/me/drive/root:/Engineering/Guides`.
   Use the folder's `id` as `folder_id` and its `parentReference.driveId` as
   `drive_id`. Copy both IDs without URL encoding. For personal accounts,
   Graph may return the same 16-digit hexadecimal drive ID in different
   cases. The connector uses lowercase for that ID. Folder IDs and other
   drive IDs remain case-sensitive.

## Configuration

Install the `onedrive` extra as described in [shared configuration](README.md#shared-configuration).
`settings.api_endpoint` defaults to `https://graph.microsoft.com`. Any override
receives all configured bearer tokens. Use a trusted HTTPS origin. Plain HTTP
is restricted to loopback tests.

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

## Delegated access checks

For `permissions = "sync"`, set the [identity encryption key](README.md#shared-configuration).
Provide a primary read token and a delegated token for each reader to check.
Use distinct environment variables and token values for all accounts.
Use a work or school account with an Entra object ID. Each profile needs
the delegated file scope for its own or shared files as described above,
plus permission to read its own
[Graph profile](https://learn.microsoft.com/en-us/graph/api/user-get?view=graph-rest-1.0).
Confirm that `GET /v1.0/me?$select=id,accountEnabled` returns the configured
lowercase ID exactly and a Boolean `accountEnabled` of `true`. Missing or
disabled accounts get no access. Choose fixed readers for personal accounts.

```toml
[[sources]]
id = "engineering-guides-sync"
type = "onedrive"
permissions = "sync"

[sources.intervals]
permissions = "15m"

[sources.settings]
access_token = { env = "FYRR_ONEDRIVE_TOKEN" }

[[sources.settings.profiles]]
user_id = "44444444-4444-4444-8444-444444444444"
access_token = { env = "FYRR_GRAPH_READER_TOKEN" }

[sources.scope]
drive_id = "b!ExampleDriveId"
folder_id = "01EXAMPLEFOLDERID"
```

Map each verified user to `usr:graph:<host>:<user-id>`. The host is the
lowercase Graph API host with any explicit port. Repeat the profile table
for up to 64 users. The primary token grants no access on its own.
An empty profile list grants nobody access.

With profiles configured, each members or permissions sync reads the source
under the primary token and repeats the scan for every available profile,
including downloads. This works best for small groups.
A profile receives access only to documents it can read
with the same `eTag`, text and metadata as both the primary account and the
index. A new `eTag` requires fresh proof even if the text is unchanged.
Only users with a match appear as members. The connector does not create
anonymous, group or sharing-link grants. It checks access inherited through
groups by reading the actual documents. Two scans must agree. A missing or
rejected personal token, denied download or malformed delegated scan excludes
that profile. Primary scan errors or inconsistent grants stop the sync. Prior
grants can remain until the next successful permissions sync and commit.

## Documents and limits

Each `onedrive-file` has the root ID `onedrive:<drive-id>:<item-id>`, which
[stays the same on rename](https://learn.microsoft.com/en-us/graph/onedrive-addressing-driveitems).
The file name precedes the original text, including Markdown syntax. The
folder ID becomes `project`, `webUrl` links to the file and
`lastModifiedDateTime` becomes `updated_at`. Extensions are case-insensitive.
Subfolders, shortcuts to remote items, packages and other file types are skipped.

Each scan lists the folder and [downloads each matching file](https://learn.microsoft.com/en-us/graph/api/driveitem-get-content?view=graph-rest-1.0)
within the size limit. The connector follows at most one HTTPS redirect to a
subdomain of `sharepoint.com` or `files.1drv.com`, or to the exact host
`my.microsoftpersonalcontent.com`. It never forwards the token on that hop.
After each download it reads the [item metadata](https://learn.microsoft.com/en-us/graph/api/resources/driveitem?view=graph-rest-1.0)
again. A changed parent, item ID, size, `eTag` or malware mark stops the scan.
The downloaded bytes need not match the listed size: SharePoint can rewrite a
file on download.
A download over the size limit goes to quarantine.
Continuations must stay on the same origin and folder collection. Each folder
scan allows 100,000 listed items and 10,000 requests including downloads,
redirects and retries.
A redirected download and the metadata check use three requests per file.
Leave room for listing pages and retries.
A file moved out of the folder or left empty disappears after two complete
scans that both leave it out and a writer commit.

Files larger than 16 MiB or `document_max_bytes` skip download and enter
[quarantine](../architecture.md#terms), as do files with invalid UTF-8.
The document limit includes the file name and separators. A content sync
retains the last good revision. A permission sync can revoke access to it.

A file that Microsoft marked with the
[`malware` facet](https://learn.microsoft.com/en-us/graph/api/resources/malware?view=graph-rest-1.0)
enters quarantine too and is never downloaded. With fixed readers, a version
indexed before the mark stays searchable. With `permissions = "sync"`, the next
permissions sync and commit take it from every reader. Without the mark the
file is read again. A file whose download Microsoft refuses without this mark
still stops the scan.

## PDF and Office files

In `connectors/`, run `uv sync --locked --extra onedrive --extra documents`.
Set `include_documents = true` under `[sources.scope]` to extract text from
PDF, DOCX, XLSX and PPTX files. The full image includes both extras.
There is no OCR. Empty or whitespace-only text removes the document.
Corrupt files enter quarantine. A worker startup failure stops the scan.
