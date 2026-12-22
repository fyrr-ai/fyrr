# Box connector

> **In short**
>
> - Indexes UTF-8 `.txt` and `.md` files directly inside one Box folder.
> - Set `scope.include_documents = true` for [PDF and Office files](#pdf-and-office-files).
> - Give all fixed readers the same files or [check each reader's access](#synchronized-access).

## Setup

1. Use a dedicated Box account that can list the folder and download its
   files. Grant the app the [read scope](https://developer.box.com/guides/api-calls/permissions-and-errors/scopes)
   (`root_readonly`). Supply a Box access token through the writer's
   environment and replace it before expiry. The connector does not refresh it.
2. Open the folder in Box. For `https://app.box.com/folder/123456789`, set
   `folder_id = "123456789"`. The connector requires a positive ID. Box
   resolves the root ID `0` relative to the token's account, so changing the
   account could change the scope.
3. For `permissions = "fixed"`, choose readers who may see all files in
   that folder. Revoking access in Box leaves fixed readers' access in
   fyrr unchanged.

## Configuration

Install the `box` extra as described in [shared configuration](README.md#shared-configuration).
`settings.api_endpoint` defaults to `https://api.box.com`. Any override
receives the account tokens. Use only a trusted HTTPS origin. HTTP is
allowed for local tests on loopback.

```toml
[[sources]]
id = "engineering-docs"
type = "box"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_BOX_TOKEN" }

[sources.scope]
folder_id = "123456789"
```

## Documents and limits

Each `box-file` has the root ID `box:<folder-id>:<file-id>`. Renaming a file
keeps its ID. The file name precedes the original text, including Markdown
syntax. The source link opens the file in Box. The folder ID becomes
`project` and `modified_at` becomes `updated_at`. Extensions are case-insensitive.
Subfolders, web links, comments and other formats are excluded.

Each scan [lists folder items](https://developer.box.com/reference/get-folders-id-items)
until Box returns a null [next marker](https://developer.box.com/guides/api-calls/pagination/marker-based).
If the last marker is missing or empty, the page must include its limit. The connector makes
one extra request for the folder's total count and checks it against all
listed items, including folders and skipped files. A mismatch stops the scan.

The connector checks each selected file's parent and [downloads the listed
version](https://developer.box.com/reference/get-files-id-content). It follows
one [download redirect](https://developer.box.com/guides/downloads/file) to
an HTTPS subdomain of `boxcloud.com` without forwarding the token. A repeated
marker, partial response, failed download or byte count mismatch stops the scan.

Each pass allows 100,000 folder items and 10,000 requests per account,
including downloads, redirects and retries. With one redirect per download,
even 5,000 files exceed this budget once the listing is included.
The input file and indexed text
must each fit the smaller of `document_max_bytes` and 16 MiB. Invalid UTF-8
and oversized files enter quarantine. A content sync retains the last good
revision. A successful permission sync can revoke access to it.

A file that moves out of scope, changes to an unsupported extension or
contains only whitespace disappears after two complete scans that both
leave it out and a writer commit.

## PDF and Office files

Install both extras with `uv sync --locked --extra box --extra documents`
in `connectors/`. Set `include_documents = true` under `[sources.scope]` to
extract PDF, DOCX, XLSX and PPTX text. The full image includes both extras.
There is no OCR. A successful extraction with no text removes the document.
Corrupt files enter quarantine. A worker startup failure stops the scan.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure the
[identity key and intervals](README.md#shared-configuration). Keep the
service account token. Add up to 64 profiles, each with a unique, stable
user ID and its own Box token. Use distinct environment variables and token
values for all accounts.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_BOX_ALICE_TOKEN" }
```

Verify token ownership before linking `usr:profile:engineering-docs:alice`
to Alice in the directory. A wrong binding can expose restricted files.

With profiles configured, permission and member runs scan the folder twice
as the service account and each available reader. Both passes must agree.
A reader gets only files whose Box version, extracted text and indexed
metadata match the service account's view and the indexed revision. A new
file version needs a fresh grant even if the text is unchanged. Only readers
with at least one match appear as members.

A missing personal token or failed personal scan excludes that reader from
the entire pass. An empty profile list grants nobody access. A successful
permission sync and commit can revoke access before content deletion.
A failed service account read, shared tokens or inconsistent grants can
stop the run and leave previous grants in effect.
