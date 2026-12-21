# Azure Blob Storage connector

> **In short**
>
> - Set `scope.include_documents = true` for [PDF and Office files](#pdf-and-office-files).
> - Reads UTF-8 `.txt` and `.md` blobs under one container prefix, including subpaths.
> - Choose fixed readers or [verify each reader's access](#synchronized-access) with their own token.

## Setup

1. Grant the writer's Microsoft Entra identity [Storage Blob Data Reader](https://learn.microsoft.com/en-us/azure/storage/blobs/assign-azure-role-data-access)
   on the container. The connector needs permission to list and read blobs.
2. Put an [Azure Storage OAuth access token](https://learn.microsoft.com/en-us/rest/api/storageservices/authorize-with-azure-active-directory)
   for `https://storage.azure.com/` in the writer's environment. Supply the
   token without the `Bearer` prefix. Replace it before expiry. The connector
   does not refresh tokens.
3. For fixed access, choose a prefix whose contents all readers may see.
   In fixed mode, every reader has the same access. Revoking a reader's
   access in Azure leaves their access in fyrr unchanged.

## Configuration

Install the `azure-blob` extra as described in [shared configuration](README.md#shared-configuration).
Set `api_endpoint` to the storage account's HTTPS Blob service origin without
a path, query or trailing slash. This origin receives the bearer token for
both listing and download requests. The connector refuses redirects.

For local [Azurite](https://github.com/Azure/Azurite#production-style-url)
tests, use an HTTPS origin such as `https://devstoreaccount1.blob.localhost:10000`
with a trusted local certificate and an emulator-only token. The account in
the listing's endpoint path must match the account in the local hostname.
Keep the account out of the configured path.

```toml
[[sources]]
id = "azure-blob-team-docs"
type = "azure-blob"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
api_endpoint = "https://example.blob.core.windows.net"
access_token = { env = "FYRR_AZURE_TOKEN" }

[sources.scope]
container = "docs"
prefix = "team/"
```

The prefix is required, literal and case-sensitive. Include the trailing
slash to select a directory. For example, `team/` includes `team/notes/a.md`,
while `team` also matches `team-private/a.md`. Use the original names without
URL encoding. Empty path components, `.`, `..`, surrounding whitespace,
backslashes, control characters and escaped path separators, dots or percent
signs stop a scan.

## Documents and limits

Each `azure-blob` document contains the filename followed by the blob text.
Markdown stays intact. The container becomes `project`. The source URI is
the blob URL without credentials. The root ID is `azure-blob:` followed by
the SHA-256 digest of that URL. A rename or account change gives the blob
a new ID.

Each scan follows [List Blobs](https://learn.microsoft.com/en-us/rest/api/storageservices/list-blobs)
continuation markers until the final empty marker. It skips directories and
other extensions. Extension matching ignores case. Each [Get Blob](https://learn.microsoft.com/en-us/rest/api/storageservices/get-blob)
request uses the listed ETag in `If-Match`. An incomplete listing, an
out-of-scope name, a changed ETag or a byte count mismatch stops the scan.
Blobs in the Archive tier and blobs listed with a nonempty content encoding
other than `identity` go to quarantine without a download. Rehydrate archived
blobs before indexing them. Partial responses or unexpected compression
during a download stop the scan.
Each account has a limit of 16 MiB per response, 10,000 requests including
retries and 100,000 listed blobs per pass. Each page and each download
counts as one request. Deletion requires two complete scans that agree
on the remaining IDs and a writer commit.

Invalid UTF-8 and oversized documents go to quarantine. Blobs larger than
either the response limit or `writer.document_max_bytes` go there without a
download. The filename and separators count toward the document limit.

## PDF and Office files

Install `fyrr-connectors[azure-blob,documents]` and set `include_documents = true`
under `[sources.scope]` to include PDF, DOCX, XLSX and PPTX files. PDF files
need a text layer. Empty or whitespace-only text, including an empty
extraction, removes the old document. Invalid files and parser timeouts
go to quarantine. A parser startup failure or unexpected exit stops the run.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token. Add one profile per reader with a unique, stable user ID and a
dedicated access token in a separate environment variable.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_AZURE_ALICE" }
```

Verify who owns the token before linking `usr:profile:azure-blob-team-docs:alice`
to a directory user. A wrong binding can expose private blobs.

Permission and member runs scan the prefix twice with the primary token
and each available reader token. Both passes must agree on grants. A reader
must see the same ETag, text and metadata as the primary account and the
indexed revision. An overwrite with a new ETag needs fresh proof even if
the text stays the same. Only readers with a matching blob appear as members.

A missing reader token, incomplete personal listing or failed personal
download excludes that reader from the whole source for that pass. No
profiles means no grants. A successful permission sync and commit can
revoke access before deletion. Primary read failures, conflicting grants
or duplicate credentials stop the run and previous grants can remain in effect.
