# Azure Blob Storage connector

> **In short**
>
> - **Reads** the `.txt`, `.md`, [HTML](README.md#html-files-needs-v030)
>   and [subtitle](README.md#subtitles-needs-v030) blobs under
>   one container prefix, in its subfolders too, and
>   [PDF and Office files](#pdf-and-office-files) if you turn them on.
> - **Needs** a Microsoft Entra access token or an [app registration](#renew-the-content-token)
>   (needs v0.3.0) that can list and read the blobs.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Give the connector's Entra identity the role [Storage Blob Data
   Reader](https://learn.microsoft.com/en-us/azure/storage/blobs/assign-azure-role-data-access)
   on the container.
2. Get an [access
   token](https://learn.microsoft.com/en-us/rest/api/storageservices/authorize-with-azure-active-directory)
   for `https://storage.azure.com/`. Put it into `FYRR_AZURE_TOKEN` in the writer's
   environment, without the word `Bearer`. Replace a pasted token
   before it expires. For automatic renewal, [use an app](#renew-the-content-token)
   instead.
3. Add the source, then [try it and publish it](README.md#add-a-source).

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

- **`api_endpoint`** is the HTTPS address of the storage account's Blob service, without
  a path or a trailing slash.
- **`prefix`** is required and case-sensitive. End it with a slash to select one folder:
  `team` also matches `team-private/a.md`. Write names as they are, not URL-encoded.

To test against [Azurite](https://github.com/Azure/Azurite#production-style-url), use its
production-style HTTPS address, such as `https://devstoreaccount1.blob.localhost:10000`,
with a certificate that the writer trusts.

## Renew the content token

**Needs v0.3.0.** The writer can renew its own token during a long scan.
We tested renewal with a simulated service only. We have not tried it with
a live Azure account.

1. [Register an app](https://learn.microsoft.com/en-us/entra/identity-platform/quickstart-register-app)
   in the storage account's tenant. Copy the Directory (tenant) ID and
   Application (client) ID from the overview.
2. [Create a client secret](https://learn.microsoft.com/en-us/entra/identity-platform/how-to-add-credentials).
   Put its **value** in `FYRR_AZURE_CLIENT_SECRET` on the writer and replace
   it before the secret expires.
3. Assign [Storage Blob Data Reader](https://learn.microsoft.com/en-us/azure/storage/blobs/assign-azure-role-data-access)
   to the app's service principal on the container.
4. Keep `api_endpoint` and replace the `access_token` line in the example
   with this block. Use your own IDs.

```toml
[sources.settings.app]
tenant_id = "11111111-1111-4111-8111-111111111111"
client_id = "22222222-2222-4222-8222-222222222222"
client_secret = { env = "FYRR_AZURE_CLIENT_SECRET" }
```

With an app, use the account's [Azure Blob endpoint](https://learn.microsoft.com/en-us/azure/storage/common/storage-account-overview#storage-account-endpoints),
either `https://<account>.blob.core.windows.net` or
`https://<account>.z<N>.blob.storage.azure.net` (N from 1 to 50).
For Azurite or a custom domain, use a pasted token.

The writer uses [Entra client credentials](https://learn.microsoft.com/en-us/entra/identity-platform/v2-oauth2-client-creds-grant-flow)
with the [Azure Storage](https://learn.microsoft.com/en-us/rest/api/storageservices/authorize-with-azure-active-directory)
scope `https://storage.azure.com/.default`. It keeps the token in memory
and renews it before expiry. On a 401 while listing or downloading blobs,
it gets a fresh token and retries that request once.

If `fyrr writer status --sources` or its `--json` output shows
`azure_blob_token_refused`, check the tenant ID, client ID, secret and
Storage Blob Data Reader role. If you pasted a token, replace it.
A successful sync of the same kind clears the failure.

## Documents

Each blob is one document. It holds the file's name and its text; Markdown stays as it
is.

| Field | Value |
| --- | --- |
| `source_type` | `azure-blob` |
| `project` | The container |

The ID is `azure-blob:` and the SHA-256 digest of the blob's URL. Renaming a blob or
moving it to another account makes a new one.

A mistyped prefix that matches nothing fails the sync and deletes nothing: see
[An empty folder or prefix](README.md#an-empty-folder-or-prefix).

Content sync checks the blob ETag and size in the listing and skips unchanged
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

- **Needs v0.3.0.** If a file cannot be opened, changes during the read or cannot
  be parsed, fyrr puts it in [quarantine](../architecture.md#terms) and continues.
  The file stays in the listing. Quarantine grants no new access.
  After a completed scan, the next content sync retries failed files, including
  up to 251 whose listed version still matches the index. If more fail under
  the same version or a scan stops early, run `--full` to recheck them all.
- If every matching file fails, the run fails before deleting anything. Refused
  credentials, rate limits, outages and incomplete or conflicting listings also
  stop the run.
- **Needs v0.3.0.** To avoid requesting the wrong file, fyrr skips the download
  and quarantines names with empty parts, `.` or `..` as a part, spaces at either
  end of a part, backslashes or control characters. The same applies to a
  percent-encoded dot, slash, backslash or percent sign.
- These go into quarantine and are not downloaded: blobs in the Archive tier (rehydrate
  them first), compressed blobs, and blobs over 16 MiB or `writer.document_max_bytes`.

## Synchronized access

First [set up `sync`](access.md#set-it-up). The app reads content only.
Each reader needs a separate personal Entra token for Azure Storage.
The writer never renews these tokens or uses the app to act as a reader.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_AZURE_ALICE" }
```

To replace Alice's token without restarting the writer, add this mapping
to the [writer credentials](../cli.md#store-a-credential).

```toml
[writer.credentials]
FYRR_AZURE_ALICE = "azure-alice"
```

Put her new personal token in `FYRR_AZURE_ALICE` and run this command
before each expiry. The next permissions sync uses the new token.

```sh
fyrr writer credential --name azure-alice --from-env FYRR_AZURE_ALICE
```

[Connect](access.md#connect-accounts-to-people)
`usr:profile:azure-blob-team-docs:alice` to Alice. A blob that is written again must be
confirmed again for each person, even when its text is the same.

Azure can [allow listing separately from reading a blob](https://learn.microsoft.com/en-us/azure/storage/blobs/storage-auth-abac-attributes).
Each profile must download the blob with `If-Match` set to the listed ETag.
The connector compares the bytes with the indexed version in both passes.
