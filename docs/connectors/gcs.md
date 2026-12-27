# Google Cloud Storage connector

> **In short**
>
> - **Reads** the `.txt`, `.md`, [HTML](README.md#html-files-needs-v030)
>   and [subtitle](README.md#subtitles-needs-v030) objects under
>   one bucket prefix, in its subfolders too, and
>   [PDF and Office files](#pdf-and-office-files) if you turn them on.
> - **Needs** a service account (needs v0.3.0) or a token that can list and read objects.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Give the connector's Google identity `storage.objects.list` and `storage.objects.get`
   for the data.
2. Get an OAuth access token with the
   [read-only scope](https://docs.cloud.google.com/storage/docs/oauth-scopes)
   `https://www.googleapis.com/auth/devstorage.read_only`. Put it into `FYRR_GCS_TOKEN` in the
   writer's environment.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "gcs-engineering-guides"
type = "gcs"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_GCS_TOKEN" }

[sources.scope]
bucket = "example"
prefix = "docs/"
```

- **`bucket`** is the bare name of the bucket.
- **`prefix`** is required and case-sensitive. End it with a slash to select one folder: `docs`
  also matches `docs-private/guide.md`.

IAM policies and object ACLs are not copied into fyrr.

Pasted tokens expire. To [replace the token](../cli.md#replace-a-google-access-token),
map `FYRR_GCS_TOKEN = "gcs-engineering-guides"` under `[writer.credentials]` and run
`fyrr writer credential --name gcs-engineering-guides --from-env FYRR_GCS_TOKEN`.

## Automatic renewal for content (needs v0.3.0)

Grant the [service account](https://docs.cloud.google.com/storage/docs/authentication)
the two object permissions above on the bucket. The writer uses the read-only
scope directly, without impersonating a user.

Put the [JSON key](https://developers.google.com/workspace/guides/create-credentials)
in `FYRR_GCS_KEY`. Under `[sources.settings]`, replace `access_token` with
`service_account = { env = "FYRR_GCS_KEY" }`.
Keep the default API endpoint. The writer renews the token during the scan.

## Documents

Each object is one document. It holds the object's full name and its text; Markdown stays as it
is.

| Field | Value |
| --- | --- |
| `source_type` | `gcs-object` |
| `project` | The bucket |

The ID is made from the object's address, such as `gs://example/docs/Team%20guide.md`. Writing
the same name again keeps the ID. Renaming an object makes a new one.

A mistyped prefix that matches nothing fails the sync and deletes nothing: see
[An empty folder or prefix](README.md#an-empty-folder-or-prefix).

Content sync checks the object generation and size in the listing and skips unchanged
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
- Compressed objects, and objects over 16 MiB or `writer.document_max_bytes`, go into
  quarantine and are not downloaded.

## Synchronized access

Even with a service account, [replace each personal token](../cli.md#replace-a-google-access-token) before it expires.

First [set up `sync`](access.md#set-it-up). Each person needs an OAuth token of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GCS_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:gcs-engineering-guides:alice` to
Alice. One object that she can list but not read costs her the whole source. An object that is
written again must be confirmed again for each person, even when its text is the same.

Google separates [listing and reading objects](https://docs.cloud.google.com/storage/docs/access-control/iam-permissions).
Each profile must download the listed generation with `storage.objects.get`.
The connector compares the bytes with the indexed version in both passes.
