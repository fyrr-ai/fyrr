# Google Cloud Storage connector

> **In short**
>
> - Set `scope.include_documents = true` for PDF and Office files.
> - Reads live UTF-8 `.txt` and `.md` objects under one bucket prefix, including subpaths.
> - Every fixed reader can search every matching document, including private objects.

## Setup

1. Grant the writer's Google identity `storage.objects.list` and
   `storage.objects.get` for the intended data. See the JSON API references
   for [listing](https://docs.cloud.google.com/storage/docs/json_api/v1/objects/list)
   and [downloading](https://docs.cloud.google.com/storage/docs/json_api/v1/objects/get).
2. Supply an OAuth access token with the
   [read-only scope](https://docs.cloud.google.com/storage/docs/oauth-scopes)
   `https://www.googleapis.com/auth/devstorage.read_only` in the writer's environment.
   Replace it before expiry. The connector does not refresh tokens.
3. Choose a prefix whose contents all fixed readers may see. Fixed mode
   does not import IAM policies or object ACLs. Removing a reader's Google access leaves their
   access in fyrr unchanged.

## Configuration

Install the `gcs` extra as described in [shared configuration](README.md#shared-configuration).
Set `bucket` to the bucket name alone and `prefix` to a nonempty, literal,
case-sensitive object name prefix. Use a final slash to select a folder.
For example, `docs/` includes `docs/sub/guide.md`, while `docs` also matches
`docs-private/guide.md`.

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

The optional `settings.api_endpoint` defaults to `https://storage.googleapis.com`.
Both listing and download requests send the bearer token to that origin.
Use only a trusted HTTPS origin. HTTP is allowed for loopback tests.
The connector refuses redirects.

## Documents and limits

By default, the connector reads only UTF-8 text and Markdown. For PDF,
DOCX, XLSX and PPTX, install both extras with
`cd connectors && uv sync --locked --extra gcs --extra documents`
and add `include_documents = true` under `[sources.scope]`.
Only extracted text is indexed. Scanned images receive no OCR.

Each `gcs-object` contains the full object name followed by its text, with
Markdown intact. The bucket becomes `project`. The root ID is derived from
the percent-encoded source URI, such as `gs://example/docs/Team%20guide.md`.
Overwriting the same name preserves the ID. Renaming creates a new ID.

Each scan follows every page and downloads matching extensions regardless
of case. Downloads request the generation from the listing. A missing
generation in the listing, an inconsistent response generation, a partial
response or a different byte count stops the scan. If a download includes
`Content-Range`, it must cover the entire nonempty object from byte zero
through the last byte of the listed size. Use uncompressed text.
Objects listed with a content encoding other than `identity` enter quarantine
without a download. This keeps a compressed object from stopping the scan.
Each pass allows 16 MiB per response, 10,000 requests including retries
and 100,000 listed objects per account. The request budget includes one
request per listing page and one per download. Empty or whitespace-only
text removes the document. Deletion requires two complete scans that
both leave it out and a writer commit.

Use literal names without backslashes, control characters, empty path
components, surrounding whitespace on a component, or `.` and `..` components.
Escaped dots, slashes, backslashes and percent signs are also refused.
A trailing slash is allowed. An ambiguous name anywhere in the listing
stops the scan.

Malformed files, parser timeouts, invalid UTF-8 and oversized documents go
to quarantine. A parser startup failure stops the content scan. Objects
larger than the response limit or `writer.document_max_bytes` go to
quarantine without a download.
The object name and separators count toward the document limit.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token. Add one profile per reader with a unique, stable user ID and a
separate OAuth token in its own environment variable.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GCS_ALICE" }
```

Verify who owns each token before linking a reader such as
`usr:profile:gcs-engineering-guides:alice` to a directory user. A wrong
binding can expose private objects.

With profiles configured, permission and member runs scan the prefix twice
with the primary token and each available reader token. Both passes must
agree on grants. A reader needs the same object generation, metadata and
extracted text as the primary account and the indexed revision. Every
overwrite needs fresh proof, even if the text is unchanged. Only readers
with a matching document appear as members.

A missing reader token or failed personal scan excludes that reader from
the entire pass. For example, a 403 on one download denies that reader
all documents under the prefix, including objects they can download.
No profiles means no grants. A successful permission sync
and commit can revoke access before content deletion. A failed primary
scan or disagreement between passes leaves prior grants in effect.
