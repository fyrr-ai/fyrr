# OneNote connector

> **In short**
>
> - Reads the titles and text of pages in one OneNote section.
> - Choose fixed readers or [check each delegated reader](#synchronized-access).
> - Every fixed reader can search every indexed page in that section.

## Setup

1. Use a Microsoft work or school account. Obtain a delegated Graph token
   with [OneNote read permissions](https://learn.microsoft.com/en-us/graph/api/section-list-pages?view=graph-rest-1.0).
   Use `Notes.Read` for the token holder's own notebooks and `Notes.Read.All`
   for shared notebooks. Each token holder needs access to the section.
   Supply tokens through the writer's environment and replace them before
   expiry. The connector does not refresh tokens.
2. Set `owner_id` to the notebook owner's Microsoft Entra object ID in
   lowercase. [List sections](https://learn.microsoft.com/en-us/graph/api/onenote-list-sections?view=graph-rest-1.0)
   with `GET /v1.0/users/{owner_id}/onenote/sections`. Copy the desired
   section's `id` into `section_id`.
3. For `permissions = "fixed"`, choose readers allowed to see the entire
   section. These fixed grants are independent of OneNote. Revoking a
   reader's access in OneNote does not revoke fixed access in fyrr.

## Configuration

Install the `onenote` extra as described in [shared configuration](README.md#shared-configuration).
`settings.api_endpoint` defaults to `https://graph.microsoft.com`. Any override
receives all configured bearer tokens. Use a trusted HTTPS origin. Plain HTTP
is restricted to loopback tests.

```toml
[[sources]]
id = "onenote-handbook"
type = "onenote"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_ONENOTE_TOKEN" }

[sources.scope]
owner_id = "11111111-1111-4111-8111-111111111111"
section_id = "1-11111111-1111-4111-8111-111111111111"
```

## Documents and limits

Each `onenote-page` has the root ID `onenote:page:<owner-id>:<page-id>`.
If the root would exceed [`MAX_ID_BYTES`](../limits.md), the connector
replaces the page ID with `sha256:` followed by its SHA-256 digest in hex.
The section ID becomes `project` and `lastModifiedDateTime` becomes
`updated_at`. The Graph page metadata
URL under `/v1.0/users/{owner_id}/onenote/pages/{page_id}` becomes
`source_uri` and binds the revision to the owner. The title precedes plain
text from the [HTML body](https://learn.microsoft.com/en-us/graph/onenote-input-output-html).
A blank title becomes `(Untitled)`. The connector does not follow links,
download images or attachments, or recognize handwriting.

The connector [lists pages in the section](https://learn.microsoft.com/en-us/graph/api/section-list-pages?view=graph-rest-1.0)
and follows Graph continuations only on that collection. It requests
`parentSection` and checks the section ID before reading the page content.
After downloading each page it checks the page ID, parent section, title
and modification timestamp again. A mismatch, incomplete HTML response
or redirect stops the scan. Each section scan allows 10,000 requests
including downloads and retries, with a limit of 16 MiB per response.
Pages moved out of the section or deleted disappear after two complete
scans with matching root IDs and a writer commit.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure the
[identity encryption key](README.md#shared-configuration). Keep the primary
token, owner ID and section ID above. Add a profile for each reader with
a distinct delegated token in its own environment variable.

```toml
[[sources.settings.profiles]]
user_id = "44444444-4444-4444-8444-444444444444"
access_token = { env = "FYRR_ONENOTE_READER_TOKEN" }
```

Follow the [Graph identity checks](onedrive.md#delegated-access-checks)
for each reader. The primary token and all reader tokens use the same
`/v1.0/users/{owner_id}/onenote` paths. Readers accessing a shared notebook
need delegated `Notes.Read.All`. Each reader also needs permission to read
their own Graph profile.
`GET /v1.0/me?$select=id,accountEnabled` must return the configured Entra
object ID and Boolean `true` for `accountEnabled`. Map that reader to
`usr:graph:<host>:<user-id>`.

Members and permissions scans repeat the section read for each profile.
Only a complete read matching the indexed and primary page ID, metadata
and extracted text grants access. A changed revision needs fresh proof.
Two scans must agree. A failed personal read excludes that reader. A failed
primary scan can leave previous grants in place until the next successful
permissions sync and commit.
