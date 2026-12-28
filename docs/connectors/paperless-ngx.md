# Paperless-ngx (needs v0.3.0)

Search scanned documents and open each hit in Paperless-ngx. The connector
reads the latest version's OCR text from the [v10 API](https://docs.paperless-ngx.com/api/).
It never downloads files or runs OCR. Documents with blank OCR still have a
searchable title and metadata and count toward `without_text`.

## Setup

1. Install the full writer image or `fyrr-connectors[paperless-ngx]`.
2. Create a dedicated account. Grant **View** on documents, correspondents,
   document types and tags, including the individual objects to index.
   Grant **View** on UISettings to use the web interface. Generate a token
   under **My Profile** and put it in `FYRR_PAPERLESS_TOKEN` in the writer's
   environment. Tokens inherit account permissions. Only GET requests are
   made and no write or administrator rights are needed.
3. [Add the source](README.md#add-a-source) with the server origin.

```toml
[[sources]]
id = "archive"
type = "paperless-ngx"
permissions = "fixed"
readers = ["grp:office"]

[sources.settings]
api_endpoint = "https://archive.example.org"
token = { env = "FYRR_PAPERLESS_TOKEN" }
```

Every fixed reader can search **everything the account sees**. Restrict
access in fyrr before changing [permissions](https://docs.paperless-ngx.com/permissions/)
in Paperless. The connector refuses `sync`. The owner and `full_perms=true`
describe object grants. A read-only document account cannot establish all
group memberships, global document viewers for ownerless documents or
superuser access.

## Documents and requests

Search hits include the title. A searchable header at the start of the
document gives the correspondent, document type, tag names and document
date. [Fetch](../mcp-tools.md#fetch) returns these as `connector_map` fields
`correspondent`, `document_type`, `tags` and `date` (Paperless's `created`).
Paperless can return IDs for private objects. After a complete lookup, the
connector omits unlisted tags and leaves an unlisted correspondent or type
null. A malformed ID or an incomplete lookup still fails the scan.

A content pass costs one GET per 100 documents (one even when empty),
plus one per 100 entries in each referenced name list (at least one per
list). With one page each, an unchanged archive costs four GETs, or one
without any references. Only changes go to the index.

Each response is limited to 16 MiB. If a document page exceeds that limit,
the connector retries at the same offset with successively smaller pages
of 50, 25, 5 and finally 1. It resumes pages of 100 at the next 100-document
boundary. For example, a page split into two successful reads of 50 costs
three GETs including the oversized response. A single document response or
name list page over the limit fails the scan.

Missing IDs trigger a second pass. Reconciliation always runs two passes.
Both require a direct 404 from Paperless for every ID missing twice before
any deletion (nine GETs for one deletion with four pages per pass, before
retries). A failed or incomplete read leaves old documents visible.

## Check locally

The daily Docker check uploads a text file and waits for Paperless-ngx
to process it. A fixed reader finds the text and an outsider cannot.
This check does not exercise OCR on images.

1. Follow the [Docker Compose setup](https://docs.paperless-ngx.com/setup/)
   in a disposable directory with port mapping `127.0.0.1:8000:8000`. Open
   `http://127.0.0.1:8000`, create the admin and test account, and use that
   origin for a writer running on the host. Give the test reader `grp:office`.
2. Upload two scans containing “quartz” and “amber”. Assign a correspondent,
   type and tag, share the objects with the test account and verify the OCR.
   Run `fyrr writer sync archive && fyrr writer commit`. Check the link
   from `fyrr reader search quartz`. Repeat the sync for zero changes.
3. Replace “quartz” with “tulip” in the OCR text and trash the other scan.
   Sync and commit again. Check that `fyrr reader search tulip` finds the
   edit and the deleted document is absent. Remove the test stack and its data.
