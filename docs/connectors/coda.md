# Coda connector

> **In short**
>
> - **Reads** visible pages in one Coda (Superhuman Docs) document or a list of documents (needs v0.3.0).
> - **Leaves out** hidden, embedded and synced pages, tables, comments and attachments.
> - **Needs** an API token that can read the selected documents.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a [Coda API token](https://coda.io/developers/apis/v1#section/Authentication)
   with read access to the document. Put it into `FYRR_CODA_TOKEN` in the writer's
   environment.
2. Copy the document's URL. In `/d/Handbook_dAbCDeFGH/Guide_sP1`, the document ID is
   `AbCDeFGH`. The [Doc ID
   Extractor](https://coda.io/developers/apis/v1#section/Using-the-API/Doc-IDs) finds it
   for you.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "coda-handbook"
type = "coda"
permissions = "fixed"
readers = ["grp:docs"]

[sources.settings]
api_token = { env = "FYRR_CODA_TOKEN" }

[sources.scope]
doc_id = "AbCDeFGH"
```

## Choose documents (needs v0.3.0)

Replace the scope above with a list of 1 to 256 distinct document IDs. With
`fixed`, every reader sees every selected page. Choose [`sync`](#synchronized-access)
if readers have different access.

```toml
[sources.scope]
doc_ids = ["AbCDeFGH", "Ops_123", "HR-456"]
exclude = ["HR-456"]
```

Add an ID to `doc_ids` and the next run reads it. The optional `exclude` list
must name IDs in `doc_ids` and leave at least one document. Keep `doc_id` on
its own for the original single-document requests. The same page has the same
ID, revision and `project` with either setting.

fyrr opens only the IDs you name. It never searches **My docs** or lists the
account's documents. The multi-document tests use a stand-in for Coda.
`doc_ids = ["*"]` is disabled until a live test confirms that `folderId`
also lists documents the account has never opened.

With `doc_ids`, if a document returns 400, 403, 404 or a persistent 5xx error,
fyrr reports it as unread, keeps its indexed pages and continues with the
others. If a listed page disappears before its text arrives, fyrr keeps its
previous revision until two walks omit the page. Remove a document ID from
the list to stop indexing it.

## Documents

Each page is one document with the ID `coda:<doc-id>:<page-id>`. It holds the title, the
subtitle and the page's lines of text. An empty page still has its title.

| Field | Value |
| --- | --- |
| `source_type` | `coda-page` |
| `project` | The document ID |
| `updated_at` | When the page last changed, if Coda says so |

Hiding a page removes it from fyrr with the next successful sync and commit, not at once.

## Requests and time

Each walk [lists pages](https://coda.io/developers/apis/v1#operation/listPages)
in each document, 25 at a time by default. It then reads the text of every
visible canvas, even when nothing changed. Each extra batch of lines costs
another request.

For **10,000 visible pages** in 100 documents of 100 pages each, with one
response per page body, a walk takes 400 list requests and 10,000 body requests.
That exceeds the [10,000-request limit](README.md#what-every-connector-does).
Split the documents into four sources of 25 IDs each. Together they take
4 × 2,600 = 10,400 requests, about 10.4 minutes at
[Coda's read limit](https://coda.io/developers/apis/v1#section/Rate-Limiting)
of 100 requests every six seconds (1,000 per minute per user).
This estimate excludes network delays, retries, embedding and commit.

Confirming deletions can take a second walk. Reconciliation always walks twice.
With `sync`, permissions and members each make two walks for the main account
and each reader profile.

## Limits

- fyrr requests `X-Coda-Doc-Version: latest`. Right after an edit, Coda can
  return HTTP 400 while its API catches up. With `doc_id`, the run fails.
  Try again later. With `doc_ids`, fyrr keeps that document's indexed pages
  and continues syncing the other documents.
- A page may have up to 100,000 lines and 16 MiB of text.
- **Needs v0.3.0.** A page goes into [quarantine](../architecture.md#terms) if it is
  larger, has no name, has an unknown content type or contains unreadable lines.
  It stays in the listing. The next run tries it again even if it has not changed.
- If the main account returns an unusable page ID, fyrr reads the other
  pages, then fails the run. It cannot safely decide which old pages to
  remove or who can read them. If only one reader's list has a missing ID, only
  that reader loses access.
  If every visible canvas goes into quarantine or a listing is malformed, the run fails.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs an API token of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_token = { env = "FYRR_CODA_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:coda-handbook:alice` to
Alice. With `doc_ids`, Alice can still search the documents she can read if
another refuses her token. A 403 or 404 for the main account revokes access
to that document for everyone. A temporary server error on the main account
withholds new grants until the next successful check.
