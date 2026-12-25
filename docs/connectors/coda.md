# Coda connector

> **In short**
>
> - **Reads** the visible pages of one Coda (Superhuman Docs) document.
> - **Leaves out** hidden, embedded and synced pages, tables, comments and attachments.
> - **Needs** an API token that can read the document.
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

## Documents

Each page is one document with the ID `coda:<doc-id>:<page-id>`. It holds the title, the
subtitle and the page's lines of text. An empty page still has its title.

| Field | Value |
| --- | --- |
| `source_type` | `coda-page` |
| `project` | The document ID |
| `updated_at` | When the page last changed, if Coda says so |

Hiding a page removes it from fyrr with the next successful sync and commit, not at once.

## Limits

- Right after an edit, Coda can answer that its copy is not up to date yet. The run then
  fails; sync again a little later.
- Each page takes at least one request, so one scan reads fewer than 10,000 visible pages.
  A page may have up to 100,000 lines and 16 MiB of text.
- **Needs v0.3.0.** A page goes into [quarantine](../architecture.md#terms) if it is
  larger, has no name, has an unknown content type or contains unreadable lines.
  It stays in the listing. The next run tries it again even if it has not changed.
- If the main account returns an unusable page ID, fyrr reads the other
  pages, then fails the run. It cannot safely decide which old pages to
  remove or who can read them. If only one reader's list has a missing ID, only
  that reader loses access.
  If every visible canvas fails or the listing is incomplete, the run fails.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs an API token of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_token = { env = "FYRR_CODA_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:coda-handbook:alice` to
Alice.
