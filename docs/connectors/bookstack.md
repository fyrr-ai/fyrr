# BookStack connector

> **In short**
>
> - **Reads** published pages in selected books or all visible books, including chapters.
> - **Leaves out** drafts, comments and attachments.
> - **Needs** an API token of a BookStack account that can read the books.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a BookStack account for the connector. Give it the **Access System API**
   permission and read access to the books.
2. Create a token under **API Tokens** in the account's profile. Put the token ID and
   the secret into two environment variables of the writer.
3. Find the numeric IDs of the books with `GET /api/books`
   ([BookStack API](https://demo.bookstackapp.com/api/docs)).
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "handbooks"
type = "bookstack"
permissions = "fixed"
readers = ["grp:docs"]

[sources.settings]
api_endpoint = "https://books.example.org"
token_id = { env = "FYRR_BOOKSTACK_TOKEN_ID" }
token_secret = { env = "FYRR_BOOKSTACK_TOKEN_SECRET" }

[sources.scope]
book_ids = [42, 51]
```

- `api_endpoint` is the address of your BookStack, without a path or a trailing slash.
- `book_ids` holds 1 to 256 books.

## Choose books (needs v0.3.0)

To pick up new books on the next run, replace the scope above with this one.
With `fixed`, everyone in `readers` gets every selected page the connector can open,
including pages with custom permissions and pages in new books. Use
[`sync`](#synchronized-access) when readers have different access.

```toml
[sources.scope]
books = ["*"]
exclude = ["hr-internal"]
```

- `["*"]` selects every book the main account can list with `GET /api/books`.
  To name books, use `books = ["handbook", "operations"]`. The slug is the part
  after `/books/` in a book's link. Copy the exact `slug` from `GET /api/books`,
  including case. Names such as `příručka`, `日本語` and `c-drive-(old)` work
  in both lists.
- `exclude` is optional with either selection. Use each slug once per list.
  A missing or renamed slug in either list, or an empty selection, stops the scan
  before any page can be removed. Check the names and the main account's access.
- Keep `book_ids` for numeric IDs and the original requests filtered by book,
  up to 100 pages at a time. It cannot be combined with `books` or `exclude`. The same
  page has the same ID and revision with either selection.

## Documents

Each page is one document with the ID `bookstack:page:<id>`. It holds the title and the
page's text. A tag that includes another page stays as it is written, so no text comes
in from other books.

| Field | Value |
| --- | --- |
| `source_type` | `bookstack-page` |
| `project` | The book ID |
| `updated_at` | When the page last changed |

Scripts, styles and embedded frames are skipped. A page where one of them is never
closed goes into quarantine.

## What a scan reads

With `books`, the main account lists books, then lists all visible pages with
`GET /api/pages`, up to 500 at a time. Drafts and excluded books count toward
the listing limit. Only selected, published pages get a detail request
(`GET /api/pages/{id}`). BookStack must return `raw_html` for each one.

Even with `fixed`, every scan reads those details. On the [BookStack test server](../../scripts/live_fixtures/bookstack.py),
five successive HTML edits of page 2 in book 1 (revisions 2–6) all returned
`2026-12-30T05:37:12.000000Z`. Three title changes shared `05:37:14` UTC and
four Markdown edits shared `05:37:17` UTC. Two different titles and bodies also
had the same `updated_at` in both the list and the detail at `05:36:26` UTC.
With edits spaced more than a second apart, the timestamp advanced for each
edit and each move. Moving between chapters changed `chapter_id` from 4 to 5.
Moving to another book changed `book_id` from 1 to 3 and `book_slug` from
`handbook` to `hr-internal`. The book and timestamp alone can miss an edit.

When the page count falls during a scan, fyrr starts the list again to catch
pages that shifted to an earlier position. Two complete scans must miss a page
before fyrr deletes it. If BookStack caps the response with `API_MAX_ITEM_COUNT`,
fyrr continues from the number of rows received. An empty response before
the reported total stops the scan without confirming deletions.

## Limits

**10,000 published pages exceed the [10,000 requests per scan](README.md#what-every-connector-does).**
Split the books across smaller sources. These are calculated costs for one pass
if it could finish, with one book, the default page sizes and no drafts,
retries or exclusions. Time is requests divided by BookStack's
[default 180 requests per minute per user](https://demo.bookstackapp.com/api/docs#rate-limits),
before network and processing time.

| Account and scope | Book lists | Page lists | Details | Requests | Minutes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Main, `books` | 1 | 20 | 10,000 | 10,021 | 55.7 |
| Reader, `books` | 0 | 20 | 10,000 | 10,020 | 55.7 |
| Either, `book_ids` | 0 | 100 | 10,000 | 10,100 | 56.1 |

A content run uses the main account and repeats the scan to confirm missing
pages. With `sync`, each permissions or members run makes [two passes](access.md#what-a-run-costs)
as the main account and as each reader. Each reader lists only pages visible to them.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs API access in BookStack and
a token of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
token_id = { env = "FYRR_BOOKSTACK_ALICE_ID" }
token_secret = { env = "FYRR_BOOKSTACK_ALICE_SECRET" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:handbooks:alice` to Alice.
Alice keeps pages she can open even if she cannot see another selected book.
The main account resolves the book IDs. A direct page grant can work even when
Alice's own book list is empty. The page must match the indexed revision in
both accounts.

With `books`, a personal HTTP 401, 403 or 404 rules out that reader's grants for
the pass. Other readers can still gain or lose access. A malformed response,
a scan limit or a persistent rate limit or server error stops the check before
it publishes partial rights.

With `book_ids`, any failed personal scan, including a server error or a scan
limit, still removes only that reader's grants. A failed main account scan stops
the check in both modes.
