# BookStack connector

> **In short**
>
> - **Reads** the published pages of the books you select, in chapters too.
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

With `fixed`, readers also get pages with custom permissions if the connector's
account can open them.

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

## Limits

The connector lists 100 pages in one request and then reads each page in a request of
its own. A scan of 9,900 pages in one book takes at least 9,999 requests, close to the
[limit for one scan](README.md#what-every-connector-does). BookStack
[allows 180 requests a minute](https://demo.bookstackapp.com/api/docs#rate-limits) for
each user by default, and `sync` makes [several scans](access.md#what-a-run-costs).

BookStack must return the field `raw_html` for each page. Without it the scan fails.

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
She gets the pages that BookStack shows her. If one of her requests fails, she gets no
page from any book until a later run succeeds.
