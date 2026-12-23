# BookStack connector

A source reads published pages in selected books, including pages inside
chapters. Each page becomes one document.

## Setup

Give a dedicated BookStack account the **Access System API** permission
and read access to the intended content. Create a token under **API Tokens**
in the account profile and store the token ID and secret in separate
environment variables. Use `GET /api/books` to find the numeric book IDs.
See the [BookStack API](https://demo.bookstackapp.com/api/docs). Install
the `bookstack` extra as described in [shared configuration](README.md#shared-configuration).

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

Set `api_endpoint` to a trusted HTTPS origin without a path or trailing slash.
It receives the service account and personal tokens. The connector accepts
ASCII letters, digits, underscores and hyphens in each token component.
Choose 1 to 256 unique positive book IDs.

## Readers and visibility

**Every fixed reader can read every indexed page**, including pages with
custom permissions visible to the API account. Choose separate sources
for different audiences. Changes to BookStack user permissions do not
update fixed readers.

## Documents and limits

The connector converts the page's stored `raw_html` to plain text.
BookStack include tags stay literal so they cannot bring in text from
other books. Missing `raw_html` fails the scan. The connector skips scripts,
styles, templates, iframes and noscript content. An unclosed skipped
element puts the page into quarantine. It excludes drafts, comments and attachments. Metadata
includes the title, book ID as `project`, update time and a stable
`/link/{id}` URL. The document key is `bookstack:page:{id}`.

When a page enters quarantine, a content sync leaves its last good version
visible to existing readers. In sync mode a successful permission sync and
commit revoke access, even if they precede the content sync. Repairing the
page requires a fresh permission check to restore access. Fixed readers
retain the old text until a replacement or deletion is published.

Each scan lists pages by book in ascending ID order, requesting 100 at
a time, then fetches each published page individually. The response limit is
16 MiB per request. A scan allows up to 10,000 requests including retries.
For example, 9,900 published pages in one book need at least 99 listing
requests and 9,900 detail requests per account per pass. Leave room for
drafts, additional books and retries. The [BookStack API](https://demo.bookstackapp.com/api/docs#rate-limits)
defaults to 180 requests per minute per user. Check the configured rate
and allow for two passes per account in each permission and member run.

Pages created during the scan join at the end of a book and do not fail it.
A total that shrinks, an empty batch before the end, unexpected list fields,
an HTTP `Link` header or a mismatch between the listed and returned page or book IDs aborts the scan.
A failed scan can leave older content searchable. Deletion requires two
complete scans that both miss the page and a writer commit.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the service
account token. Add up to 64 profiles with unique, stable user IDs. Give each
reader API access and use their own token. Use distinct environment variables
and values for every token ID and secret across all accounts.

```toml
[[sources.settings.profiles]]
user_id = "alice"
token_id = { env = "FYRR_BOOKSTACK_ALICE_ID" }
token_secret = { env = "FYRR_BOOKSTACK_ALICE_SECRET" }
```

Verify token ownership before linking `usr:profile:handbooks:alice` to Alice
in the directory. A wrong binding can expose restricted pages.

With profiles configured, permission and member runs scan all selected books
twice as the service account and each available reader. Both passes must agree
on grants. A reader gets only pages whose extracted text and metadata match
both the service account's view and the published revision. Only readers with
at least one match appear as members.

A missing personal credential or a failed personal read in any book excludes
that reader from the whole pass. Neither token component falls back to the
service account. An empty profile list grants nobody access. A successful
permission sync and commit can revoke access before content deletion. A
failed service account read, shared credentials or inconsistent grants can
stop the run and leave previous grants in effect.
