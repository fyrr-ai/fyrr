# RSS and Atom connector

> **In short**
>
> - **Reads** the items that one public RSS 2.0 or Atom 1.0 feed lists now.
> - **Forgets** items that leave the feed. It keeps no archive.
> - **Never follows** the links in the feed: it indexes only the text in the feed itself.
> - **Needs** no credential.
> - **Rights with `sync`** come from [public pages](#synchronized-access).

**An item disappears from fyrr when it leaves the feed.** If a site lists its latest 20
posts, the next post pushes the oldest one out, even though the article is still online. An
item that comes and goes between two syncs is never seen.

## Setup

1. Split the feed's address in two: the site goes into `api_endpoint`, without a trailing
   slash, and the rest into `feed_path`, with its query. Use the final address:
   redirects are not followed.
2. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "news"
type = "rss"
permissions = "fixed"
readers = ["grp:research"]

[sources.settings]
api_endpoint = "https://example.org"

[sources.scope]
feed_path = "/news.xml?lang=cs"
```

Do not use an address that contains a private token.

## Documents

Each item is one document with the ID `rss:<item-id>`. An ID that is too long becomes
`rss-sha256:` and a hash.

| | RSS | Atom |
| --- | --- | --- |
| Item ID | `guid`, else `link` | `id` |
| Title | `title`, else the item ID | `title`, else the item ID |
| Text | `content:encoded`, else `description` | `content`, else `summary` |
| `updated_at` | `pubDate` | `updated` |

The `source_type` is `rss-item`. A document links to the article, or to the feed when the
item has no link or a very long one. A date is left out when it has no time zone, or a named
one such as `CET`.

## Limits

- A feed may have 16 MiB, 100,000 elements and attributes, and 64 levels. A feed with a
  DTD is refused.
- **Needs v0.3.0.** An item with neither title nor text, a broken link or unreadable
  content goes into [quarantine](../architecture.md#terms). It stays in the listing.
  The next run tries it again even if it has not changed.
- Without an item ID, fyrr reads the other items, then fails the run. It cannot
  safely decide which old items to remove or who can read them.
  Conflicting or duplicate IDs stop the scan because the listing is ambiguous.
  If every item fails, the run fails.
- A feed that is valid but empty removes every document of the source.

## Synchronized access

With `sync`, fyrr checks that anybody can read the items, and you decide who finds them:

1. [Set up `sync`](access.md#set-it-up) in a new source: the encryption key, the mode and both
   intervals, without `readers`.
2. Add `usr:public:news` to the `readers` of each API key, or to `identity.stdio_readers`,
   that may find them. The last part is the source's `id`. **For people who sign in, use
   `fixed` instead.** A directory snapshot can link this account to one person only:
   linked to several, it gives access to none of them.

All of them see the same items. If the feed is unreachable in both passes, nobody can read
the source until a later run succeeds. A missing ID leaves existing permissions unchanged.
