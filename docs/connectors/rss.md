# RSS connector

Use `type = "rss"` to index the items currently listed in one public
[RSS 2.0](https://www.rssboard.org/rss-specification) or
[Atom 1.0](https://www.rfc-editor.org/rfc/rfc4287.html) feed.

**Items that roll off the feed are deleted from the index.** For example,
if a site lists its latest 20 posts, the next post pushes the oldest one
out of scope even if its article is still online. Items that appear and
disappear between syncs can be missed entirely.

## Setup

Split the public feed URL into its HTTPS origin (`api_endpoint`, without
a trailing slash) and absolute path (`feed_path`, including any public query
string). Use the final URL after redirects. Omit credentials, private
tokens and path segments like `..`. See
[shared configuration](README.md#shared-configuration) for installation
and sync intervals.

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

## Readers and documents

Every fixed reader can search every indexed item. The writer reads the
feed without credentials or cookies. It never follows article links,
pagination links or redirects, downloads enclosures or loads external
Atom content.

Each item becomes one document with a title and the text supplied by
the feed. The article link is a citation only. When absent or over 4,096
bytes, the citation points to the feed. A missing title falls back to the item
ID. The root ID is `rss:` and the item ID, or `rss-sha256:` and its digest where
that would be over 512 bytes or hold a control character.

| Feed | Item ID | Body in order of preference | Date when present |
| --- | --- | --- | --- |
| RSS | `guid`, then `link` | `content:encoded`, then `description` | `pubDate` |
| Atom | `id` | Inline text, HTML or XHTML `content`, then `summary` | `updated` |

## Scan limits

The XML parser rejects DTDs and never resolves external entities. A feed
can contain up to 16 MiB, 64 levels, 100,000 elements and attributes
combined, and namespace URIs of up to 512 characters.

Malformed XML, missing or duplicate item IDs and items without a title or
body stop the scan. Earlier copies can remain searchable. A date that is
invalid or has no usable time zone, such as `CET`, is left out. Content sync
and reconciliation delete an item only after two complete reads that
both miss it. Two reads of a valid empty feed remove all
documents for this source.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Explicitly link
`usr:public:news` for the example source. Anyone linked to this principal
can search every confirmed public item in the feed. Choose a feed that
serves public content to the writer's network.

An indexed revision is public only if two anonymous reads both find it.
Edited items need fresh proof. A failed read proves no access, so two
failures can revoke all grants. If only one of the reads finds any item,
the run stops and can leave previous grants in force. The public principal
appears in the member snapshot only when at least one revision matches.
