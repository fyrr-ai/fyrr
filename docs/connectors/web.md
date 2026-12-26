# Web connector

> **In short**
>
> - **Reads** public HTML pages on one HTTPS site. List them or use a sitemap (needs v0.3.0).
> - **Never follows** links or embedded content, and runs no JavaScript.
> - **Needs** no credential.
> - **Rights with `sync`** come from [public pages](#synchronized-access).

## Setup

1. Choose pages that you may index. Check the site's terms.
2. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "public-docs"
type = "web"
permissions = "fixed"
readers = ["grp:research"]

[sources.settings]
api_endpoint = "https://docs.example.org"

[sources.scope]
paths = ["/", "/guide/", "/reference/api.html"]
```

- **`api_endpoint`** is the site: HTTPS, a DNS name, an optional port, no trailing slash.
- **`paths`** holds 1 to 256 absolute paths of up to 508 bytes in UTF-8. Use letters,
  numbers, `_`, `-`, `.`, `~` and single slashes, and write Unicode as it is, such as
  `/čas/`. Query strings, fragments, percent signs, `.` and `..` are refused.

The writer needs a direct connection. It ignores proxy settings and sends no cookies or
credentials. With v0.3.0, it checks the site's DNS answers before every request and
connects to a checked public address. Earlier versions need network rules that prevent
the site name from leading to private addresses.

## Follow a sitemap

To pick up new pages automatically, replace the whole `[sources.scope]` table with
this one (needs v0.3.0).

```toml
[sources.scope]
sitemap = "/sitemap.xml"
prefixes = ["/guide/", "/reference/"]
```

- Give the path to one XML sitemap or an index of sitemaps. Both can be gzip files
  (`.gz`). Use absolute URLs in the XML. An index can name sitemaps with a query string,
  such as `/sitemap.xml?page=2`. Set `prefixes = ["/"]` for the whole site.
- Only pages under the given prefixes count, and none with a query string. Child sitemaps and redirect targets
  must also be under those prefixes, on the same origin. The connector follows up to
  five redirects per listed address. Two addresses that lead to the same path give
  one document with the final address. Page paths can include spaces and
  percent-encoded UTF-8.
  Escaped reserved characters stay distinct, so `a+b` and `a%2Bb` are two pages.
- The limit is 2,048 distinct page paths. An unreadable, empty or over-limit sitemap
  stops the scan without deleting anything. If no pages match, check the prefixes.
- A page disappears after two complete passes omit it or get `404` or `410` and the
  writer commits. With explicit `paths`, remove the path yourself to delete the page.
- Content sync skips a known page if its sitemap `lastmod` predates the last
  completed scan. A date without a time counts as the end of that UTC day.
  Otherwise it asks the server to check the page's `ETag` or `Last-Modified` value.
  It uses the scan date for pages without a value or beyond the 16 KiB cursor
  limit. A `304` saves the download. Changing these headers alone preserves access.
- The first content sync after 24 hours reads every page in full. An incorrect
  sitemap date can hide an edit or a missing page until then. Reconciliation and
  access checks always fetch the pages.

## Documents

Each path is one document with the ID `web:<path>`. It holds the page's title and its
text. A page without a title is called by its path.

| Field | Value |
| --- | --- |
| `source_type` | `web-page` |

The connector skips scripts, styles, templates, frames, SVG, `noscript` and content that
the HTML marks as hidden: `hidden`, `aria-hidden="true"`, `data-nosnippet`, and inline
`display: none` or `visibility: hidden`. It cannot see what a stylesheet hides, so do not
rely on styles to keep text private.

## Pages that ask not to be indexed

The connector calls itself `FyrrBot/<SDK version>`. In both modes it checks
`/robots.txt` before each pass (needs v0.3.0). It follows same-origin redirects for
this file even outside the page prefixes. It skips pages excluded by the `FyrrBot`
groups, or by `*` if there is no matching group. The longest matching rule wins.
A tie favors `Allow`. A `4xx` response other than `429` counts as a missing file and
allows the scan. If rate limits or server errors persist, the scan stops.

It leaves out a page with `noindex`, `none`, `noarchive`, `nosnippet` or `max-snippet:0` in its [robots
directives](https://developers.google.com/search/docs/crawling-indexing/robots-meta-tag):
`<meta name="robots">`, `<meta name="FyrrBot">` or an `X-Robots-Tag` header. A page with
only `nofollow` is indexed.

## Limits

An unreadable page goes into [quarantine](../architecture.md#terms) while the other
pages sync (needs v0.3.0). This includes a missing page or a redirect in `paths`,
and a redirect the [sitemap scan](#follow-a-sitemap) cannot follow. The next content
sync retries the page even if it has not changed. With `fixed`, readers keep the
last good version.

A sitemap page that answers `403` or with a redirect the scan cannot follow may have
redirected to another address before. Until it is readable or leaves the sitemap,
reconciliation reports an incomplete listing, and deletions based on an omitted
address or a `Disallow` rule in `robots.txt` wait. A page that answers `200` without
readable HTML, such as a PDF, holds up nothing.
Content sync still removes a page when two passes confirm
`404`, `410` or a robots directive such as `noindex` at that address.

For a page request, `403` puts the page in quarantine. Apart from `404` and `410`,
other `4xx` errors stop the scan because the site may be rejecting all requests.
The scan also fails if every page to index goes into quarantine or an outage
persists. Each page to index must:

- answer with status 200;
- be `text/html` in UTF-8, uncompressed, and at most 16 MiB;
- contain some text, and close every element that the connector [skips](#documents).

With v0.3.0, each sync kind for one source has its own limits. For example, content
and reconciliation each get 10 minutes, 10,000 requests and 512 MiB of response bodies.
All passes and retries of the same kind share those limits. Both compressed and
expanded bytes count. Each file can be at most 16 MiB.

A sync kind can read up to 64 MiB of uncompressed sitemap XML in total. Each XML file
can contain up to 100,000 elements and attributes combined, nested at most 64 levels
deep. If a limit stops a run, narrow the scope or split the sitemap.

A page that you remove from `paths` stays searchable until the next successful sync and
commit.

## Synchronized access

With `sync`, fyrr checks that anybody can read the pages, and you decide who finds them:

1. [Set up `sync`](access.md#set-it-up) in a new source: the encryption key, the mode and both
   intervals, without `readers`.
2. Add `usr:public:public-docs` to the `readers` of each API key, or to
   `identity.stdio_readers`, that may find them. The last part is the source's `id`. **For
   people who sign in, use `fixed` instead.** A directory snapshot can link this account
   to one person only: linked to several, it gives access to none of them.

All of them see the same pages. The next permissions sync hides a quarantined page
until both passes confirm public access to the indexed version.
