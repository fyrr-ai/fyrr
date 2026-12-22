# Web connector

Use `type = "web"` to index specific public HTML pages on one HTTPS site.
The connector requests only the listed paths. It never follows redirects,
links, canonical URLs or embedded resources.

## Setup

Choose pages you have permission to index. Check the site's terms and
`robots.txt` before adding paths. The connector does not fetch `robots.txt`.
See [shared configuration](README.md#shared-configuration) for installation
and sync intervals.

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

Set `api_endpoint` to an HTTPS origin with a DNS name, an optional port and
no trailing slash. Enter 1 to 256 unique absolute paths. Each path uses
up to 508 bytes in UTF-8. Use letters, numbers, `_`, `-`, `.`, `~` and
single slashes.
Enter Unicode directly, for example `/čas/`. Percent escapes, query strings,
fragments and `.` or `..` path segments are rejected.

## Readers and documents

**Every fixed reader can search every indexed page.** The connector uses
anonymous requests without cookies, credentials or environment proxies.
Verify that the writer's network cannot reach private content through the
configured name.
The connector does not enforce a network boundary.

Each path identifies one document. Its title comes from `<title>` or falls
back to the path. Its link uses the configured origin and path. Text comes
from the HTML response. The connector skips scripts, styles, templates,
iframes, SVG, `noscript`, `hidden`, `aria-hidden="true"`, `data-nosnippet` and
simple inline styles such as `display: none` and `visibility: hidden`.
It runs no JavaScript and cannot determine visibility from stylesheets.
Do not rely on presentation rules to protect private text.

## Scan limits

The connector identifies itself as `FyrrBot/<SDK version>`. It excludes
pages with `noindex`, `none`, `noarchive`, `nosnippet` or `max-snippet:0` in
[robots directives](https://developers.google.com/search/docs/crawling-indexing/robots-meta-tag)
from `<meta name="robots">`, `<meta name="FyrrBot">` or any `X-Robots-Tag`
header. A `nofollow` directive alone permits indexing.

Each page must return HTTP 200, no content range, and `Content-Type: text/html`
with an optional UTF-8 charset. The connector requests uncompressed pages
and accepts up to 16 MiB per response. Compressed pages, invalid UTF-8,
conflicting encoding declarations, unclosed hidden elements,
empty body text, redirects and HTTP errors including 404 stop the scan.
Remove obsolete paths from the scope. Earlier copies can remain searchable
until content sync or reconciliation confirms deletion with two complete
scans that both leave the page out.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Explicitly link
`usr:public:public-docs` in the directory for the example source. This
principal represents an anonymous visitor. It appears in the member snapshot
only when at least one indexed revision matches. Anyone linked to it can
search all confirmed public pages in that source.

Two anonymous scans must agree on grants for the indexed revisions. A
changed page needs fresh proof. A failed read of any path invalidates the
entire anonymous scan. Two such failures can revoke all public grants.
If only one of the scans finds any page, the run stops and can leave
previous grants in force.
