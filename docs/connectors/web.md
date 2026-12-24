# Web connector

> **In short**
>
> - **Reads** the public HTML pages you list, on one HTTPS site.
> - **Never follows** links, redirects or embedded content, and runs no JavaScript.
> - **Needs** no credential.
> - **Rights with `sync`** come from [public pages](#synchronized-access).

## Setup

1. Choose pages that you may index. Check the site's terms and its `robots.txt`
   yourself: the connector does not read that file.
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

**Check that `api_endpoint` cannot lead to private pages.** The connector asks for the
pages from the writer's network, without cookies or credentials. It does not check which
server the name points to. It ignores `HTTP_PROXY` and `HTTPS_PROXY`, so the writer must
reach the site directly.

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

The connector calls itself `FyrrBot/<SDK version>`. It leaves out a page with `noindex`,
`none`, `noarchive`, `nosnippet` or `max-snippet:0` in its [robots
directives](https://developers.google.com/search/docs/crawling-indexing/robots-meta-tag):
`<meta name="robots">`, `<meta name="FyrrBot">` or an `X-Robots-Tag` header. A page with
only `nofollow` is indexed.

## Limits

**One bad page stops the whole scan**, so remove paths that no longer exist. Each page
must:

- answer with status 200, without a redirect;
- be `text/html` in UTF-8, uncompressed, and at most 16 MiB;
- contain some text, and close every element that the connector [skips](#documents).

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

All of them see the same pages. If one page fails in both passes, nobody can read the source
until a later run succeeds.
