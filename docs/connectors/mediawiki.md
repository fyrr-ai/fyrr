# MediaWiki and Wikipedia connector

> **In short**
>
> - **Reads** the pages you list on one public MediaWiki site, such as one language of Wikipedia.
> - **Never follows** links or categories, and leaves out old versions and files.
> - **Needs** no credential, only a contact e-mail address.
> - **Rights with `sync`** come from [public pages](#synchronized-access).

## Setup

1. Check that the wiki runs MediaWiki 1.35 or newer and lets anonymous visitors use its API.
2. On each page, open **Page information** and copy the **Page ID**.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "wikipedia-en"
type = "mediawiki"
permissions = "fixed"
readers = ["grp:research"]

[sources.settings]
api_endpoint = "https://en.wikipedia.org"
contact_email = "ops@example.org"
script_path = "/w"

[sources.scope]
page_ids = [15580374]
```

- **`contact_email`** is sent with every request, because [Wikimedia's
  rules](https://foundation.wikimedia.org/wiki/Policy:Wikimedia_Foundation_User-Agent_Policy)
  ask for a contact. Use a public address that somebody reads.
- **`api_endpoint`** is the HTTPS address of the site, without a trailing slash.
- **`script_path`** is the path of `api.php`, by default `/w`. For
  `https://wiki.example.org/api.php` set it to `""`.
- **`page_ids`** holds 1 to 256 pages.

## Documents

Each page is one document with the ID `mediawiki:page:<id>`. It holds the title and the
page's text as it is written, with its wiki markup. Templates are not expanded. The ID
stays when the page is renamed.

| Field | Value |
| --- | --- |
| `source_type` | `mediawiki-page` |
| `updated_at` | When the current version was saved |

A page that the wiki reports as missing is removed.

## Limits

- **One hidden or unsupported page stops the whole scan.** The connector reads three pages
  in one request.
- **A busy wiki stops it too.** When the wiki answers that its database is [too far
  behind](https://www.mediawiki.org/wiki/Manual:Maxlag_parameter), the scan fails, and the
  next run starts again.

## Synchronized access

With `sync`, fyrr checks that anybody can read the pages, and you decide who finds them:

1. [Set up `sync`](access.md#set-it-up) in a new source: the encryption key, the mode and both
   intervals, without `readers`.
2. Add `usr:public:wikipedia-en` to the `readers` of each API key, or to
   `identity.stdio_readers`, that may find them. The last part is the source's `id`. **For
   people who sign in, use `fixed` instead.** A directory snapshot can link this account
   to one person only: linked to several, it gives access to none of them.

All of them see the same pages. If one page fails in both passes, nobody can read the source
until a later run succeeds.
