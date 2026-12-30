# MediaWiki and Wikipedia connector

> **In short**
>
> - **Reads** selected pages or whole namespaces (needs v0.3.0) on one MediaWiki site.
> - **Never follows** links or categories, and leaves out old versions and files.
> - **Needs** a contact e-mail address and, for a [private wiki](#private-wikis-needs-v030), a bot password.
> - **Rights with `sync`** come from [public pages](#synchronized-access) only.

## Setup

1. Check that the wiki runs MediaWiki 1.35 or newer. For a public source, check that anonymous visitors can use its API.
2. Choose the namespaces to read, or open **Page information** on each page and copy its **Page ID**.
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

Choose exactly one scope. Neither has a default.

- **`page_ids`** holds 1 to 256 page IDs.
- **`namespaces`** (needs v0.3.0) takes one or more distinct, non-negative namespace
  IDs. To read all articles on a small wiki, replace the scope above with

  ```toml
  [sources.scope]
  namespaces = [0]
  ```

  Use `[0, 1]` to include article talk pages too. Every run lists the pages in each
  namespace with [`list=allpages`](https://www.mediawiki.org/wiki/API:Allpages),
  skipping redirects. New pages appear on the next run.

## Private wikis (needs v0.3.0)

**Everyone in `readers` can see everything the bot account can open within the
selected pages or namespaces.** fyrr does not check each reader's wiki permissions.
Use a dedicated account that can read only what you want to share.

1. Give the account `read` access to the pages. Open `Special:BotPasswords` on
   your wiki and [create a bot password](https://www.mediawiki.org/wiki/Manual:Bot_passwords)
   named `fyrr`. The default **Basic rights** include `read`. Leave **High-volume
   editing** and all other optional grants unchecked.
2. Set `FYRR_MEDIAWIKI_PASSWORD` in the writer's environment to the generated
   bot password. Copy the full login name, including `@fyrr`, into `username`.
3. Use `type = "mediawiki-bot"` with `permissions = "fixed"`. Both scopes work.
   This example reads the articles.

```toml
[[sources]]
id = "handbook"
type = "mediawiki-bot"
permissions = "fixed"
readers = ["grp:research"]

[sources.settings]
api_endpoint = "https://wiki.example.org"
contact_email = "ops@example.org"
username = "Reader@fyrr"
password = { env = "FYRR_MEDIAWIKI_PASSWORD" }

[sources.scope]
namespaces = [0]
```

`fyrr config check --no-env` refuses `sync` for this source. If a run reports
`mediawiki_login_failed`, check the API path, the full login name and the bot
password. A failed login stops the walk without confirming deletions.
Login timeouts, HTTP 429 and 5xx responses also cause `mediawiki_login_failed`
without a retry, and MediaWiki temporarily throttles repeated wrong passwords.

## Documents

Each page is one document with the ID `mediawiki:page:<id>`. It holds the title and the
page's text as it is written, with its wiki markup. Templates are not expanded. The ID
stays when the page is renamed.

| Field | Value |
| --- | --- |
| `source_type` | `mediawiki-page` |
| `updated_at` | When the current version was saved |

Both scopes use the same document ID. A page is removed only after two complete
walks miss it. An incomplete listing deletes nothing.

## Limits

fyrr lists all selected namespaces before fetching any page text. If they contain
more than 100,000 non-redirect pages in total, the run fails with `document_limit`
before sending or deleting any document.

The limit of 10,000 requests per walk usually matters first. A bot login uses two
requests per walk. With anonymous access to one namespace,
full listing batches of 500 and no retries, 29,820 pages take 60 requests to list
and 9,940 to read the text, three pages at a time. Page 29,821 triggers
`request_limit`. [Split the source](README.md#what-every-connector-does) by
namespace or select specific pages with `page_ids`.

A hidden, unsupported or unreadable page goes into quarantine (needs v0.3.0). The
next run retries it even if it has not changed. A failed request for one page does
not count as confirmation that the page is missing.

The scan fails if every page goes into quarantine. This includes pages whose text exceeds
`writer.document_max_bytes` or that cannot fit in `writer.commit.group_max_bytes`
after encoding and allowing space for each chunk and its vectors.
The scan also fails if a batch is incomplete or the wiki says its database is [too far
behind](https://www.mediawiki.org/wiki/Manual:Maxlag_parameter).

With `fixed`, readers keep the last good version. With `sync`, the next
[permissions run](access.md#what-readers-see-when-something-changes) hides it until
access to the current version is confirmed.

## Synchronized access

With `sync`, fyrr checks that anybody can read the pages, and you decide who finds them:

1. [Set up `sync`](access.md#set-it-up) in a new source: the encryption key, the mode and both
   intervals, without `readers`.
2. Add `usr:public:wikipedia-en` to the `readers` of each API key, or to
   `identity.stdio_readers`, that may find them. The last part is the source's `id`. **For
   people who sign in, use `fixed` instead.** A directory snapshot can link this account
   to one person only: linked to several, it gives access to none of them.

All of them see the same pages.

With `namespaces`, an incomplete listing or a `request_limit` error during
either listing or text retrieval stops the permissions or members run. The last
published rights stay in force.

If the wiki refuses anonymous access in both passes (HTTP 401, 403, 404 or
`readapidenied`), nobody can read the source until a later run succeeds.
The same applies when both passes fail during text retrieval for another reason,
such as a redirect to a login page.
