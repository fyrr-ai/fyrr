# MediaWiki and Wikipedia connector

Use `type = "mediawiki"` for a public MediaWiki site or a single language
edition of Wikipedia. Each source reads 1 to 256 pages by numeric page ID.
It never follows links, expands categories or crawls the site.

## Setup

Use MediaWiki 1.35 or later with anonymous access to the
[Action API](https://www.mediawiki.org/wiki/API:Revisions). Open **Page
information** on each page and copy its **Page ID**. Use each ID once.
See [shared configuration](README.md#shared-configuration) for installation
and sync intervals.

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

Replace the example address with a monitored public email. Each request
sends it in `FyrrBot/<SDK version> (<contact_email>)` under the
[Wikimedia User-Agent policy](https://foundation.wikimedia.org/wiki/Policy:Wikimedia_Foundation_User-Agent_Policy).

Set `api_endpoint` to the HTTPS origin without a trailing slash. For a wiki
at `https://wiki.example.org/api.php`, use `api_endpoint = "https://wiki.example.org"`
and `script_path = ""`. The default `/w` locates both `api.php` and `index.php`
on Wikipedia.

## Readers and documents

**Every fixed reader can search every selected page.** The connector asks
MediaWiki to [verify anonymous access](https://www.mediawiki.org/wiki/API:Assert).
Requests carry no credentials or session cookies. Choose a wiki that
serves public content to the writer's network.

The page ID stays stable across renames. Each document includes the title,
the current main revision's raw wikitext or plain text, the revision timestamp
and a link by page ID. Markup and redirect instructions remain in the text.
The connector skips revision history, file downloads and template expansion.

## Scan limits

Requests run serially in groups of up to three pages with
[`maxlag=5`](https://www.mediawiki.org/wiki/Manual:Maxlag_parameter).
Every requested ID must appear exactly once, including IDs explicitly marked
missing. An API error, warning, continuation, hidden or suppressed revision,
or unsupported content model fails the scan. Earlier copies can remain
searchable on failure. Deletion and reconciliation require two complete
scans with matching sets of live page IDs.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). For the example
source, explicitly link `usr:public:wikipedia-en` in the directory. Everyone
linked to this principal can search all confirmed public pages in the source.
It appears in the member snapshot only when at least one page matches.

Two anonymous scans must agree on grants for the indexed revisions. A
changed page needs fresh proof. A failed scan proves no access, so two
failures can revoke all public grants, including those for other pages.
Disagreement stops the run and can leave previous grants in force.
