# Confluence Data Center connector

One source reads the title and rendered text of current pages in a single
Confluence Data Center space. For Confluence Cloud use [confluence](confluence.md).

## Setup

Create a dedicated account with read access to the selected space and store its
[personal access token](https://confluence.atlassian.com/enterprise/using-personal-access-tokens-1026032365.html)
in `FYRR_CONFLUENCE_DC_TOKEN`. Set the HTTPS origin and the application context
path separately. Use a trusted origin because it receives every token.
Omit `context_path` at the origin root. Otherwise use slash-prefixed segments
of ASCII letters, digits, underscores or hyphens, with no trailing slash.
Set `space_key` to a global space key of 1–255 ASCII letters, digits or
underscores. Match the exact case returned by the API. Personal spaces are unsupported.
Install the `confluence-dc` extra as described in
[shared configuration](README.md#shared-configuration).

```toml
[[sources]]
id = "dc-handbook"
type = "confluence-dc"
permissions = "fixed"
readers = ["grp:team"]

[sources.settings]
api_endpoint = "https://docs.example.org"
context_path = "/confluence"
api_token = { env = "FYRR_CONFLUENCE_DC_TOKEN" }

[sources.scope]
space_key = "DOCS"
```

## Visibility and limits

**Every fixed reader can read every page visible to the service account** in
the selected space, including restricted pages and any macro content rendered
for that account. Choose readers accordingly. Access changes in Confluence
do not update the reader list.

The connector reads the [space page list](https://developer.atlassian.com/server/confluence/pagination-in-the-rest-api/)
with `space`, `version` and `body.view` expanded. It extracts plain text from
HTML and skips scripts, styles, templates, iframes and noscript content.
It does not fetch comments, attachments or linked resources.
Each `confluence-dc-page` document has a
stable root ID of `confluence-dc:page:<numeric-id>` and includes the page
link, space key, status and update time as metadata.

A scan starts at 25 pages per request. If the decoded HTTP response exceeds
16 MiB, the connector retries the same offset with half as many pages and
keeps the smaller batch size. A single page over that response limit stops
the scan. A scan stops at 100,000 pages or 10,000 requests including retries,
whichever comes first. Smaller batches can hit the request limit sooner.

An unclosed skipped element puts the page into quarantine.
A content sync alone leaves previously published text visible to existing
readers. In sync mode a successful permission sync and commit revoke access
to that page, even if they run before the content sync. Fixed readers can
still see the old text until a replacement or deletion is published.

The response base URL must match the configured site. The connector checks
`_links.next` and constructs the next request locally. It expects offsets to
advance by the number of results returned. Without a next link, the current
batch must be the last. Unexpected list fields, HTTP `Link` headers,
duplicate IDs, wrong spaces and non-current pages fail the scan.

When the [response includes a total count](https://developer.atlassian.com/server/confluence/rest/v1002/api-group-space/),
every batch must report the same `totalCount` and the final number of pages
read must match it. If that count includes pages hidden from the account,
or changes mid-scan, the scan fails. Without a count, a truncated response
that omits the next link can look complete. Deletion requires two complete
scans that agree on the remaining IDs and a writer commit.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the service
account token. Add up to 64 profiles with unique, stable user IDs. Use a
dedicated personal token and environment variable for each account.

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_token = { env = "FYRR_CONFLUENCE_DC_ALICE" }
```

Check token ownership before linking `usr:profile:dc-handbook:alice` to
Alice in the directory. A wrong binding can expose restricted pages. Sync
members and permissions and commit after changing a binding.

With profiles configured, permission and member runs read the space twice
as the service account and each available reader. Both passes must agree
on grants. Each reader gets only the pages whose rendered text and metadata
match the service account and the published revision. Personalized macros
can prevent a match. Only readers with at least one match appear as members.

A missing personal token or a failed personal read, even on the last page,
excludes that reader for the whole space on that pass. An empty profile
list grants nobody access. A successful permission sync can revoke access
before content deletion. Service account failures, conflicting grants or
duplicate tokens stop the run and can leave previous grants in effect.
