# Confluence Cloud connector

> **In short**
>
> - **Reads** current pages and nested pages. You can include
>   [footer comments](#footer-comments-needs-v030) and [attachments](#attachments-needs-v030).
> - **Leaves out** inline comments, embedded media, blog posts and old versions.
> - **Needs** the API token of a service account.
> - **Rights with `sync`** come from Confluence, for
>   [the accounts you list](#synchronized-access).

For a server that you run yourself, use
[Confluence Data Center](confluence-dc.md).

## Setup

1. Create a service account and a [scoped API
   token](https://support.atlassian.com/user-management/docs/manage-api-tokens-for-service-accounts/)
   with `read:page:confluence`. Put it into `FYRR_CONFLUENCE_TOKEN` in the writer's
   environment.
2. Open `https://<site>.atlassian.net/_edge/tenant_info` and copy the `cloudId`.
3. Find the numeric ID of each space: it is the `spaceId` of any
   [page](https://developer.atlassian.com/cloud/confluence/rest/v2/api-group-page/) in it.
   The space's key and a page's ID are something else.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "engineering-wiki"
type = "confluence"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
site_url = "https://acme.atlassian.net"
cloud_id = "11111111-1111-4111-8111-111111111111"
api_token = { env = "FYRR_CONFLUENCE_TOKEN" }

[sources.scope]
spaces = [12345, 67890]
```

- **`site_url`** has no `/wiki` and no trailing slash.
- **`spaces`** holds 1 to 256 IDs.

With `fixed`, the restrictions of spaces and pages are not copied. Let the service account
open only pages that all your readers may see.

## Documents

Each page is one document with the ID `confluence:<cloud-id>:page:<page-id>`. It holds the
title and the page's text. The ID stays when the page is renamed or moves to another
selected space.

| Field | Value |
| --- | --- |
| `source_type` | `confluence-page` |
| `project` | The space ID |
| `status` | `current` |
| `updated_at` | When the current version was created |

**[Search filters](../mcp-tools.md#shared-connector-attributes-needs-v030) (needs v0.3.0).** Use the page creator's Atlassian account ID in `authors`. Filter by `project_name`
with the space key in the page link. To use a full name instead, set
`space_names = [{ id = 42, name = "Engineering" }]` under `[sources.scope]` for
a space in `spaces`. The page list omits full names. Changes to these names
apply on the next page edit without a separate lookup.

Macros are not expanded, and linked content is not read. A page that is archived, or that
the service account can no longer open, is removed.

## Footer comments (needs v0.3.0)

To find decisions in the discussion below a page, give the service account's token
the additional scope `read:comment:confluence` and set `comments = true` in
`[sources.scope]`. The default is `false`.

Footer comments and replies have the same readers as the page. Each part of a long
comment repeats the author's Atlassian account ID, posting date and direct link.
If Confluence supplies no author ID, the byline says `unknown`.

fyrr skips comments the API marks as restricted or does not list as current,
along with their replies. It leaves out
[inline comments](https://support.atlassian.com/confluence-cloud/docs/comment-on-pages-and-blog-posts/)
because some are visible only to editors.

The next content sync picks up additions, edits and deletions even when the page's
`updated_at` stays the same. With `sync`, both access checks read the discussion too.
Each pass follows all [comment pages](https://developer.atlassian.com/cloud/confluence/rest/v2/api-group-comment/)
and checks every comment for replies. Each edited comment takes one more request for
its original author and date.

For large discussions, allow enough time for both passes. If a worker reaches the
default 10-minute limit, raise [`--timeout`](../cli.md#sync-sources) on `writer sync`
or `writer serve`. If listing pages and reading discussions together exceed 10,000
requests per pass, split the spaces into smaller sources. The document size limit
applies to the whole page including its discussion.

## Attachments (needs v0.3.0)

To search files attached to pages, set `include_attachments = true` under
`[sources.scope]`, give the token `read:attachment:confluence` and install the
`documents` extra of `fyrr-connectors`. The default is `false` and makes no
attachment requests.

Each file is a separate `confluence-attachment` document. A hit names the page
and file and links to the page. Its `project` is the space name, falling back
to the space key or ID. The file has the page's readers. With `sync`, both
access passes check the listed file version and reuse the page's permission
check for each account. A changed or missing version loses its grant.

Each pass [lists attachments](https://developer.atlassian.com/cloud/confluence/rest/v2/api-group-attachment/)
in groups of 25 per page, even on unchanged pages. An incremental content read
skips downloads for matching indexed versions. Each new or changed file takes
one [download request](https://developer.atlassian.com/cloud/confluence/rest/v1/api-group-content---attachments/)
and usually one redirect. A second pass confirms deletions. Files without
text have no indexed version, so fyrr can download them again. A full read
downloads all eligible files. Listings, downloads and redirects count toward
the limit of 10,000 requests per pass.

fyrr reads UTF-8 text, Markdown, CSV, HTML, PDF, DOCX, XLSX and PPTX.
`writer sync` and [`writer status --sources`](../cli.md#status) count files over
`writer.document_max_bytes` or 16 MiB as `too_large`, unknown formats as
`unsupported_type` and blank files or scans without a text layer as
`without_text`. A commit removes any previously indexed text for these files.

## Synchronized access

Confluence itself answers whether a person may open a page. You list the people, and the
service account asks for each of them:

1. Add the scope `read:content.permission:confluence` to the token, and make the service
   account a Confluence administrator. Otherwise it cannot ask about other people.
2. Set the [encryption key](access.md#set-it-up) and use this source, with up to 64
   Atlassian account IDs:

   ```toml
   [[sources]]
   id = "engineering-wiki"
   type = "confluence"
   permissions = "sync"

   [sources.intervals]
   permissions = "15m"
   members = "15m"

   [sources.settings]
   site_url = "https://acme.atlassian.net"
   cloud_id = "11111111-1111-4111-8111-111111111111"
   api_token = { env = "FYRR_CONFLUENCE_TOKEN" }

   [sources.scope]
   spaces = [12345, 67890]
   account_ids = ["account-id"]
   ```

3. [Connect](access.md#connect-accounts-to-people)
   `usr:atlassian.net:<cloud-id>:<account-id>` to each person.

Each page takes one [permission
check](https://developer.atlassian.com/cloud/confluence/rest/v1/api-group-content-permissions/)
for every account, and one pass may make 10,000 requests. So divide 10,000 by the number
of accounts to get the most pages a source can have: with 64 accounts, 156 pages. Above
that, the run fails before the first check with `provider_failure`. List fewer accounts,
or split the spaces into several sources.
