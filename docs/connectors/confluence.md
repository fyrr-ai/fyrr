# Confluence Cloud connector

> **In short**
>
> - **With `fixed`**, everyone in `readers` sees every page the service account can
>   open in the selected spaces, including restricted pages. Limit the account's access
>   to what all those readers may see.
> - **With `sync`**, [list up to 64 accounts](#synchronized-access) per source.
>   At 64 accounts, a pass can check at most 156 pages.
> - **Reads** current pages and nested pages. You can include
>   [footer comments](#footer-comments-needs-v030) and [attachments](#attachments-needs-v030).
> - **Leaves out** inline comments, embedded media, blog posts and old versions.
> - **Needs** the API token of a service account.

For a server that you run yourself, use
[Confluence Data Center](confluence-dc.md).

## Setup

1. Create a service account and a [scoped API
   token](https://support.atlassian.com/user-management/docs/manage-api-tokens-for-service-accounts/)
   with `read:page:confluence`. Put it into `FYRR_CONFLUENCE_TOKEN` in the writer's
   environment.
2. Open `https://<site>.atlassian.net/_edge/tenant_info` and copy the `cloudId`.
3. [Choose spaces by key](#choose-spaces-by-key-needs-v030) or use numeric IDs as
   below. The ID of a space is the `spaceId` of any
   [page](https://developer.atlassian.com/cloud/confluence/rest/v2/api-group-page/) in it.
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

## Choose spaces by key (needs v0.3.0)

Only `space_keys` needs the additional token scope `read:space:confluence`. Replace
`spaces` with the following scope to follow all current team spaces except HR.
The next run picks up new spaces.

```toml
[sources.scope]
space_keys = ["*"]
exclude = ["HR"]
```

- `["*"]` selects only current spaces of type `global`, `collaboration` or
  `knowledge_base`. It skips personal, sample and unknown space types.
  Selection by key always skips archived, trashed and other non-current spaces.
- For specific spaces, use `space_keys = ["ENG", "OPS"]`. To include a current
  personal space, name its exact key, for example `space_keys = ["ENG", "~jane@example.com"]`.
  Preserve spaces, punctuation and Unicode characters in `space_keys` and `exclude`.
  Use `*` on its own. The optional `exclude` wins over either selection.
- Match the case of each key. If the account cannot list a named key, including an
  exclusion, or the selection is empty, the run fails. Check the keys and access.

A source with `spaces` skips discovery and keeps its revisions. Switching to
`space_keys` keeps document IDs and republishes each page and attachment once to record
its space in the revision. With `sync`, run content before permissions.

If listing one space's pages returns `403`, `404` or `500`, its indexed pages and
attachments stay while other spaces continue. With `sync`, a refusal hides the
space's content and a temporary failure preserves existing grants. `writer status`
counts unread spaces by reason. With `["*"]`, two complete lists that both omit a
space remove its documents. A failed space list cannot confirm a deletion.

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

## Request limits

For **5,000 pages in one space**, one content pass takes the following number of
requests. These figures assume 25 pages per request, empty comment and attachment
lists, no retries and one [space list](https://developer.atlassian.com/cloud/confluence/rest/v2/api-group-space/)
request with `space_keys`.

| Content | `spaces` | `space_keys` |
| --- | ---: | ---: |
| Pages only | 200 | 201 |
| Pages and footer comments | 5,200 | 5,201 |
| Pages and attachments | 5,200 | 5,201 |
| Pages, footer comments and attachments | 10,200 | 10,201 |

The last row exceeds **10,000 requests per pass** even before reading replies or
downloading files. Split the spaces into smaller sources or turn off an option.
Each space starts a new batch of pages. Discovery lists up to 250 spaces per request,
including spaces you exclude. Confirming deletions takes a second pass.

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

Both `permissions` and `members` make two passes each. In each pass, fyrr checks
only pages whose current revision matches the index. It asks Confluence for one
[read decision](https://developer.atlassian.com/cloud/confluence/rest/v1/api-group-content-permissions/)
per page and account. The [v2 permissions API](https://developer.atlassian.com/cloud/confluence/rest/v2/api-group-content-permissions/)
returns only direct permissions for one page. Its restriction state omits
inherited restrictions. The [v1 search expansion](https://community.developer.atlassian.com/t/new-confluence-v2-content-permissions-rest-apis/103298)
can omit permission entries. Neither proves that two pages have the same readers.

Each pass allows **10,000 permission requests**, including retries. The
[page listing](#request-limits) has a separate budget. These figures assume no retries.

| Accounts | Maximum matching pages | Checks per pass | Checks per permissions run |
| ---: | ---: | ---: | ---: |
| 20 | 500 | 10,000 | 20,000 |
| 64 | 156 | 9,984 | 19,968 |

For 5,000 matching pages and 150 accounts, a permissions run would need
750,000 checks per pass, or 1,500,000 in total. A source rejects more than
64 accounts at configuration time. If matching pages × accounts exceeds
10,000, the pass stops before its first permission check. On
`provider_failure: request_limit` (needs v0.3.0), list fewer accounts or
split the spaces into non-overlapping sources.
