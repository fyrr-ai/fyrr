# Confluence Data Center connector

> **In short**
>
> - **Reads** the current pages of one space, as the service account sees them.
> - **Leaves out** comments, attachments, linked content and personal spaces.
> - **Needs** a personal access token of an account that can read the space.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

For Atlassian's cloud, use [Confluence Cloud](confluence.md).

## Setup

1. Create an account for the connector with read access to the space, and a [personal
   access
   token](https://confluence.atlassian.com/enterprise/using-personal-access-tokens-1026032365.html)
   for it. Put the token into `FYRR_CONFLUENCE_DC_TOKEN` in the writer's environment.
2. Add the source, then [try it and publish it](README.md#add-a-source).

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

- **`api_endpoint`** is the HTTPS address of the server, without a path.
- **`context_path`** is the path under which Confluence runs, without a trailing slash.
  Leave it out when Confluence runs at the root.
- **`space_key`** is the key of a global space, in the exact case that Confluence shows.

`api_endpoint` and `context_path` together must be the base URL that is set in Confluence.
Otherwise every scan fails. [The reason](README.md#when-a-connector-fails) is
`confluence_dc_pagination_invalid`.

With `fixed`, readers get every page that the account can open, restricted pages and the
output of macros included.

## Documents

Each page is one document with the ID `confluence-dc:page:<id>`. It holds the title and the
text of the rendered page.

| Field | Value |
| --- | --- |
| `source_type` | `confluence-dc-page` |
| `project` | The space key |
| `status` | `current` |
| `updated_at` | When the page last changed |

Scripts, styles and embedded frames are skipped. A page where one of them is never closed
goes into quarantine.

## Limits

- The connector reads 25 pages in one request. If the answer is larger than 16 MiB, the
  connector retries the same offset with half as many pages. One page over that size stops
  the scan.
- If Confluence reports a total number of pages, it must match the number of pages read.
  The scan fails when that total counts pages that the account cannot open, or changes
  meanwhile.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal access token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_token = { env = "FYRR_CONFLUENCE_DC_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:dc-handbook:alice` to Alice. A
page must look the same to her as to the connector's account. A macro that shows each person
something else hides the page from her.
