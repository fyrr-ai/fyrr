# Confluence Data Center connector

> **In short**
>
> - **With `fixed`**, everyone in `readers` sees every page the account can open in the
>   selected spaces, including restricted pages and the output of macros.
> - **Reads** current pages in one space or [several spaces](#choose-spaces-needs-v030).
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

## Choose spaces (needs v0.3.0)

To follow all current global spaces the account can open, replace the scope above with
this one. The next run picks up new spaces. Personal and archived spaces stay out.

```toml
[sources.scope]
space_keys = ["*"]
exclude = ["HR"]
```

For just two spaces, use `space_keys = ["ENG", "OPS"]`. The optional `exclude` wins
over either selection. Use the exact case of each key. If the account cannot list a
named space (including an exclusion), or the selection is empty, the run fails with
`confluence_dc_space_invalid`. Check the keys and the account's access.

Keep `space_key` for one space without a space list request. Switching to `space_keys`
keeps page IDs and republishes each page once. With `sync`, run content before
permissions so each reader can prove access to the new revision.

If a space returns `403`, `404` or `500`, its indexed pages stay while other spaces
continue. With `sync`, a refusal hides those pages and a temporary failure preserves
existing grants. `writer status` counts unread spaces by reason. With `["*"]`, two
complete walks that both miss a space remove its pages.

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

For example, 5,000 pages in one space take 200 requests per walk at 25 pages per
request. With `space_keys`, add one request per 25 spaces listed, including exclusions.
For 10 spaces of 500 pages each, that makes 201 requests per walk. Each space starts
a new batch. Confirming deletions takes a second walk. Comments and attachments are
not supported and cost no requests.

If a source exceeds 100,000 documents or 10,000 requests, split the spaces between
sources using separate lists of keys.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal access token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_token = { env = "FYRR_CONFLUENCE_DC_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:dc-handbook:alice` to Alice. A
page must look the same to her as to the connector's account. With `space_keys`, her
own token must also list the space. A failed page request with `400` or `403` hides
that space from her without affecting other spaces or readers. A macro that shows each person
something else hides the page from her.
