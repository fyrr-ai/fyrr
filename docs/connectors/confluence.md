# Confluence Cloud connector

> **In short**
>
> - **Reads** the current pages of the spaces you select, nested pages too.
> - **Leaves out** comments, attachments, media, blog posts and old versions.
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

Macros are not expanded, and linked content is not read. A page that is archived, or that
the service account can no longer open, is removed.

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
