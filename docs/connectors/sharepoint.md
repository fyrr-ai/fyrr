# SharePoint Online connector

> **In short**
>
> - Reads published modern pages, news posts and an optional library folder on one site.
> - Sync permissions for selected Entra users or choose fixed readers.
> - Every fixed reader can search every indexed page and file, including restricted content.

## Setup

1. Use a dedicated work or school account with read access to the site.
   Obtain a Microsoft Graph access token
   with [`Sites.Read.All`](https://learn.microsoft.com/en-us/graph/api/sitepage-list?view=graph-rest-1.0).
   Prefer delegated access to limit visibility to that account. Supply the
   token through the writer's environment and replace it before expiry.
   The connector does not refresh tokens.
2. [Look up the site by path](https://learn.microsoft.com/en-us/graph/api/site-getbypath?view=graph-rest-1.0)
   with `GET /v1.0/sites/contoso.sharepoint.com:/sites/engineering`.
   Copy the entire `id` from the response, including the hostname and both GUIDs.
3. Choose [delegated access checks](#delegated-access-checks) for site
   permissions. In fixed mode, allow only readers who may see all pages
   and files. SharePoint membership changes do not affect fixed readers.
   Neither mode interprets audience targeting as an access control.

## Configuration

Install the `sharepoint` extra as described in [shared configuration](README.md#shared-configuration).
`settings.api_endpoint` defaults to `https://graph.microsoft.com`. Any override
receives all configured bearer tokens. Use a trusted HTTPS origin. Plain
HTTP is restricted to loopback tests.

```toml
[[sources]]
id = "engineering-pages"
type = "sharepoint"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_SHAREPOINT_TOKEN" }

[sources.scope]
site_id = "contoso.sharepoint.com,11111111-1111-4111-8111-111111111111,22222222-2222-4222-8222-222222222222"
```

## Delegated access checks

Choose `permissions = "sync"` and remove `readers` from the example above.
Set the [identity encryption key](README.md#shared-configuration) and add
these tables under the same source.

```toml
[sources.intervals]
permissions = "15m"

[[sources.settings.profiles]]
user_id = "44444444-4444-4444-8444-444444444444"
access_token = { env = "FYRR_GRAPH_READER_TOKEN" }
```

Each profile needs delegated `Sites.Read.All` and access to its Graph
profile. Follow the [OneDrive identity and token requirements](onedrive.md#delegated-access-checks).
Use a separate token for each account. The connector checks the exact
lowercase user ID and requires `accountEnabled = true` from `/v1.0/me`.
Map verified readers to `usr:graph:<host>:<user-id>`, using the lowercase
Graph API host with any explicit port.

Each permissions or members sync scans the site with the primary token
and repeats the scan with each delegated token, including file downloads.
A reader gets only the pages and files whose version, text and metadata
match both the primary scan and the index. A new page version or file
`eTag` requires fresh proof even if the extracted text is unchanged.
Only users with a match appear as members. Two scans must agree.
A primary scan failure leaves previous grants in place until the next
successful permissions sync and commit. A denied or incomplete delegated
scan excludes that profile from the entire source, including pages if the
configured library cannot be read. An empty profile list grants nobody access.

## Adding a document library

To include files alongside pages, [list the site's document libraries](https://learn.microsoft.com/en-us/graph/api/drive-list?view=graph-rest-1.0)
with `GET /v1.0/sites/{site-id}/drives`. Copy the desired drive's `id`.
[List its folders](https://learn.microsoft.com/en-us/graph/api/driveitem-list-children?view=graph-rest-1.0)
with `GET /v1.0/drives/{drive-id}/root/children` and copy the folder's
`id`. Append the following table to the source above.

```toml
[sources.scope.library]
drive_id = "b!docs"
folder_id = "01ABC"
include_documents = false
```

Omit this table to read only pages. The connector confirms the site lists
the selected drive as a document library and reads its folder's direct
`.txt` and `.md` files. Install the `documents` extra and set
`include_documents = true` to also extract PDF, DOCX, XLSX and PPTX files.
The [OneDrive](onedrive.md#documents-and-limits) download, version,
folder and quarantine checks apply. The site, pages and library share
the same request budget for each scan.
Each file has type `sharepoint-file`, root ID
`sharepoint:<site-id>:file:<drive-id>:<item-id>` and the site ID as `project`.

The publication filter below applies only to pages. Files use the version
visible to the account, which may include unpublished edits. Choose a folder
whose contents all fixed readers may see when using fixed permissions.

## Documents and limits

Each `sharepoint-page` has the root ID `sharepoint:<site-id>:page:<page-id>`.
The site ID becomes `project`, `webUrl` links to the original page and
`lastModifiedDateTime` becomes `updated_at`. The title precedes plain text
from horizontal and vertical text web parts. Pages without text web parts
contribute only their title. Lists, comments, other web parts,
embedded resources and subsites are excluded.

Each scan checks the full site ID returned by Graph and requires page
and file URLs under that site's HTTPS address. The connector follows
continuations only on the same origin and collection.

The connector lists page IDs and [publication states](https://learn.microsoft.com/en-us/graph/api/resources/publicationfacet?view=graph-rest-1.0).
It fetches the [page canvas](https://learn.microsoft.com/en-us/graph/api/sitepage-get?view=graph-rest-1.0)
only for `published` [major versions](https://support.microsoft.com/en-gb/sharepoint/sites-pages/compare-page-versions-in-sharepoint)
such as `2.0` without a checkout. The page ID, state and version must still
match when the content arrives. A mismatch or malformed response stops the scan.

Graph reports the version visible to the token. If that version is a draft,
a checkout or a minor version, the connector skips the page even if an older
published version exists. It does not retrieve version history or independently
verify approval or scheduling. A skipped or unpublished page can disappear from
fyrr after two complete scans that both leave it out and a writer commit.
The same rule applies to removed or empty files.
