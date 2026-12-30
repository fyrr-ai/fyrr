# SharePoint Online connector

> **In short**
>
> - **Reads** published pages and news posts plus an [optional library folder](#add-a-library-folder)
>   on one site, or [multiple sites and all their libraries](#read-multiple-sites-needs-v030).
> - **With fixed readers**, even a file restricted to a few people in SharePoint
>   is visible to **everyone in `readers`**. Check the contents of every selected library.
> - **Leaves out** drafts, lists, comments, subsites, and web parts other than text.
> - **Needs** a Microsoft Graph token or [automatic renewal](#automatic-renewal-needs-v030).
> - **Rights with `sync`** (one site by ID only) come from
>   [reader profiles with Microsoft accounts](access.md#microsoft-accounts).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Use a work or school account that can read the site but not edit it. Get a delegated
   Microsoft Graph token with
   [`Sites.Read.All`](https://learn.microsoft.com/en-us/graph/permissions-reference#sitesreadall)
   and put it into `FYRR_SHAREPOINT_TOKEN` in the writer's environment.
2. [Look up the
   site](https://learn.microsoft.com/en-us/graph/api/site-getbypath?view=graph-rest-1.0)
   by its path: `GET /v1.0/sites/contoso.sharepoint.com:/sites/engineering`. Copy the
   whole `id`, with the host name and both GUIDs, into `site_id`.
3. Add the source, then [try it and publish it](README.md#add-a-source).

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

Replace a pasted token before it expires and restart the writer.

### Automatic renewal (needs v0.3.0)

[App registration](README.md#microsoft-365-app-registration-needs-v030) requires
`permissions = "fixed"`. The app does not check each reader's Microsoft rights.
App-only renewal has not been tested against a real Microsoft tenant.

Prefer [`Sites.Selected`](https://learn.microsoft.com/en-us/graph/permissions-selected-overview)
with an explicit read grant on this site if all the reads work.
Microsoft lists `Sites.Read.All` as the least application permission for
[pages](https://learn.microsoft.com/en-us/graph/api/sitepage-list).
Its [delta documentation](https://learn.microsoft.com/en-us/graph/api/driveitem-delta)
omits `Sites.Selected`. Try delta reads on a real tenant before relying on them.

### Add a library folder

1. [List the site's
   libraries](https://learn.microsoft.com/en-us/graph/api/drive-list?view=graph-rest-1.0)
   with `GET /v1.0/sites/{site-id}/drives` and copy the `id` of the one you want.
2. [List its
   folders](https://learn.microsoft.com/en-us/graph/api/driveitem-list-children?view=graph-rest-1.0)
   with `GET /v1.0/drives/{drive-id}/root/children` and copy the folder's `id`.
3. Add both to the source:

   ```toml
   [sources.scope.library]
   drive_id = "b!docs"
   folder_id = "01ABC"
   include_documents = false
   ```

The connector reads the `.txt`, `.md`, [HTML](README.md#html-files-needs-v030)
and [subtitle files](README.md#subtitles-needs-v030)
directly in that folder. Set
`include_documents = true` and install the extra `documents` for
[PDF and Office files](README.md#pdf-and-office-files). The
[limits of OneDrive](onedrive.md#limits) hold for these files too, and the writer needs to
reach the same hosts.

**Needs v0.3.0.** Set `include_subfolders = true` under `[sources.scope.library]`
to include all subfolders. To read the whole library, keep `drive_id` and omit
`folder_id`. Page selection stays the same. Shortcuts are skipped. Files keep
their IDs when moved or renamed inside the tree and leave the index when moved
outside it. If the main account cannot list a folder, the run deletes nothing.

## Read multiple sites (needs v0.3.0)

Use [an app registration](README.md#microsoft-365-app-registration-needs-v030)
and `permissions = "fixed"`. Replace `site_id` and the optional `library` table
with the following scope.

```toml
[sources.scope]
sites = ["*", "/sites/intranet"]
exclude = ["/sites/social-*"]
include_documents = true
```

- `*` selects public group sites. To narrow the selection, use a path pattern
  such as `sites = ["/sites/eng-*"]`. Matching ignores case. `exclude` wins
  even over an exact path.
- Only a full path such as `/sites/intranet` can include a private group site,
  a site without a group or one whose group has no stated visibility.
  Personal sites, paths under `/personal/` and sites without an explicit
  `isPersonalSite = false` stay out even when named.
- Every run discovers new sites and document libraries. It reads all folders
  and the [same file types](#add-a-library-folder) as a single library.
  `include_documents` defaults to `false`. Set it to `true` and install the
  `documents` extra for PDF and Office files.

For patterns, grant the application **Sites.Read.All** for
[site discovery](https://learn.microsoft.com/en-us/graph/api/site-getallsites?view=graph-rest-1.0)
and **Group.ReadBasic.All** to
[list Microsoft 365 groups](https://learn.microsoft.com/en-us/graph/api/group-list?view=graph-rest-1.0).
The connector matches each public group's
[root site](https://learn.microsoft.com/en-us/graph/api/site-get?view=graph-rest-1.0)
by its full Graph ID. Naming only exact paths skips both lists.
That mode reads the tenant root's web address and looks up each path on
that host. If trying `Sites.Selected`, grant access to the root and the named
sites and verify page and library reads as described under
[automatic renewal](#automatic-renewal-needs-v030).

A site that becomes private leaves the index after two complete lists
in the same run unless its path is named. A group root that returns `404`
means the group has no site. If another public group lookup fails, the
connector checks non-public group roots to identify private sites. It keeps
documents for matching sites whose group is still uncertain. Excluded,
personal and unlisted sites still leave the index. If an exact path lookup
fails, the connector checks missing indexed sites by ID.

A site or library listing that returns `403`, `404`, `423` or a persistent
server error keeps its indexed documents while other sites and libraries
continue. A new source can start empty. If a list later comes back empty,
even twice, the connector keeps the affected documents.

- An empty site list keeps all indexed sites for `sites = ["*"]`.
- An empty group list keeps matching sites that still need a public group.
  Exclusions and personal site checks still apply.
- An empty list of libraries keeps that site's files. Pages can still change
  or leave the index. An empty library keeps only its own files.

Reconcile reports an incomplete listing when it keeps documents this way,
unless it must apply confirmed removals elsewhere. In that case the listing
includes the affected document IDs from the index.

With `sites`, run [`fyrr writer check engineering-pages`](../cli.md#check-a-source)
to count matching sites skipped because no public group owns them. This includes
sites with a private group, a group with no stated visibility or no group.
It omits sites named by their full path, personal sites and excluded paths.
The check reads only site and group metadata. If all named paths are excluded
or under `/personal/`, it cannot verify the credential and fails without a request.

The check makes at most eight requests. With patterns, it uses one per page
of sites or groups and one per public group to find its root site. App sign-in
also uses one request.
If the check needs a ninth request, it reports `Skipped site count unknown`.
Use a dry run for a full scan or for a source with `site_id`.

Use `fyrr writer sync SOURCE --dry-run` before publishing and
`fyrr writer status --sources` afterwards. Under `unread_parts`, `unreadable`
counts matching sites skipped for lack of a public group and locked resources.
`forbidden` counts access denials, `not_found` counts missing resources and
`transient_failure` counts server failures. Counts omit names.

**Test coverage.** Multi-site reads have been tested with simulated Graph HTTP
responses only. No live Microsoft 365 tenant has been used.

## Documents

| | Page or news post | File in the library folder |
| --- | --- | --- |
| ID | `sharepoint:<site-id>:page:<page-id>` | `sharepoint:<site-id>:file:<drive-id>:<item-id>` |
| Text | Title and the text web parts | File name and text |
| `source_type` | `sharepoint-page` | `sharepoint-file` |
| `project` | The site ID | The site ID |
| `status` | `published` | Not set |
| `updated_at` | When the page last changed | When the file last changed |

**A page with a newer draft disappears**, when the account can see the draft. Graph then gives
the connector only the draft, or a page that is checked out, and it skips the page even when
an older version is published. This is why the account should not have the right to edit. The
rule holds for pages only: a file is read in the version that the account sees, which may
include changes that are not published.

If nothing at all is left in the library folder, see
[An empty folder or prefix](README.md#an-empty-folder-or-prefix).

Audience targeting is not a permission, and fyrr ignores it.

For library files, content sync checks the Graph `eTag` in the listing and skips unchanged
indexed files (needs v0.3.0). It still reads published pages on every run.
The first run after upgrade reads every file once more. With `permissions = "sync"`,
run permissions sync after the content commit to restore access.

**Sync counts (needs v0.3.0).** A complete listing reports how many pages and library files
it [found](../cli.md#sync-sources). **Without text** counts files that yielded only
whitespace or no text on the last content read. The next commit removes any old
text. For a scan, add a text layer with OCR, then sync and commit again.

## Limits

With `site_id`, a library tree can have 100 levels below the starting folder, 10,000 folders
including that folder and 100,000 entries including skipped items (needs v0.3.0).
Each folder listing takes at least one request. Starting at the library root
takes one extra request.

With `sites`, each library starts a fresh
[`root/delta` listing](https://learn.microsoft.com/en-us/graph/api/driveitem-delta?view=graph-rest-1.0)
without a saved token. A [counted HTTP simulation](../../connectors/tests/test_sharepoint.py)
with 8,000 folders, one file and one published page used **51 requests**
on the first content pass. It took 41 to list the library (200 folders per
page, then the root and file), two to list sites, two for groups and the
group root, three to list and read the page, one to list libraries and two
to download and verify the file. No folder needed a separate request.

Each published page takes one detail request. A file download with a redirect and a version check
takes three. A content sync can continue with the remaining files on the next run.
With `sites`, each content or reconcile run has a budget of 10,000 requests
across both walks, retries and lookups by ID. With `site_id`, the limit
remains 10,000 requests per pass. If a page changes during the read, the run stops
because the listing no longer confirms which version is published.

**Needs v0.3.0.** If a library file cannot be opened, changes during the read or
fails extraction, fyrr quarantines it and continues. The next content sync
retries failed downloads and extraction, even with the same `eTag`. The
[OneDrive limits](onedrive.md#limits) apply. If no page or file is readable,
the run fails before deleting anything.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a delegated token of their
own with `Sites.Read.All`. [Microsoft accounts](access.md#microsoft-accounts) shows how to
find their ID and connect them:

```toml
[[sources.settings.profiles]]
user_id = "44444444-4444-4444-8444-444444444444"
access_token = { env = "FYRR_GRAPH_ALICE" }
```

For a single folder, a person must be able to open it to find anything from
the source, including pages. In a tree (needs v0.3.0), each person must still
have access to the site and library. A denied folder or file does not hide
other files or pages. The connector checks directly shared subfolders even
when a person cannot list the parent.

The connector checks each person’s access again for every new version of a
page or file, even when its text is the same.

Each [reader profile](access.md#what-a-run-costs) must download the listed
version in both passes and get the same bytes as the indexer (needs v0.3.0).
