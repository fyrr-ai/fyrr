# YouTrack connector

> **In short**
>
> - **Reads** unrestricted issues in one project or across projects (needs v0.3.0 for multiple projects).
> - **Leaves out** drafts, issues limited to certain users or groups, comments, attachments
>   and custom fields.
> - **Needs** a permanent token that can read the selected projects.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Give a service account the permission **Read Issue** in each project. Create a
   [permanent token](https://www.jetbrains.com/help/youtrack/cloud/manage-permanent-token.html)
   with the scope **YouTrack** and put it into `FYRR_YOUTRACK_TOKEN` in the writer's
   environment.
2. For a single project, [find its
   ID](https://www.jetbrains.com/help/youtrack/devportal/api-usecase-get-project-id.html)
   with `GET /api/admin/projects?fields=id,name,shortName`. Use the database `id`, such as `0-7`.
   To read several projects, [choose projects by short name](#choose-projects-needs-v030).
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "youtrack-eng"
type = "youtrack"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
api_endpoint = "https://example.youtrack.cloud"
token = { env = "FYRR_YOUTRACK_TOKEN" }

[sources.scope]
project_id = "0-7"
```

- **`api_endpoint`** has no path. If your YouTrack runs under a path such as `/youtrack`, put a
  proxy in front of it that serves `/api` and `/issue` at the root.
- **Helpdesk projects:** with `fixed`, everybody in `readers` finds every ticket. If reporters
  may see only their own, use `sync`.

## Choose projects (needs v0.3.0)

To pick up new projects on the next run, replace the scope above with this one.
The service account must be able to list the projects. With `fixed`, every reader
gets all selected issues, including those from new projects. Use [`sync`](#synchronized-access)
when readers have different access.

```toml
[sources.scope]
projects = ["*"]
exclude = ["HR"]
```

- `["*"]` selects all active projects the service account can see. Archived projects,
  drafts and issues restricted to users or groups stay out.
- To select projects by their exact `shortName` (the `ENG` in `ENG-8`), use
  `projects = ["ENG", "OPS"]`. The optional `exclude` works with either selection.
  Use each name only once per list. Use `*` alone.
- Every name in `exclude` must match a project exactly, including case. An archived
  project can stay on the list. A typo or a renamed project stops the scan before
  it reads any issues. Update `exclude` to the current short name and retry.
- If a name is missing, a project in `projects` is archived or no projects remain,
  the scan fails with `youtrack_project_mismatch`. Check the short names and the
  service token's access.
- Keep `project_id` for the original single-project requests. It cannot be combined
  with `projects` or `exclude`. The same issue keeps its ID and revision across both modes.

## Documents

Each issue is one document with the ID `youtrack:issue:<id>`. It holds the issue's key, summary
and description. The ID stays when the project is renamed.

| Field | Value |
| --- | --- |
| `source_type` | `youtrack-issue` |
| `project` | The project's name |
| `updated_at` | When the issue last changed |

Two complete scans must miss an issue before fyrr removes it. This applies when the
issue disappears, becomes restricted or leaves the selection, including when a project
drops out of `["*"]`. A failed page cannot confirm a deletion.

## Scan cost

With `projects`, the service account lists projects, then reads [all issues](https://www.jetbrains.com/help/youtrack/devportal/resource-api-issues.html)
in [creation order](https://www.jetbrains.com/help/youtrack/cloud/search-and-command-attributes.html#sort-attributes)
so an edit does not move an issue between pages. The 100,000 issue limit counts
everything the service token can list, including issues filtered out. With `project_id` it
counts only that project.

For **50,000 issues** in two projects, one content scan takes **503 requests** if
YouTrack returns full pages. That includes two project requests, 500 pages of 100
issues and one empty issue page. At 100 ms per request, allow 50.3 seconds for HTTP
alone (calculated). A missing issue triggers a second scan to confirm deletions.

## Synchronized access

A person who can open only one selected project keeps access to its issues
when their token returns the indexed revision. Each permissions check reads the issues
twice with the service token and twice with each personal token.

With `projects`, each personal token searches one selected project at a time.
Readers need no access to excluded projects. All results of these searches count
toward the reader's limit. A result from a different project cannot grant access,
even if its name matches the selected project's short name. If a reader hits a scan
limit or YouTrack stays unavailable after retries, the permissions or membership
check fails without publishing a partial result.

First [set up `sync`](access.md#set-it-up). Each person needs a personal permanent token:

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_YOUTRACK_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:youtrack-eng:alice` to Alice.
