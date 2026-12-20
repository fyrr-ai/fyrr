# YouTrack connector

Each source reads issues from one YouTrack project. It skips drafts and
issues restricted to specific users or groups. Comments, attachments and
custom fields stay out of the index.

## Setup

1. Give a service account **Read Issue** in the project. Create a
   [permanent token](https://www.jetbrains.com/help/youtrack/cloud/manage-permanent-token.html)
   with the **YouTrack** scope and set `FYRR_YOUTRACK_TOKEN` in the writer's
   environment.
2. [Look up the project](https://www.jetbrains.com/help/youtrack/devportal/api-usecase-get-project-id.html)
   with `GET /api/admin/projects?fields=id,name,shortName`. Set
   `scope.project_id` to the database `id` (for example, `0-7`). The
   `shortName` appears in issue keys like `ENG-8`.
3. Choose `fixed` readers who may see all unrestricted issues in the
   project. Removing a reader from YouTrack does not revoke access in
   fyrr. Update the reader list, sync content and commit when access changes.

If helpdesk reporters may see only their own tickets, use
[synchronized access](#synchronized-access) with a separate token for each
reporter. Fixed readers can see every ticket the service account indexes.
If reporters cannot supply individual tokens, leave them out of the reader list.

## Configuration

Install the `youtrack` extra as described in [shared configuration](README.md#shared-configuration).
Set `settings.api_endpoint` to the trusted HTTPS origin that receives all
configured tokens. The API must be served at `/api`. Deployments under a path such as
`/youtrack` need a proxy that exposes the API and issue links at the root.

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

## Documents and deletions

Each `youtrack-issue` document contains the issue key, summary and
description. If the summary is null, the key alone is the title. Metadata
includes the issue link, project name and UTC update time. The root
ID `youtrack:issue:<database-id>` survives a project rename.

Each scan reads [project issues](https://www.jetbrains.com/help/youtrack/devportal/resource-api-admin-projects-projectID-issues.html)
in pages of up to 100 until an empty page. The 100,000 issue limit includes
skipped issues. Only reported issues with explicit
[UnlimitedVisibility](https://www.jetbrains.com/help/youtrack/devportal/api-entity-UnlimitedVisibility.html)
are indexed. Missing, null or unknown visibility on a reported issue, a
project mismatch or a repeated ID fails the scan.

An issue that is deleted, moved out of the project or newly restricted
can remain readable until two complete scans agree on the remaining IDs
and the writer publishes the deletion. Check for quarantined changes that
leave an earlier revision visible.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token and project scope. Add up to 64 profiles with unique, stable user IDs.
Use a different personal token and environment variable for each account.

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_YOUTRACK_ALICE" }
```

Verify who owns each token and explicitly link `usr:profile:youtrack-eng:alice`
to Alice in the directory. Assigning a service token to a reader can expose
private issues. Sync members and permissions and commit after changing a binding.

With profiles configured, permission and member runs read the project twice
as the primary account and as each reader. Grants must agree across passes.
The rendered issue text and metadata must match in the primary, personal
and published revisions. A missing personal token or a failed personal read,
even on the last page, excludes the reader from the whole project for that
pass. Only readers with at least one matching issue appear in the member
snapshot. A successful permission run can revoke access before content
deletion. An empty profile list grants nobody access.

A primary read failure, conflicting grants or duplicate token values stop
the run. Previously published grants can remain in effect.
