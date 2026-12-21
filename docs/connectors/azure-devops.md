# Azure DevOps connector

Each source reads one explicit selection of Wiki pages, work items or
Git files in an Azure DevOps Services project through REST API 7.1.
**Every fixed reader can search every selected document.** Use separate
sources for different fixed audiences or configure [synchronized access](#synchronized-access).

## Setup

1. Set a short-lived, organization-scoped
   [personal access token](https://learn.microsoft.com/en-us/azure/devops/organizations/accounts/use-personal-access-tokens-to-authenticate?view=azure-devops)
   in `FYRR_AZURE_DEVOPS_PAT`. Grant Work Items Read for work items,
   Code Read for Git, or Wiki Read and permission to read project
   metadata for wiki pages. Renew it before expiry. The
   default `api_endpoint` is `https://dev.azure.com`. An override receives
   all configured tokens and must be trusted. Use HTTPS outside loopback.
2. Set the organization slug and exact project name. Configure 1–100
   distinct IDs or absolute paths. For installation and sync intervals,
   see [shared configuration](README.md#shared-configuration).

```toml
[[sources]]
id = "azure-devops-ops"
type = "azure-devops"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
personal_access_token = { env = "FYRR_AZURE_DEVOPS_PAT" }

[sources.scope]
organization = "fyrr"
project = "Ops"
work_item_ids = [42, 43]
```

## Selecting content

- [Work Items](https://learn.microsoft.com/en-us/rest/api/azure/devops/wit/work-items/list?view=azure-devops-rest-7.1)
  use `work_item_ids`. The connector reads title, state and description
  and checks that every requested ID belongs to the project. Comments
  and attachments are excluded. Roots use `azure-devops:<organization>:work-item:<id>`.
- For [Wiki pages](https://learn.microsoft.com/en-us/rest/api/azure/devops/wiki/pages/get-page?view=azure-devops-rest-7.1)
  replace `work_item_ids` with `wiki_id` (lowercase wiki UUID) and
  `paths = ["/Guide", "/Guide/Getting started"]`. The connector indexes
  the page Markdown. Subpages require explicit paths.
- For [Git files](https://learn.microsoft.com/en-us/rest/api/azure/devops/git/items/get?view=azure-devops-rest-7.1)
  use `repository_id` (lowercase repository UUID) and
  `paths = ["/README.md", "/docs/usage.txt"]`. Only text and Markdown
  files on the default branch are supported.

The connector checks wiki ownership against the project ID and repository
ownership against the project name before requesting each selection.
Use distinct absolute paths of at most 400 bytes in UTF-8. Without retries,
a scan uses one work item request, or one request per path plus one
repository lookup for Git or two metadata lookups for a wiki.
The response limit is
16 MiB per request. A scan allows up to 10,000 requests including retries.

Wiki and file roots use `azure-devops:<wiki or file>:<uuid>:<path>`. A
rename changes the root. Update the selection after a rename or removal.
Missing IDs, failed reads, mismatched paths and unexpected continuations
fail the scan. Previously indexed content can remain searchable until
a successful update or deletion. Removing an ID or path from the selection
allows two complete scans to confirm its absence before deletion.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token and add up to 64 profiles. Use a unique, stable user ID and a
separate personal access token for each reader. Verify token ownership
before linking the profile. Different tokens can belong to the same account.

```toml
[[sources.settings.profiles]]
user_id = "alice"
personal_access_token = { env = "FYRR_AZURE_DEVOPS_ALICE" }
```

Link `usr:profile:azure-devops-ops:alice` to Alice in the directory.
Sync members and permissions and commit after changing a binding.

With profiles configured, permission and member runs read the selection
twice as the primary account and each reader. Grants must agree across
passes. Each document's rendered text and metadata must match the primary
read and the indexed revision. A replacement needs fresh proof. Only
readers with a matching document appear in the member snapshot.

A missing personal token or incomplete personal read excludes the reader
from the whole source for that pass. Split selections by access boundary.
A successful permission sync with no profiles revokes all access.
A primary failure, reused token or inconsistent grants can leave previous
rights in effect. Monitor failed runs and retire a broken source.
