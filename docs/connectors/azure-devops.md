# Azure DevOps connector

> **In short**
>
> - **Reads** the work items, wiki pages or Git files you list from one project in Azure
>   DevOps Services. One source reads one of the three kinds.
> - **Leaves out** comments and attachments.
> - **Needs** a personal access token with read access to what you list.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Create a [personal access
   token](https://learn.microsoft.com/en-us/azure/devops/organizations/accounts/use-personal-access-tokens-to-authenticate?view=azure-devops)
   for the organization, with read access to:

   | You read | Scope of the token |
   | --- | --- |
   | Work items | Work Items (Read) |
   | Wiki pages | Wiki (Read), and permission to read the project's metadata |
   | Git files | Code (Read) |

2. Put it into `FYRR_AZURE_DEVOPS_PAT` in the writer's environment, and renew it before
   it expires.
3. Add the source, then [try it and publish it](README.md#add-a-source).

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

For wiki pages or Git files, replace `work_item_ids` with one of these. Each list holds 1
to 100 entries:

```toml
# Wiki pages
wiki_id = "11111111-1111-4111-8111-111111111111"        # lowercase UUID
paths = ["/Guide", "/Guide/Getting started"]

# Git files
repository_id = "11111111-1111-4111-8111-111111111111"  # lowercase UUID
paths = ["/README.md", "/docs/usage.txt"]
```

`project` is the exact name of the project. Paths are absolute and up to 400 bytes in
UTF-8. List every wiki page you want: its subpages are not added on their own. Git files
must end in `.txt` or `.md` and be on the default branch.

## Documents

| | Work item | Wiki page | Git file |
| --- | --- | --- | --- |
| Text | Title and description | Path and Markdown | Path and text |
| `source_type` | `azure-devops-work-item` | `azure-devops-wiki` | `azure-devops-file` |
| `project` | The project's name | The project's name | The project's name |
| `status` | The work item's state | None | None |
| ID | `azure-devops:<organization>:work-item:<id>` | `azure-devops:wiki:<uuid>:<path>` | `azure-devops:file:<uuid>:<path>` |

A renamed page or file is a new document: change its path in the list.

## Limits

A moved, missing or unreadable entry goes into quarantine (needs v0.3.0). For work
items, fyrr asks Azure DevOps to omit entries the token cannot read. Each selected ID
missing from the response goes into quarantine. Other work items can still be indexed.
The next run retries each entry even if it has not changed. Remove obsolete entries
from the list to remove their last good versions.

The scan fails if every entry goes into quarantine. This includes entries whose text
exceeds `writer.document_max_bytes` or that cannot fit in `writer.commit.group_max_bytes`
after encoding and allowing space for each chunk and its vectors. A refused or
truncated batch, a count that disagrees with the response, or a duplicate or
unexpected ID also stops the scan.

With `fixed`, readers keep the last good version. With `sync`, the next
[permissions run](access.md#what-readers-see-when-something-changes) hides it until
access to the current version is confirmed.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal access token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
personal_access_token = { env = "FYRR_AZURE_DEVOPS_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:azure-devops-ops:alice` to
Alice. She can find only entries that her token can read in full.
