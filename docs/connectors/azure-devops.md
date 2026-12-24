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

**One missing entry stops the whole scan.** When a work item, page or file is deleted or
renamed, take it out of the list. Its old text stays searchable until the next successful
sync and commit.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal access token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
personal_access_token = { env = "FYRR_AZURE_DEVOPS_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:azure-devops-ops:alice` to
Alice. She must be able to read everything on the list: one entry that she cannot read
costs her the whole source. Use one source for each group of people with the same rights.
