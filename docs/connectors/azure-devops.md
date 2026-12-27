# Azure DevOps connector

> **In short**
>
> - **Reads** the work items, wiki pages or Git files you list from one project in Azure
>   DevOps Services. One source reads one of the three kinds.
> - **Leaves out** comments and attachments.
> - **Needs** a personal access token (PAT) or a [Microsoft Entra app](#renew-the-content-token)
>   (needs v0.3.0) with read access to what you list.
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
   it expires. For automatic renewal, [use an app](#renew-the-content-token).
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

## Renew the content token

**Needs v0.3.0.** The writer can read the project as a service principal.
It renews the access token in memory before expiry, even during a long scan,
and retries a refused request once on HTTP 401. We tested this with a
simulated service only. We have not tried it with a live Azure DevOps account.

1. [Register an app in the tenant connected to the organization](https://learn.microsoft.com/en-us/azure/devops/integrate/get-started/authentication/service-principal-managed-identity?view=azure-devops).
   Copy the Directory (tenant) ID and Application (client) ID. Create a client
   secret and put its **value** in `FYRR_AZURE_DEVOPS_SECRET` on the writer.
   Replace the secret before it expires.
2. In Azure DevOps, open **Organization settings → Users** and add the
   service principal. Give it access to the project and permission to read
   the selected work items, wiki or repository. For a wiki, also allow it
   to read project metadata.
3. Replace the `personal_access_token` line in the example with this block.
   Use your own IDs and keep the default `api_endpoint` of `https://dev.azure.com`.

```toml
[sources.settings.app]
tenant_id = "11111111-1111-4111-8111-111111111111"
client_id = "22222222-2222-4222-8222-222222222222"
client_secret = { env = "FYRR_AZURE_DEVOPS_SECRET" }
```

The writer uses [client credentials](https://learn.microsoft.com/en-us/entra/identity-platform/v2-oauth2-client-creds-grant-flow)
with the [Azure DevOps resource ID](https://learn.microsoft.com/en-us/azure/devops/cli/entra-tokens?view=azure-devops)
and scope `499b84ac-1321-427f-aa17-267ca6975798/.default`.

If `fyrr writer status --sources` shows `azure_devops_token_refused`, check
the tenant ID, client ID, secret and the service principal's access to the
organization and project. For a PAT, replace the token. A successful sync of
the same kind clears the failure. HTTP 403 means to check read permissions.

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

First [set up `sync`](access.md#set-it-up). The app only reads content.
Each reader needs a separate PAT with the [scopes above](#setup).
The writer never renews these PATs or acts as a reader with the app token.

```toml
[[sources.settings.profiles]]
user_id = "alice"
personal_access_token = { env = "FYRR_AZURE_DEVOPS_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:azure-devops-ops:alice` to
Alice. She can find only entries that her token can read in full.

To replace Alice's PAT without restarting the writer, add this mapping
to the [writer credentials](../cli.md#store-a-credential).

```toml
[writer.credentials]
FYRR_AZURE_DEVOPS_ALICE = "devops-alice"
```

Put her new PAT in `FYRR_AZURE_DEVOPS_ALICE` and run this command before
each expiry. The next permissions sync uses the new PAT.

```sh
fyrr writer credential --name devops-alice --from-env FYRR_AZURE_DEVOPS_ALICE
```
