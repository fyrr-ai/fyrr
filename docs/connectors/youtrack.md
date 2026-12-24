# YouTrack connector

> **In short**
>
> - **Reads** the issues of one YouTrack project that everybody in the project may see.
> - **Leaves out** drafts, issues limited to certain users or groups, comments, attachments
>   and custom fields.
> - **Needs** a permanent token that can read the project.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Give a service account the permission **Read Issue** in the project. Create a
   [permanent token](https://www.jetbrains.com/help/youtrack/cloud/manage-permanent-token.html)
   with the scope **YouTrack** and put it into `FYRR_YOUTRACK_TOKEN` in the writer's
   environment.
2. [Find the project's
   ID](https://www.jetbrains.com/help/youtrack/devportal/api-usecase-get-project-id.html)
   with `GET /api/admin/projects?fields=id,name,shortName`. It is the `id`, such as `0-7`,
   not the `shortName` from issue keys such as `ENG-8`.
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

## Documents

Each issue is one document with the ID `youtrack:issue:<id>`. It holds the issue's key, summary
and description. The ID stays when the project is renamed.

| Field | Value |
| --- | --- |
| `source_type` | `youtrack-issue` |
| `project` | The project's name |
| `updated_at` | When the issue last changed |

An issue is removed when it is deleted, moved to another project or limited to certain users or
groups. With `fixed`, readers find it until two complete scans miss it.

The project may have up to 100,000 issues, counting the ones that are left out.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal permanent token:

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_YOUTRACK_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:youtrack-eng:alice` to Alice.
