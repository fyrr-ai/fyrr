# Asana connector

> **In short**
>
> - **Reads** tasks, including completed ones, in one project or in
>   [projects across a workspace](#select-workspace-projects-needs-v030) (needs v0.3.0).
> - **Leaves out** comments, attachments and tasks outside the selected projects,
>   including subtasks that do not belong to a selected project themselves.
> - **Needs** a personal access token that can read the selected projects.
> - **With fixed readers**, everyone in `readers` sees every indexed task.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a [personal access token](https://developers.asana.com/docs/personal-access-token)
   for an account that can read the project. Put it into `FYRR_ASANA_TOKEN` in the
   writer's environment.
2. Copy the project's numeric GID into `project_gid`. Keep the quotes.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "asana-ops"
type = "asana"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
token = { env = "FYRR_ASANA_TOKEN" }

[sources.scope]
project_gid = "1200123456789012"
```

## Select workspace projects (needs v0.3.0)

Replace the `[sources.scope]` table above to pick up new projects on the next run.

```toml
[sources.scope]
workspace_gid = "1200123456789000"
projects = ["*"]
exclude = ["1200123456789012"]
```

- `["*"]` reads active projects open to the whole workspace. It skips private,
  team-only and archived projects, even with `sync`.
- Use `projects = ["123", "456"]` to name projects instead. This can include
  private or archived projects. Use each numeric GID once per list, in quotes.
- Omit `exclude` to skip no additional projects. An exclusion always wins.
  A task shared with a skipped private or excluded project is still indexed
  through a selected project, without requesting the skipped project's tasks.
  Keep `project_gid` on its own for a single project.
- If the indexing account cannot list the workspace, a named or excluded GID
  is missing, or no projects remain selected, the run stops. Check the GIDs
  and the token's access before retrying.

Two complete walks must miss a task or project before fyrr removes its documents.
If a project's first task page returns HTTP 403, 404 or 500, content sync continues
with the other projects. It checks missing tasks by ID and keeps those in the
unread project or whose membership it cannot verify. If a later task page fails,
content sync and reconciliation stop without deleting any tasks. With `fixed`,
retained tasks stay visible to all configured readers.

## Documents

Each task is one document with the ID `asana:task:<gid>`. It holds the task's name and
its notes as plain text. A task without a name is called `Task <gid>`.

| Field | Value |
| --- | --- |
| `source_type` | `asana-task` |
| `project` | The project GID with `project_gid`, or the workspace GID with `projects` |
| `status` | `completed` or `incomplete` |
| `updated_at` | When the task last changed |

A task in several selected projects appears once. A task in no selected project
stays out. Switching to workspace selection keeps the task IDs and changes
the revisions because the `project` field changes.

## Cost for 50,000 tasks

With 50 projects of 1,000 tasks each and no shared tasks, a content walk makes
501 requests. One lists the projects and 500 fetch 100 tasks each.
At [Asana's standard rates](https://developers.asana.com/docs/rate-limits)
of 150 or 1,500 requests per minute, budget about 200 seconds on a free plan
or 20 seconds on a paid plan. These estimates cover the request quota alone.
Network latency, retries and shared tasks can add time.

Confirming removals takes a second walk. Each permissions or members run with
one profile that can read all 50 projects takes 2,002 requests across two walks.
Split large sources by project GID before reaching 100,000 tasks per scan or
10,000 requests per HTTP client.

## Synchronized access

A reader who can open one selected project can find its tasks, including tasks
shared with another project. Each profile must read the same task revision.

In workspace mode, permission checks use only projects read through the last
page. If any page returns HTTP 403 or 404, access through that project ends.
If the indexing account gets HTTP 500 on any page, tasks found only in the
incomplete project keep their published permissions and get no new readers.
This includes tasks on earlier pages. The member list waits for a complete run.
Grants and revocations still apply to tasks in other fully read projects.

A temporary outage, rate limit or scan limit on a workspace reader profile
stops the permissions or members run before it publishes any changes.
With `project_gid`, a failed profile loses access and the other profiles
are checked as usual.

First [set up `sync`](access.md#set-it-up). Each person needs a personal access token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_ASANA_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:asana-ops:alice` to Alice.
