# Asana connector

> **In short**
>
> - **Reads** the tasks of one Asana project, completed ones too.
> - **Leaves out** comments, attachments, and subtasks that are not in the project
>   themselves.
> - **Needs** a personal access token that can read the project.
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

## Documents

Each task is one document with the ID `asana:task:<gid>`. It holds the task's name and
its notes as plain text. A task without a name is called `Task <gid>`.

| Field | Value |
| --- | --- |
| `source_type` | `asana-task` |
| `project` | The project's GID |
| `status` | `completed` or `incomplete` |
| `updated_at` | When the task last changed |

A task that this project shares with other projects is included.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal access token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_ASANA_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:asana-ops:alice` to Alice.
