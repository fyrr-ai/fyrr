# ClickUp connector

> **In short**
>
> - **Reads** the tasks and subtasks of one ClickUp List, closed ones too.
> - **Leaves out** archived tasks, tasks added from another List, comments and
>   attachments.
> - **Needs** a personal API token that can read the List.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a [personal API token](https://developer.clickup.com/docs/authentication) for
   an account that can read the List. Put it into `FYRR_CLICKUP_TOKEN` in the writer's
   environment.
2. In the ClickUp sidebar, open the menu of the List and select **Copy link**. The
   number after `/li/` is the [List ID](https://developer.clickup.com/reference/gettasks).
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "clickup-ops"
type = "clickup"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
token = { env = "FYRR_CLICKUP_TOKEN" }

[sources.scope]
list_id = 15505202
```

With `fixed`, readers also get the private tasks that the token can read.

## Documents

Each task is one document with the ID `clickup:task:<id>`. It holds the task's name and
its Markdown description, or the plain text when there is no Markdown.

| Field | Value |
| --- | --- |
| `source_type` | `clickup-task` |
| `project` | The List ID |
| `status` | The task's status |
| `updated_at` | When the task last changed |

## Limits

One request reads up to 100 tasks. When ClickUp refuses a request, the connector waits
until the [reset time](https://developer.clickup.com/docs/rate-limits) that ClickUp
names.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal API token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_CLICKUP_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:clickup-ops:alice` to
Alice.
