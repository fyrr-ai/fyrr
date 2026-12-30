# ClickUp connector

> **In short**
>
> - **With `fixed`**, everyone in `readers` sees every indexed task, including private
>   tasks. ClickUp does not mark private Lists inside public Spaces in the task response.
>   Use an account that is not a member of those Lists.
> - **Reads** tasks and subtasks in one List or [selected Spaces](#choose-spaces-needs-v030),
>   including closed tasks.
> - **Leaves out** archived tasks, tasks shared without their home List, comments and
>   attachments.
> - **Needs** a personal API token that can read the selected Lists.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create a [personal API token](https://developer.clickup.com/docs/authentication) for
   the connector account. Put it into `FYRR_CLICKUP_TOKEN` in the writer's
   environment.
2. For one List, open the menu of the List and select **Copy link**. The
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

A `list_id` source reads only tasks whose home List is that List. It keeps the same
document IDs, revisions and requests. Do not combine it with Workspace settings.

## Choose Spaces (needs v0.3.0)

To follow a Workspace, replace the scope above with this one. Get the
[Workspace ID](https://developer.clickup.com/reference/getauthorizedteams) and
[Space IDs](https://developer.clickup.com/reference/getspaces) with the connector's token.
Use quoted numbers.

```toml
[sources.scope]
workspace_id = "901234567"
spaces = ["*"]
exclude = ["9011999"]
```

`["*"]` picks up new public Spaces on the next run. For just two Spaces, use
`spaces = ["9011001", "9011002"]`. Private and archived Spaces stay out even when
named. The optional `exclude` lists Space IDs to skip. An ID cannot occur in both
arrays. Renaming a Space keeps its ID.

The connector lists Spaces with `archived=false` before reading tasks. If the main
account gets an incomplete list, the selection is empty, or any ID in `spaces` or
`exclude` is missing, the run fails before changing documents or rights. If ClickUp
omits an archived Space, remove its ID from either array to clear
`clickup_spaces_invalid`.

A task shared without access to its home List is skipped. A missing Space or List
in a task response fails the scan with `clickup_task_invalid`. A failed page deletes nothing.
Two complete scans must miss a task before it is removed.

## Documents

Each task is one document with the ID `clickup:task:<id>`. It holds the task's name and
its Markdown description, or the plain text when there is no Markdown.

| Field | Value |
| --- | --- |
| `source_type` | `clickup-task` |
| `project` | The home List ID |
| `status` | The task's status |
| `updated_at` | When the task last changed |

## Limits

For 50,000 tasks, one Workspace scan takes 501 requests at 100 tasks per
[task page](https://developer.clickup.com/reference/getfilteredteamtasks).
That is one Space list and 500 full pages. If ClickUp omits `last_page`, the
connector reads one more empty page to confirm the end (502 requests).

At ClickUp's [per-token limits](https://developer.clickup.com/docs/rate-limits),
501 requests take about 5 minutes at 100 per minute (Free Forever, Unlimited
and Business), 30 seconds at 1,000 (Business Plus) or 3 seconds at 10,000
(Enterprise and Enterprise Plus). These estimates exclude network time, retries
and indexing. On HTTP 429 the connector waits for `Retry-After` or
`X-RateLimit-Reset`. Confirming deletions takes a second scan.

Above 100,000 documents (`document_limit`) or 10,000 requests (`request_limit`),
[split the source](README.md#what-every-connector-does) into disjoint sets of Space IDs.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal API token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_CLICKUP_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:clickup-ops:alice` to
Alice. Each permissions or members run scans twice with the main token and twice
with each reader's token. Alice keeps access to matching revisions in the Spaces
she can open, even if her token cannot list other selected or excluded Spaces.
A `401`, `403` or `404` for one reader affects only that reader. A failure of the main
account, a scan limit or a server failure stops the run and preserves published rights.
