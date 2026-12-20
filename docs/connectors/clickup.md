# ClickUp connector

One source reads tasks and subtasks whose home List is `scope.list_id`.
It includes closed tasks and excludes archived tasks, tasks added from
another List, comments and attachments.

## Setup

1. Set `FYRR_CLICKUP_TOKEN` in the writer's environment to a
   [personal API token](https://developer.clickup.com/docs/authentication)
   for an account that can read the List.
2. In the ClickUp sidebar, open the List menu and select **Copy link**.
   Use the number after `/li/` in that link as the
   [List ID](https://developer.clickup.com/reference/gettasks).
3. Choose readers who can see **every task the token can read** in that
   List, including private tasks. This is the fixed mode.
   Removing a user in ClickUp does not revoke fixed access. Update the
   configured readers when access changes, run a content sync and commit.
   Check for quarantined tasks that may retain previous grants.

See [shared configuration](README.md#shared-configuration) for the
`clickup` extra. The default `settings.api_endpoint` is
`https://api.clickup.com`. Any replacement origin receives the tokens.
Use HTTPS. Plain HTTP is allowed only on loopback for tests.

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

## Documents and deletions

Each `clickup-task` document has a stable key `clickup:task:<id>`, the
task name and its Markdown description, falling back to plain text.
Metadata includes the task link, status, update time and List ID as
`project`.

Each sync reads the List in task ID order, up to 100 tasks per page.
A short page can have a successor. Missing or invalid `last_page` flags
and empty follow-up pages fail the scan. Each task must identify the
configured home List and explicitly report `list.access = true`.
Two complete scans must agree on the task IDs before fyrr removes missing
tasks. A failed sync can leave previously indexed tasks readable.

On HTTP 429 without `Retry-After`, the connector uses ClickUp's
[rate limit reset time](https://developer.clickup.com/docs/rate-limits)
to retry the same page. A missing or invalid reset time or an exhausted
retry budget stops that account's scan.

## Synchronized access

Keep the primary token and List ID. Set `permissions = "sync"`, remove
`readers` and configure [identity and intervals](README.md#shared-configuration).
Add up to 64 profiles with unique, stable user IDs. Each account needs its
own personal API token in a separate environment variable.

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_CLICKUP_ALICE" }
```

Link `usr:profile:clickup-ops:alice` to Alice in the directory. The operator
must verify who owns the token. Assigning a service token to a reader can
expose private tasks. After changing a binding, sync members and permissions
and commit.

Each permissions or members run reads the List twice with the primary
token and each configured reader's token. A reader gets a task only when
both passes match its text and metadata to the primary and indexed revision.
A denied or incomplete personal read excludes that reader from the entire
List for that pass. Only readers with at least one matching task appear
in the member snapshot. An empty profile list grants access to nobody.

If two variables hold the same token, the primary scan fails or the grants
differ between passes, the run fails. Previously published grants can
remain in effect.
