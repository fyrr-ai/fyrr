# Jira Data Center connector

> **In short**
>
> - **Reads** the issues of one project that have no security level.
> - **Leaves out** comments, attachments, custom fields and every issue with a security level.
> - **Needs** a personal access token of an account that can browse the project.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

For Atlassian's cloud, use [Jira Cloud](jira.md).

## Setup

1. Create a read-only account with the permission **Browse Projects**, and a [personal
   access
   token](https://confluence.atlassian.com/enterprise/using-personal-access-tokens-1026032365.html)
   for it. Put the token into `FYRR_JIRA_DC_TOKEN` in the writer's environment.
2. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "dc-issues"
type = "jira-dc"
permissions = "fixed"
readers = ["grp:team"]

[sources.settings]
api_endpoint = "https://issues.example.org"
context_path = "/jira"
api_token = { env = "FYRR_JIRA_DC_TOKEN" }

[sources.scope]
project_id = 42
```

- **`api_endpoint`** is the HTTPS address of the server, without a path.
- **`context_path`** is the path under which Jira runs, without a trailing slash. Leave it
  out when Jira runs at the root.
- **`project_id`** is the numeric ID of the project.

## Documents

Each issue is one document with the ID `jira-dc:issue:<id>`. It holds the issue's key,
summary and description. The ID stays when the project's key changes.

| Field | Value |
| --- | --- |
| `source_type` | `jira-dc-issue` |
| `project` | The project ID |
| `status` | The issue's status |
| `updated_at` | When the issue last changed |

## Limits

- **A new security level takes effect when Jira's search knows about it.** Until then, for
  example while another node of a cluster catches up, Jira still lists the issue and fyrr
  keeps it. A later run removes it.
- A project can have up to 100,000 issues without a security level.
- The run fails when Jira is still building its search index, and when the Security Level
  field is hidden in every project that the token can browse.
- A proxy in front of Jira must pass on Jira's `Date` header, or set it from a clock that
  agrees with Jira's.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal access token of
their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_token = { env = "FYRR_JIRA_DC_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:dc-issues:alice` to Alice.
