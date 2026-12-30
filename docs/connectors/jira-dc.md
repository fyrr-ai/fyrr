# Jira Data Center connector

> **In short**
>
> - **Reads** issues without a security level in the selected projects.
> - **Leaves out** comments, attachments, custom fields and every issue with a security level.
> - **Needs** a personal access token of an account that can browse the projects.
> - **Use `sync` for a whole account.** It checks [reader profiles](access.md#reader-profiles).
>   With `fixed`, everyone in `readers` sees every indexed issue, even if they cannot open
>   its project in Jira.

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

## Select projects by key (needs v0.3.0)

Replace the `[sources.scope]` table above with this one to follow new projects automatically.

```toml
[sources.scope]
project_keys = ["*"]
exclude = ["HR"]
```

- Use `project_keys = ["ENG", "OPS"]` to name projects instead. Use each key once,
  exactly as Jira spells it. Use `*` alone. Do not combine `project_keys` with `project_id`.
- `exclude` is optional and wins even over a named project. Each named or excluded
  key must still match a live project. If Jira renames `HR` to `PEOPLE`, the run stops
  until you update `exclude`. A failed, incomplete or empty project list, or a selection
  with no eligible projects, leaves documents and rights intact.
- Archived projects stay out. Service projects can contain customer requests. With
  `fixed`, name a service project explicitly to include it. With `sync`, selection by
  key skips service projects even when named.

Each run lists the projects visible to the indexing account and searches each selected
project separately. The next content run picks up new matches. Two complete searches
must miss an issue before fyrr removes it. If a project search fails with HTTP 403, 404
or 500, fyrr keeps that project's indexed issues and continues with the others.
With `sync`, a 403 or 404 removes access on the next permissions run. A temporary
failure withholds new grants. With `fixed`, the old text stays visible to all readers.

## Documents

Each issue is one document with the ID `jira-dc:issue:<id>`. It holds the issue's key,
summary and description. The ID stays the same when you switch from `project_id` to `project_keys`,
a project changes its key or an issue moves between projects. If two searches return
the same issue during a move, fyrr indexes the first copy once and picks up the new key
on the next content run.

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
- A source can read up to 100,000 issues per scan and make up to 10,000 requests per
  HTTP client. Split large sources into disjoint lists of project keys.
- While Jira rebuilds its search index, a search can be incomplete. A numeric source
  fails the run. With `project_keys`, fyrr keeps the affected project's indexed issues.
  Make sure the Security Level field is visible in at least one project the token can browse.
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
