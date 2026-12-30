# Jira Cloud connector

> **In short**
>
> - **Reads** issues and their comments in the Jira Cloud projects you select.
>   You can also search [attached files](#attachments-needs-v030).
> - **Leaves out** work logs and the content of linked issues.
> - **Needs** the scoped API token of a service account.
> - **Rights with `sync`** come from Jira: who may browse the project, the security level of
>   the issue, and the restriction of each comment. Software and business projects
>   can be company-managed or [team-managed](#team-managed-projects-needs-v030).
>   Jira Service Management still needs `fixed`.

For a server that you run yourself, use [Jira Data Center](jira-dc.md).

## Setup

1. Create a service account and a [scoped API
   token](https://support.atlassian.com/user-management/docs/manage-api-tokens-for-service-accounts/).
   Put the token into `FYRR_JIRA_API_TOKEN` in the writer's environment. You choose the
   scopes when you create the token, and cannot change them later:

   | Mode | Scopes |
   | --- | --- |
   | `fixed` | `read:jira-work` |
   | `sync` | `read:jira-work`, `read:jira-user` and `manage:jira-configuration`. Jira asks for the last one to list the members of groups and security levels. It also allows changes, so protect the token |

2. Give the account access to what you want to index. It needs **Browse Projects** in each
   project, and it must be in the security levels, groups and roles that restrict issues
   and comments. Being an administrator does not make content visible.
3. For `sync`, the account also has to read the rights of others. Give it **Administer
   Jira**, **Browse users and groups**, and the right to read permission schemes and roles
   in each project.
4. Open `https://<site>.atlassian.net/_edge/tenant_info` and copy the `cloudId`.
5. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "jira-eng"
type = "jira"
permissions = "sync"            # or "fixed" with readers

[sources.intervals]             # leave out with "fixed"
permissions = "15m"
members = "15m"

[sources.settings]
site_url = "https://acme.atlassian.net"
cloud_id = "11111111-1111-4111-8111-111111111111"
api_token = { env = "FYRR_JIRA_API_TOKEN" }

[sources.scope]
project_keys = ["ENG", "OPS"]
fields = ["customfield_10042"]
```

| Key | Meaning |
| --- | --- |
| `scope.project_keys` | Project keys, or `["*"]` for [all projects](#read-a-whole-account-needs-v030) (needs v0.3.0) |
| `scope.exclude` | Project keys to leave out with `project_keys = ["*"]` |
| `scope.projects` | Numeric IDs of up to 256 projects. `GET /rest/api/3/project/ENG` gives the ID in `id` |
| `scope.jql` | A [JQL expression](#select-issues-with-jql) |
| `scope.issue_types` | IDs of issue types. Empty means all |
| `scope.labels` | Read only issues with at least one of these labels, at most 64 |
| `scope.skip_comment_authors` | IDs of accounts whose comments are left out |
| `scope.include_attachments` | Search [attached files](#attachments-needs-v030). Off by default |
| `scope.fields` | Up to 16 [custom fields](#custom-fields) to index |
| `settings.corporate_domains` | The e-mail domains whose accounts [connect by themselves](#connect-people). By default `identity.directory.verified_domains` |

The writer needs to reach your site and `api.atlassian.com`.

### Read a whole account (needs v0.3.0)

Choose exactly one of `project_keys`, `projects` and `jql`. To follow all live
projects that the service account can browse, use this scope. Leave out
`exclude` to include HR too. On the first read the account must be able to
browse every key you name, including those in `exclude`.

```toml
[sources.scope]
project_keys = ["*"]
exclude = ["HR"]
```

**Use `permissions = "sync"` for a whole account.** With `fixed`, everybody in
`readers` sees every issue the account can open in the selected projects,
**including issues with a security level**. With `fixed`, `["*"]` leaves out
Jira Service Management projects. To include one, name its key explicitly.
With `sync`, these projects are [skipped and counted](#permissions).

Each run [lists the projects](https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-projects/#api-rest-api-3-project-search-get)
with the existing token. If the list fails, ends early or is empty, the run
stops before deleting anything or changing rights. The same applies if
`["*"]` selects no projects after exclusions or if a named or excluded project
changes its key. Update the key in the source before retrying.
Before running `--full`, check whether any excluded project changed its key
(changing `project_keys` or `exclude` automatically resets the cursors).

The next content run finds recent issues in a newly visible project. Older
issues wait for the next full read, up to 12 hours. To make them visible
sooner, run `fyrr writer sync jira-eng --kind content --full` and commit.
With `sync`, then run
`fyrr writer sync jira-eng --kind permissions --kind members --full`
and commit again so readers get access.

Leave `include_attachments` off for a whole account. It reads every issue on
every content and permissions run.

### Select issues with JQL

Set `jql` and leave out `projects` and `project_keys`, for example
`jql = "project = 10001 AND status != Closed"`. The expression must mean the same on every
run, so the connector refuses:

- `ORDER BY` and saved filters, such as `filter = 10002`
- every function, such as `now()` or `currentUser()`

You can group conditions, as in `project = 10001 AND (status = Open OR status = Done)`, and
quoted text may hold any words.

`fyrr config check` does not notice an expression that the connector refuses. The sync fails
with `provider_failure`. Jira reads dates in the time zone of the service account.

## Documents

Each issue is one document with the ID `jira:<cloud-id>:issue:<id>`. The ID stays when the
issue gets a new key or moves to another project.

| Field | Value |
| --- | --- |
| `source_type` | `jira-issue` |
| `title` | The summary |
| `project` | The project's name |
| `author` | The reporter |
| `status`, `labels` | From the issue |
| `created_at`, `updated_at` | From the issue |

**[Search filters](../mcp-tools.md#shared-connector-attributes-needs-v030) (needs v0.3.0).** Filter issues by `type`, `priority` and the assignee's display name (`assignee`).
The `jira.key` filter still accepts the issue key.

A document has a section for each of these:

- **The issue's fields:** the key with the summary, the description, status, type, priority,
  labels, reporter and assignee, and the [custom fields](#custom-fields) you select.
- **Each comment,** with its own readers. It starts with its author, such as
  `Ada Lovelace:` or `Ada Lovelace (customer):`. The name is the one that Jira shows the
  service account, so a person who shows their full name only inside the organization is
  named in full to every reader.
- **Links,** only with `fixed`: the keys of the parent and of linked issues, such as
  `blocks: PROJ-140`. With `sync` they are left out, because Jira hides a link from people
  who may not see the other issue.

Text loses its formatting, and media are dropped. A link gives its text and its address.

**Open the matching comment (needs v0.3.0).** Use `record_uri` on a search hit or
[fetched record](../mcp-tools.md#fetch) to open the comment in Jira. Every part of a
long comment has the same link, such as `https://example.atlassian.net/browse/PROJ-123?focusedCommentId=456`.
Only readers of the comment get its link. For issue fields, use `source_uri`, which
always opens the issue.

Older records keep the issue link until the writer publishes a change to the issue.

### Attachments (needs v0.3.0)

Set `include_attachments = true` under `[sources.scope]` and install the
`documents` extra of `fyrr-connectors`. The [Jira attachment API](https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-issue-attachments/)
uses the existing `read:jira-work` scope (granular scope `read:attachment:jira`).
Allow the writer to reach `api.media.atlassian.com`. Leaving the option off
adds no requests.

Each `jira-attachment` hit names the issue key, summary and filename, opens
the issue and uses the project key for `project`. With `fixed`, the configured
readers see every file the service account can download.

With `sync`, files inherit the issue's readers. Give the service account access
to all restricted comments so it can check their references, including those
by skipped authors. Jira can expose a file [mentioned in a restricted comment](https://jira.atlassian.com/browse/JRACLOUD-3893)
to other issue readers. fyrr leaves it out unless the issue text or an
unrestricted comment also mentions it. A public filename shared by several
files is insufficient to identify one. Files attached directly without a
comment are included. If comment restrictions change, the permissions pass
withholds access to the affected issue and files until content catches up.

Content and permissions recheck all issues and comments on every pass.
Reconciliation also checks the files and comments on each issue. An
unresolved media ID can cost one extra `HEAD` request per file. If the ID
cannot be matched safely, fyrr leaves out the possible restricted files.
Each new or changed file takes one download and usually one redirect.
Incremental reads skip matching indexed files. A full read downloads them again.

fyrr reads UTF-8 text, Markdown, CSV, HTML, PDF, DOCX, XLSX and PPTX.
`writer sync` and [`writer status --sources`](../cli.md#status) count files over
`writer.document_max_bytes` or 16 MiB as `too_large`, unknown formats as
`unsupported_type` and files without extractable text as `without_text`.
A commit removes their previous text. A refused or missing download goes
into quarantine and the next content read retries it.

### Find an issue by its key

The key is the attribute `jira.key`. This [search](../mcp-tools.md) returns the issue if
the caller may read it, even without a query:

```json
{
  "attributes": [{ "key": "jira.key", "values": ["PROJ-123"] }],
  "order": "updated_at"
}
```

Add `sources` when you index two Jira sites, because keys are unique only within one.

### Custom fields

List the IDs in `fields`, such as `customfield_10042`. Find an ID in Jira's
administration, in the address of the field, or with `GET /rest/api/3/field`. Text, dates,
addresses and numbers are indexed. Choices, lists and people are not.

Everybody who can read the issue can read these fields. So leave out fields that Jira
shows only to some, such as Development.

A change of `fields` applies when the next content syncs have read every issue again. To
do it at once, run `fyrr writer sync jira-eng --kind content --full`, then
`fyrr writer commit`.

### When changes arrive

| What changed | When fyrr follows |
| --- | --- |
| A new or changed issue | The next content sync |
| An edited or deleted comment, when the issue itself did not change | Within about 12 hours. Jira does not report it, so the connector reads all issues again in turn |
| An archived or deleted issue | The next complete listing, once a day by default |
| A restored issue | The next content sync that finds it, within about 12 hours. With `sync`, readers wait for [the permissions run after it](access.md#what-readers-see-when-something-changes) |
| A project that was archived or deleted, or that the account may no longer browse | It loses its readers with the next permissions run, and its documents with the next complete listing. The other projects go on |

**Take a deleted project out of `projects`.** Jira gives the same answer for it as for a
wrong ID, so later syncs can fail.

## Permissions

With `sync`, somebody reads an issue only when Jira lets them through every layer:

1. **The project:** they have the permission Browse Projects.
2. **The issue:** they are in its security level, if it has one.
3. **The comment:** they are in the group or role it is limited to. Otherwise they read
   the issue without that comment.

Groups, roles, project leads and "any logged-in user" become the active people behind
them. So do the reporter, the assignee and people in a field of the issue, when the
permission scheme names them.

| Case | What fyrr does |
| --- | --- |
| Anybody on the internet may browse the project | Skips the project (needs v0.3.0) |
| A Jira Service Management project | Skips the project until access through the customer portal and internal notes can be checked separately |
| A comment that somebody may read only as reporter, assignee or through a field of the issue | Leaves it out for everybody |
| A kind of permission or restriction that fyrr does not know | Gives access to nobody |
| An administrator, or the author of an issue or a comment | No special access |
| A scheme that Jira returns incomplete | The run fails, and the last published rights stay in force |

**Skipped projects (needs v0.3.0).** With `sync`, the other projects keep syncing.
If a project becomes unsupported, the next permissions run removes its readers
when you commit. A temporary error still fails the read and leaves the last rights in force.

Each run reports the projects it skipped under `skipped_projects`, counted once per
project by reason (`service`, `public_browse`). Older cursors can still report
`team_managed` until the next complete read. `writer status` shows
the counts from the last permissions and members reads. Add `--sources` for content.
Incremental reads update the counts from the last full read. A skipped project
that becomes supported again is picked up on the next full read, normally within
12 hours. Use `--full` to read it sooner.

For large JQL selections, fyrr compresses the project list. If it still exceeds
the 16 KiB cursor limit, incremental reads continue. Counts can lag behind
changes until the next full read. Permissions track issues that moved ahead of
their indexed content separately. If those moves alone exceed the limit, the
next permissions read rechecks published issues. Sync content to catch up.

If a complete read skips every project, it reports `configuration_error: true`.
**Commit the result** to remove the old readers. Check the source scope. To index a
skipped project, put it in a separate source with `fixed` and choose its readers.

**When the restrictions of comments change,** the text in the index no longer fits them.
By default, permissions runs then fail until the new text is committed. If the new text cannot be
indexed because it is in [quarantine](../architecture.md#terms), the issue is deleted from
the index. It comes back with the first version that can be.

With `fixed`, everybody in `readers` reads every issue. Restricted comments and all
comments of service desks are left out, and Jira is asked about no person.

### Team-managed projects (needs v0.3.0)

With `sync`, open, limited and private team-managed projects use Jira's
[bulk permission check](https://developer.atlassian.com/cloud/jira/platform/rest/v3/api-group-permissions/#api-rest-api-3-permissions-check-post).
For each active Atlassian account, Jira must return **both the project and
the issue** for `BROWSE_PROJECTS`. This includes issues restricted to a role.
A restricted comment also requires membership in its group or project role.
An unresolved restriction gives nobody access to that comment.

An anonymous Browse check that returns 401, 403 or 404 grants nobody access.
The connector continues with the checks for signed-in accounts. On those
bulk checks the same errors stop the run. The connector retries temporary
network failures, rate limits and server errors within its usual limits.
A malformed answer or a check that still fails stops the read before it
publishes any changes. The last published rights remain in force.

Run `permissions` and `members` together. Both check every issue, even
without edits. Either successful run can revoke access on commit. If an
issue is created, archived, moved or changes who can read it between the
two reads, an affected reader can temporarily lose access to **all issues
in that project**. This can recur in a busy project until the reads agree.
A new reader also needs a content refresh to see restricted comments.

Each readable team project adds one reader token per person. Each distinct
group or role that lets that person read a restricted comment adds a token
**per issue**. The same role on 300 issues adds 300 tokens. If the person's
total exceeds [`max_tokens_per_user`](../identity.md) (5,000 by default),
their requests fail with `authorization_unavailable` across the namespace.

For **150 active people, 50 team-managed projects and 5,000 issues**, each
`permissions` or `members` run adds the following requests on a stable site.

| Check | Requests per run |
| --- | ---: |
| Anonymous Browse at the site, once per project | 50 |
| Confirm each issue still belongs to the project and scope, 50 IDs per search | 100 |
| `POST /rest/api/3/permissions/check`, 150 people × 5 batches | 750 |
| Total for these checks | 900 |

Each POST takes up to 1,000 projects and 1,000 issues. The first batch
includes all 50 projects. Both runs together add 1,800 requests, including
1,500 POSTs. This excludes retries and the usual reads of issues, comments, projects,
people, groups and roles. Content and reconciliation check anonymous Browse
but make no per-person checks.

**Live verification is pending.** The Jira account in `live-connectors.yml`
uses a company-managed project. The team-managed access and revocation cases
have been tested against a simulated Jira site.

### Connect people

A person connects by themselves when Jira shows their e-mail address and it is in one of the
`corporate_domains`. Set `corporate_domains = []` to
[connect](access.md#connect-accounts-to-people) everybody yourself. The account is
`usr:atlassian.net:<cloud-id>:<account-id>`.

## Limits

- **Issues:** up to 100,000 for each source. Above that, deleted issues are never removed.
  Split the source.
- **Time:** an issue takes four requests, or six with `jql`. So 1,000 issues take about
  two minutes, or three with `jql`.
- **For 50,000 issues** selected by key or ID, [allow about 100 minutes each](../sizing.md#how-long-will-the-first-import-take)
  for content, permissions and members on the first read. They run in sequence.
  Set `--timeout 6h` on `fyrr writer sync` or `fyrr writer serve` to leave room
  for a listing and retries, or `--timeout 2h` for a single kind of read.
- **A permissions run must finish in one go.** The first one reads every issue, and so
  does one every 12 hours. The default `--timeout` of 10 minutes is enough for about 5,000
  issues per read. Give the worker time for all the reads it runs together.
  A content sync can continue where the last one stopped.
- **Restricted comments:** in one issue they can be limited to one or two groups, or to
  about ten roles. With more, nobody reads those comments. An issue that names three or
  more groups in fields that grant Browse goes into quarantine.
- **Rate limits:** up to eight issues are read at once. After Jira refuses a request, the
  connector sends one at a time for a minute.

A sync [names the error](README.md#when-a-connector-fails) after `provider_failure`.

| Error | What it means and what to do |
| --- | --- |
| `jira_tenant_identity_mismatch` | `site_url` and `cloud_id` do not belong together |
| `jira_project_key_unknown` | Check for renamed or mistyped keys in `project_keys` and `exclude` and verify Browse Projects |
| `jira_project_list_empty` | Check the account's access and whether exclusions or service desk filtering left any live projects |
| `jira_sync_company_managed_only` | Jira returned an unknown project type. Check the projects in scope |
| `jira_project_changed_during_read`, `jira_policy_catalog_changed` | Somebody changed the project or its rights during the run. The next run reads them again |
| `jira_listing_membership_unproven` | An issue changed while the listing checked it. Nothing was deleted, and the next listing tries again |
| `jira_published_visibility_stale` | The restrictions of comments changed. Sync the content and commit, then the permissions run works again |
| `jira_cursor_invalid` | After a downgrade to 0.2.1, the older connector may reject a newer cursor. Run `writer sync` with `--full` for each affected kind (content, permissions or members) |
