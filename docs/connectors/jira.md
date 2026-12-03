# Jira Cloud connector

> **In short**
>
> - Reads issues and comments from Jira Cloud with a scoped service-account
>   API token.
> - Modes: `sync` for company-managed software and business projects, `fixed`
>   for any project.

## Setup

1. Create a dedicated service account and a scoped API token for it. Put
   the token in an environment variable; the client sends it as Bearer
   authentication. Use the numeric `id` from project API responses for
   `scope.projects`. Requests go through the Cloud
   gateway `https://api.atlassian.com/ex/jira/<cloud-id>`.
2. Find the site's cloud ID (`https://<site>.atlassian.net/_edge/tenant_info`).
   The connector verifies the site URL and cloud ID every run and sends
   credentials only to that gateway.
3. Rights for `sync`: the account needs **Administer Jira** (security-level
   members and application roles), **Browse users and groups**, the
   project rights to read permission schemes and roles, and the API scopes
   for issues, comments, users, groups, projects, roles, permission schemes
   and security schemes. Administrator rights do not make content visible:
   the account must also hold every Browse permission, security level and
   comment-visibility group of the content to sync.
4. Rights for `fixed`: Browse Projects plus the security levels and comment
   visibilities of the content to read.

## Configuration

See [shared configuration](README.md#shared-configuration) for installation,
permission intervals, encryption keys and identity links.

```toml
[[sources]]
id = "jira-eng"
type = "jira"
permissions = "sync"                   # or "fixed" with readers = [...]

[sources.intervals]                    # for sync only; leave out with fixed
permissions = "15m"

[sources.settings]
site_url = "https://acme.atlassian.net"
cloud_id = "11111111-1111-4111-8111-111111111111"
api_token = { env = "FYRR_JIRA_API_TOKEN" }

[sources.scope]
projects = [10001, 10002]              # stable numeric project IDs ...
# jql = "project = 10001 AND status != Closed"   # ... or one bounded static JQL expression
issue_types = []                       # issue type IDs; empty = all
labels = []                            # any-of exact labels
skip_comment_authors = []              # account IDs whose comments are omitted
fields = ["customfield_10042"]         # custom field IDs to index as text; default []
```

| Key | Meaning |
| --- | --- |
| `settings.site_url`, `cloud_id` | Pinned HTTPS site and its Cloud UUID; both verified. |
| `settings.api_token` | Environment reference to the scoped token. |
| `settings.api_endpoint` | Optional HTTPS or loopback origin instead of the cloud gateway. |
| `scope.projects` or `scope.jql` | Exactly one. JQL is a bounded static expression: no `ORDER BY`, saved filters, `currentUser()`, `membersOf()` or relative-time functions. |
| `scope.issue_types`, `labels`, `skip_comment_authors` | Optional narrowing (at most 256, 64 and 256 entries). |
| `scope.fields` | Optional custom field IDs (`customfield_<number>`, at most 16, unique) rendered as text, for example acceptance criteria. |

Issues are identified by numeric ID (`jira:<cloud-id>:issue:<id>`), so
key changes, project renames and moves keep their identity.

## Documents

- One document per issue: summary, description and the selected standard
  fields (status, type, priority, labels, reporter, assignee) as
  located sections (the summary section starts with the issue key, as
  `PROJ-123 Summary text`, so excerpts show it and a plain query for the key
  can match its tokens), then **one section per comment** with that comment's
  own audience. Long text is split into units of at most 16 KiB. A comment's
  text starts with a line naming its author (`Ada Lovelace:`, `Ada Lovelace
  (customer):` for a service-desk customer, `unknown:` when Jira names
  none); the line has the comment's audience and counts toward
  `document_max_bytes`. The name is the one Jira shows the connector's
  account, chosen by its owner: a person who shows their full name only to
  their organization is named in full to every reader of the comment, as the
  issue's `author` already is.
- Each custom field listed in `scope.fields` that holds text becomes one
  `field` section labelled with its ID (for example `customfield_10042`), after the
  standard fields and before the comments, in the configured order. Rich
  text, plain strings (dates and URLs among them) and numbers are rendered;
  other values (options, lists, users) and empty fields are skipped. A field's text has the
  issue's audience, like the description, so list only fields every reader
  of the issue may see (not, for example, the Development field, which Jira
  shows only with the development-tools permission). Find a field's ID in its URL in
  Jira administration (**Issue fields**) or with `GET /rest/api/3/field`.
  Changing `scope.fields` makes the next content sync reread every issue; to
  apply it at once run `fyrr writer sync <source> --kind content --full`,
  then `fyrr writer commit`.
- The issue key is the document attribute `jira.key`, exactly as Jira
  returns it. `search` with `attributes: [{"key": "jira.key", "values":
  ["PROJ-123"]}]` returns that issue if the caller may read it, also without
  a `query` (then `order` must be `updated_at`). Add `sources` when two Jira
  sites are indexed: keys are unique per site only. A moved
  issue keeps its document and gets its new key when it is next read.
- Rich text (Atlassian Document Format) is rendered to plain text; mentions
  keep readable labels. A link renders as `text (url)` and a smart-link card
  as its URL, for `http` and `https` only. Media is dropped; attachments and linked issues are not
  followed.
- Under `permissions = "fixed"`, a `links` section lists the issue's parent
  and issue links, one line each, keys only (`parent: PROJ-100`,
  `blocks: PROJ-140`); look a key up with `jira.key`. Under `sync` there is
  no such section: Jira hides a link from a reader who may not see the
  linked issue, and an issue's synced audience covers that issue alone.
- Title, author, project, status and timestamps come from issue fields,
  never from hidden comments. Unknown dates stay null.
- Issues are discovered through the enhanced search API ordered by ID
  with a two-minute `updated` overlap; comment edits and deletions that do
  not touch the parent are caught by a rotation over published issues
  targeting 12 hours. Every 12 hours a rescan searches the whole scope for
  issues the windowed searches missed. The content rescan reads an issue
  fyrr does not hold, one updated since the minute the last pass's search
  started at, and one the search places in another project or security
  level than its published binding; it leaves every other known issue to the
  rotation. A content rescan cut short by `--timeout` runs again from the
  start on the next pass; the issues it already handed over are known by
  then, so only what is still missing is read. The permissions rescan reads
  every issue. A project that leaves the scope, is archived or deleted loses
  its grants and its documents at the next complete listing.
- A listing reads every issue its search finds, then searches again. An
  issue whose `updated` time, project and security level did not move is
  checked with a search reconciled for its ID (`reconcileIssues`, 50 IDs per
  search) instead of being read again; every other issue is read again. The
  listing completes when two passes agree and no project moved.
- An archived issue is deleted by the first complete listing whose searches no
  longer return it, also not one reconciled for its ID (`reconcileIssues`);
  Jira still answers a direct read of it. An issue that changes while it is
  checked fails the listing (`jira_listing_membership_unproven`), which then
  deletes nothing. A restored issue, or one that such a search left out by
  mistake, returns with the first content sync whose search finds it when its
  `updated` time moved, and otherwise with the first full rescan (every 12
  hours) that does; `--full` is not needed. Under `sync` it is hidden until a
  permissions read that follows the delete names its readers: see [Deletes and returns](authoring.md#deletes-and-returns).
- Not synced: attachments, worklogs, team-managed project permissions and
  Jira Service Management portal rules under `sync` (those projects are
  refused there; `fixed` reads their visible fields and omits service-desk
  comments).

## Permissions

Permission snapshots are reused within a run; see [source revocation timing](../security.md#source-polling).
A run reads each project, the application-role list, each group a holder or
comment names and each project's role catalog once. Before it hands anything
over it reads each of them again: one that moved fails the run
(`jira_project_changed_during_read`, `jira_policy_catalog_changed`), and the
next run reads them afresh.

A permissions read re-reads the issues that changed and the rotation's
share. After a membership change it searches every security level again;
it re-reads each issue of a level whose level or Browse rule has a
reporter, assignee or picker holder, since only their own readers depend on
group and role members, and, at a level with static holders only, each
issue the search places elsewhere than its published binding. The members
read builds the policy groups of each project and of every published
issue's binding. It reads its candidate issues, as the permissions read
does after a membership change, only to refuse a published visibility that
is out of date (`jira_published_visibility_stale`) before any group grows.
A comment restriction or security level that no published issue carries
yet gets its group on the members read after the content sync that
publishes it; until then nobody reads through it.

Under `sync` the audience of an issue is the intersection of three layers:
the project's static Browse holders, the issue's security level and each
comment's visibility restriction. Jira users, groups, project roles,
project leads, application access and "any logged-in user" holders are
resolved to concrete active human accounts; reporter, assignee and
user-picker holders add per-issue users.

| Jira case | Result |
| --- | --- |
| Unsecured issue in a static project | project container `jira:<cloud-id>:project:<id>` plus policy groups |
| Secured or user-dependent issue | the issue's own readers; no container |
| Comment with group or role visibility | a separate record readable by the matching policy group only |
| Comment readable only through a reporter, assignee or picker field | deliberately omitted (under-shared) |
| Public or anonymous Browse | refused under `sync`; use `fixed` |
| Unknown holder type or unknown comment visibility | grants nobody (under-shared) |
| Malformed scheme, incomplete member page | the permission pass fails ([failure handling](README.md#shared-configuration)) |

User tokens are `usr:atlassian.net:<cloud-id>:<accountId>`; groups are
synthetic policy groups per project, level and visibility target. There is
no administrator, creator or author bypass. See [corporate identity links](README.md#shared-configuration) for member
e-mail handling.

Under `fixed` the configured readers apply; restricted and
unknown-visibility comments are omitted, and no scheme, role, group or
directory call is made.

## Limits

- Each search is limited to 100,000 issues. Keep each source's configured
  project or JQL scope within that bound; split larger scopes into separate
  sources. A source above the limit cannot complete reconciliation, so its
  listing never authorizes deletions.
- Serial requests honoring 429 `Retry-After` and the rate-limit headers;
  six attempts with bounded backoff per request. No writes, webhooks or
  audit-log dependency.
- Bounded JQL (8 KiB), IDs, lists, document depth and response sizes.
  Offset-paged catalogs (comments, users, members) are read as one checked
  snapshot and reread once on movement; instability fails the pass. A
  catalog that states its total and fits one page is read once, except a
  list of a group's members or a level's holders, which is read again so a
  member removed meanwhile is gone in the same pass.
- Policy groups per project are bounded by levels and visibility targets in
  use; a subject exceeding `identity.max_tokens_per_user` is refused by the
  reader, not truncated.
- Cursors hold timestamps, numeric IDs and digests only.
