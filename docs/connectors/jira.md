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
| `scope.projects` or `scope.jql` | Exactly one. JQL is a bounded static expression: no `ORDER BY`, saved filters, `currentUser()`, `membersOf()` or relative-time functions. Jira reads the calendar dates in it in the time zone of the account. |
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
  with a two-minute `updated` overlap and a full rescan every 12 hours; comment edits and deletions that do not touch
  the parent are caught by a rotation over published issues targeting 12
  hours. Changed issues are read before the rotation's share.
- A content sync that is stopped, by `--timeout` for example, goes on where it
  was: each batch carries the ID of the last issue handed over, or the place
  of the rotation. While nothing changed, that place is saved once a minute. An
  issue that returned behind it is read first. One that changed behind it is
  read again at the end, and so is one with restricted comments. Another change
  that does not touch `updated` is left to the rotation. During a full rescan of
  a large source new issues, which have the highest IDs, arrive last.
  While a sync is unfinished, a fyrr older than this behavior refuses its
  cursor (`jira_cursor_invalid`): after such a downgrade run
  `fyrr writer sync <source> --kind content --full`.
- A project that leaves the scope, is archived or deleted loses its
  grants and its documents at the next complete listing. The same holds for
  one the account may no longer browse. The other projects go on. Take a
  deleted project out of `scope.projects`: Jira answers for it as for a wrong
  ID. Once its issues have left the index, each content sync with `--full`
  fails, and after a change of the scope, `permissions` or `readers` all of
  them do until the project is out. A project that comes back returns with
  the next full rescan.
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

The indexed text of an issue belongs to the comment restrictions it was read
with. A permissions or members read that finds an issue with other ones fails
(`jira_published_visibility_stale`) and runs again, until the new content is
committed. An issue whose new version is
[quarantined](../architecture.md#terms) would never get there, so it is
deleted from the index instead of keeping its old text. It returns with the
first version that can be indexed.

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
- Up to eight issues are read at once. A 429 `Retry-After` or a used-up
  rate-limit header holds all requests of the run, which are then sent one at a
  time for a minute, or until the run ends if the limit is back within the next
  minute; six attempts with bounded backoff per request. No writes, webhooks or
  audit-log dependency.
- An issue takes four requests, six with `scope.jql`. At 200 ms a request,
  1,000 issues take about two minutes, three with `scope.jql`. A content sync
  may take several runs. A permissions read may not: it is published as a whole
  or not at all, and reads every issue the first time and every 12 hours. The
  default `--timeout` of 10 minutes is enough for about 5,000 issues. For a
  larger source give `fyrr writer sync` or `fyrr writer serve` a `--timeout` of
  two minutes for each 1,000 issues, or three. The first members read takes as
  long as a permissions read; later ones read only issues that are not in the
  index, changed ones and the rotation's share.
- Bounded JQL (8 KiB), IDs, lists, document depth and response sizes.
  Offset-paged catalogs (comments, users, members) are read as one checked
  snapshot and reread once on movement; instability fails the pass.
- Under `sync`, the comments of one issue can be restricted to one group,
  usually to two, or to about ten project roles. A group in a group picker
  field that grants Browse counts, too. With more, nobody reads the restricted
  comments of that issue. An issue with three or more such picker groups is
  quarantined.
- Policy groups per project are bounded by levels and visibility targets in
  use; a subject exceeding `identity.max_tokens_per_user` is refused by the
  reader, not truncated.
- Cursors hold timestamps, numeric IDs and digests only.
