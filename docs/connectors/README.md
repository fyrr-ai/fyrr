# Connectors

> **In short**
>
> - The table links setup instructions for local files, Google Drive,
>   Notion, GitHub, Slack, Jira Cloud, Jira Data Center, Asana, Airtable,
>   ClickUp, Linear, monday.com, YouTrack, Confluence Cloud,
>   Confluence Data Center, Outline, GitLab, BookStack, Box, OneDrive, OneNote, Microsoft Teams, SharePoint, Outlook Calendar, Outlook, Trello, Coda, Dropbox, Nextcloud, Google Cloud Storage, Azure Blob Storage, GitBook, Google Calendar, Google Chat, Azure DevOps, Bitbucket Cloud, Guru, Miro, Zoom, ServiceNow, Snowflake, Zendesk, S3, SMB, Salesforce, Dynamics 365, Discord, Discourse, public web pages, RSS/Atom, MediaWiki, Zulip, PostgreSQL, IMAP, Intercom, HubSpot and Gmail.
> - The rules every source shares, such as `sync` and `fixed` permissions,
>   reconcile listings and [quarantine](../architecture.md#terms).
> - For a source of your own, see [writing a provider](authoring.md).

A connector [provider](../architecture.md#terms) is a Python package. The
`fyrr` binary contains no connectors and no Python: the commands that run
connectors start a Python provider host in the environment `VIRTUAL_ENV`
names (or the `python3` next to `fyrr` or on `PATH`; see
[downloadable binaries](../deployment.md#downloadable-binaries)), which
discovers providers through the `fyrr.connectors` entry point group. Each
isolated worker process starts its own host and runs the providers in it.
The bundled providers ship in the `fyrr-connectors` package (a wheel that
each release publishes; install the wheel of this release, not the package
from the index) and in the `fyrr` image. The image installs the remote provider extras (`google-drive`, `notion`, `github`, `slack`, `jira`, `jira-dc`,
`asana`, `azure-blob`, `azure-devops`, `airtable`, `bookstack`, `box`, `onedrive`, `onenote`, `teams`, `sharepoint`, `outlook-calendar`, `outlook`, `clickup`, `trello`, `coda`, `dropbox`, `nextcloud`, `gcs`, `gitbook`, `google-calendar`, `google-chat`, `bitbucket`, `guru`, `miro`, `zoom`, `servicenow`, `snowflake`, `zendesk`, `postgresql`, `s3`, `smb`, `salesforce`, `dynamics-365`, `discord`, `discourse`, `mediawiki`, `rss`, `web`, `zulip`, `intercom`, `hubspot`, `gmail`, `imap`, `linear`, `monday`, `youtrack`, `confluence`,
`confluence-dc`, `outline`, `gitlab`). The `imap` extra adds no dependencies. Without the package, commands
that need providers stop with a message that says to
install the release's wheel, with the extras you need, into a virtual
environment and set `VIRTUAL_ENV`.

| Source `type` | Reads | Permission modes | Page |
| --- | --- | --- | --- |
| `local-files` | UTF-8 text and optional PDF and Office files | `fixed`, `sync` (Linux accounts) | [local-files](local-files.md) |
| `google-drive` | Google Docs, Sheets and Slides exported to text | `sync`, `fixed` | [google-drive](google-drive.md) |
| `notion` | pages and database rows under root pages | `sync` (personal access tokens), `fixed` | [notion](notion.md) |
| `github` | issues, pull requests, branch prose; code opt-in | `sync` (private repositories), `fixed` | [github](github.md) |
| `slack` | channel conversation windows and threads | `sync`, `fixed` | [slack](slack.md) |
| `jira` | Jira Cloud issues with per-comment audiences | `sync`, `fixed` | [jira](jira.md) |
| `jira-dc` | Issues without a security level in one Jira Data Center project | `fixed`, `sync` (reader credentials) | [jira-dc](jira-dc.md) |
| `asana` | Tasks in one Asana project | `fixed`, `sync` (reader credentials) | [asana](asana.md) |
| `airtable` | Selected fields from one Airtable table | `fixed`, `sync` (reader credentials) | [airtable](airtable.md) |
| `bookstack` | Published pages in selected BookStack books | `fixed`, `sync` (reader credentials) | [bookstack](bookstack.md) |
| `box` | Text and optional PDF and Office files in one Box folder | `fixed`, `sync` (reader credentials) | [box](box.md) |
| `onedrive` | Text and optional PDF and Office files in one OneDrive folder | `fixed`, `sync` (delegated Graph tokens) | [onedrive](onedrive.md) |
| `onenote` | Page titles and text in one OneNote section | `fixed`, `sync` (delegated Graph tokens) | [onenote](onenote.md) |
| `teams` | Posts and replies in one Microsoft Teams channel | `fixed`, `sync` (delegated Graph tokens) | [teams](teams.md) |
| `sharepoint` | Published modern pages and an optional library folder on one SharePoint site | `fixed`, `sync` (delegated Graph tokens) | [sharepoint](sharepoint.md) |
| `outlook-calendar` | Normal-sensitivity events in one Outlook calendar and date range | `fixed`, `sync` (delegated Graph tokens) | [outlook-calendar](outlook-calendar.md) |
| `outlook` | Messages in one Outlook mail folder | `fixed`, `sync` (delegated Graph tokens) | [outlook](outlook.md) |
| `clickup` | Tasks and subtasks in one ClickUp List | `fixed`, `sync` (reader credentials) | [clickup](clickup.md) |
| `trello` | Visible open cards on one Trello board | `fixed`, `sync` (reader credentials) | [trello](trello.md) |
| `coda` | Visible canvas pages in one Coda document | `fixed`, `sync` (reader credentials) | [coda](coda.md) |
| `dropbox` | Text and optional documents in one Dropbox folder | `fixed`, `sync` (reader credentials) | [dropbox](dropbox.md) |
| `nextcloud` | Text and optional documents in one Nextcloud folder | `fixed`, `sync` (reader credentials) | [nextcloud](nextcloud.md) |
| `gcs` | Text and optional PDF and Office files under one Google Cloud Storage prefix | `fixed`, `sync` (reader credentials) | [gcs](gcs.md) |
| `azure-blob` | Text and optional PDF and Office files under one Azure Blob container prefix | `fixed`, `sync` (reader credentials) | [azure-blob](azure-blob.md) |
| `gitbook` | Pages in one GitBook space at its active revision | `fixed`, `sync` (reader credentials) | [gitbook](gitbook.md) |
| `google-calendar` | Events on one Google calendar | `fixed`, `sync` (reader credentials) | [google-calendar](google-calendar.md) |
| `google-chat` | Text messages in one named space with history enabled | `fixed`, `sync` (reader credentials) | [google-chat](google-chat.md) |
| `azure-devops` | Selected work items, wiki pages or Git files in one Azure DevOps project | `fixed`, `sync` (reader credentials) | [azure-devops](azure-devops.md) |
| `bitbucket` | Pull requests and published comments in one Bitbucket Cloud repository | `fixed`, `sync` (reader credentials) | [bitbucket](bitbucket.md) |
| `guru` | Published cards in one Guru collection | `fixed`, `sync` (reader credentials) | [guru](guru.md) |
| `miro` | Text from items on one Miro board | `fixed`, `sync` (reader credentials) | [miro](miro.md) |
| `zoom` | Cloud recording transcripts for one host and date range | `fixed`, `sync` (reader credentials) | [zoom](zoom.md) |
| `servicenow` | Published knowledge articles or selected incidents and comments | `fixed`, `sync` (reader credentials) | [servicenow](servicenow.md) |
| `snowflake` | Selected columns of one Snowflake view | `fixed`, `sync` (reader credentials) | [snowflake](snowflake.md) |
| `zendesk` | Public Help Center articles or selected tickets and public replies | `fixed`, `sync` (anonymous access or reader credentials) | [zendesk](zendesk.md) |
| `postgresql` | Selected columns from one table or view | `fixed`, `sync` (reader credentials) | [postgresql](postgresql.md) |
| `s3` | Text and optional PDF and Office files under one bucket prefix | `fixed`, `sync` (reader credentials) | [s3](s3.md) |
| `smb` | Text and optional PDF and Office files in one encrypted share folder | `fixed`, `sync` (reader credentials) | [smb](smb.md) |
| `salesforce` | Selected records and fields of one Salesforce object | `fixed`, `sync` (personal OAuth tokens) | [salesforce](salesforce.md) |
| `dynamics-365` | Selected active Dataverse accounts | `fixed`, `sync` (personal access tokens) | [dynamics-365](dynamics-365.md) |
| `discord` | Messages and replies in one guild text channel | `sync` (channel history permissions), `fixed` | [discord](discord.md) |
| `discourse` | Public posts in selected topics | `fixed`, `sync` (anonymous access) | [discourse](discourse.md) |
| `mediawiki` | Selected public MediaWiki or Wikipedia pages | `fixed`, `sync` (anonymous access) | [mediawiki](mediawiki.md) |
| `rss` | Current items in one public RSS or Atom feed | `fixed`, `sync` (anonymous access) | [rss](rss.md) |
| `web` | Selected public HTML pages on one site | `fixed`, `sync` (anonymous access) | [web](web.md) |
| `zulip` | Messages in one Zulip channel | `sync` (subscribers with full history), `fixed` | [zulip](zulip.md) |
| `intercom` | Public Help Center articles in one collection | `fixed`, `sync` (configured profiles, public articles only) | [intercom](intercom.md) |
| `hubspot` | Selected properties of HubSpot deals or companies | `fixed`, `sync` (user-level tokens and beta record permissions) | [hubspot](hubspot.md) |
| `gmail` | Messages with one label in one Gmail mailbox | `fixed`, `sync` (reader credentials for the same mailbox) | [gmail](gmail.md) |
| `imap` | Subjects and inline bodies in one mailbox | `fixed`, `sync` (reader credentials) | [imap](imap.md) |
| `linear` | Unarchived issues in selected Linear teams | `fixed`, `sync` (reader credentials) | [linear](linear.md) |
| `monday` | Active items and selected text columns on one monday.com board | `fixed`, `sync` (reader credentials) | [monday](monday.md) |
| `youtrack` | Unrestricted reported issues in one YouTrack project | `fixed`, `sync` (reader credentials) | [youtrack](youtrack.md) |
| `confluence` | Confluence Cloud pages in selected spaces | `sync` (page checks), `fixed` | [confluence](confluence.md) |
| `confluence-dc` | Rendered current pages in one Confluence Data Center space | `fixed`, `sync` (reader credentials) | [confluence-dc](confluence-dc.md) |
| `outline` | Published documents in one Outline collection | `sync` (document users), `fixed` | [outline](outline.md) |
| `gitlab` | Issues and merge requests in one GitLab project | `sync` (private project members), `fixed` | [gitlab](gitlab.md) |

**Maturity.** A [daily workflow](../../.github/workflows/live-connectors.yml)
runs these connectors with the real CLI against a disposable real server or a
test account at the provider. It finds a known document as an allowed reader,
hides it from another one, removes the reader's access at the source and gives
it back: Asana, Bitbucket, BookStack, Box, ClickUp, Coda, Confluence Cloud,
Confluence Data Center, Discourse, GitLab, HubSpot, IMAP, Jira Cloud, Jira Data
Center, Linear, local files, MediaWiki, monday.com, Nextcloud, Notion, Outline,
PostgreSQL, RSS/Atom, Salesforce, SMB, Trello, web pages, YouTrack and Zulip.

The workflow also reads test accounts at Airtable, Discord, GitBook and
ServiceNow, but does not change access there. S3 runs against a compatible
server and Zendesk against a public help center. All other connectors have been
tested only against synthetic APIs. The first run of a connector against its
real service has often found defects, so try it on test data first.

Every provider page covers setup (credentials and API scopes), the
`settings` and `scope` keys, what becomes a document, how permissions map
to reader tokens (user and group grants), and known limits.

## Python versions

The SDK and the bundled providers need Python 3.11 or newer. The connector
test suite and `mypy` were run by hand under CPython 3.11, 3.12, 3.13 and 3.14
for this release; CI runs the default, 3.13. The `fyrr`
binary does not link Python, so the interpreter only has to be one the
SDK supports; it need not match the one `fyrr` was built with.

## Shared configuration

In a checkout, install a remote provider's extra with
`(cd connectors && uv sync --locked --extra slack)`, replacing `slack` with
its source type. Rerun this after `scripts/doctor`, which syncs the
environment without extras. The full image includes all bundled extras.
A source's `settings.api_endpoint` can select a trusted proxy or test server;
leave it at its default for the upstream API.
Slack and Jira Cloud `settings.corporate_domains` default to
`identity.directory.verified_domains`; only corporate e-mails in these domains
link automatically to canonical users. Set `[]` to require explicit links.
See [identity configuration](../identity.md).

For `permissions = "sync"`, set `identity.encryption_key` and intervals:

```toml
[sources.intervals]
permissions = "15m"
members = "15m"
```

A failed or partial permission/member read publishes nothing and keeps the
last published rights; the reader has no clock, so a source that stays broken
is retired by the operator. See [revocation](../security.md#revocation).

Common rules for every source:

- `permissions = "sync"` publishes the source's own access rights and needs
  `intervals.permissions`; `intervals.members` is optional and, when set,
  its reads are recorded in `writer status` too. `permissions = "fixed"` grants the
  configured `readers` to every document and makes no permission or member
  reads.
- Every source runs a full-ID listing on `intervals.reconcile` (1 day);
  only a listing the provider marks complete may delete documents.
- Documents over `document_max_bytes`, invalid text or a malformed
  representation are quarantined: the last good revision stays visible and
  `writer status` counts the quarantine. Only a [`jira`](jira.md#permissions)
  issue whose comment restrictions changed as well leaves the index.
- A document whose URL is over 4,096 bytes, as a long file path can be, is
  skipped, and removed if it was indexed before: no citation can hold it.
- The `gmail`, `google-calendar`, `google-chat` and `miro` APIs have a quota
  per minute, and their refusal need not have a `Retry-After`. With
  `permissions = "fixed"` the connector repeats such a request up to five
  times within about two minutes. With `permissions = "sync"` it does not: a
  permissions run publishes its revocations when it ends, so waiting for one
  reader would hold up those of the others.
- A connector that checks access with two complete passes over the source
  grants a document only to the readers whom both passes found for it. From
  the others it is hidden until the next run, also when it only changed in
  between or a shifted page made one pass miss it. A reader with documents in
  only one of the passes may have had a failed read: such grants are
  inconsistent, and the run fails.
- A failed permission scan keeps the previous grants. For
  [Notion](notion.md#checking-each-readers-access),
  [Jira Data Center](jira-dc.md#synchronized-access),
  [Confluence Data Center](confluence-dc.md#synchronized-access),
  [Asana](asana.md#synchronized-access),
  [Airtable](airtable.md#synchronized-access),
  [BookStack](bookstack.md#synchronized-access),
  [Box](box.md#synchronized-access),
  [OneDrive](onedrive.md#delegated-access-checks),
  [Outlook](outlook.md#synchronized-access),
  [Outlook Calendar](outlook-calendar.md#synchronized-access),
  [SharePoint](sharepoint.md#delegated-access-checks),
  [Microsoft Teams](teams.md#delegated-access-checks),
  [OneNote](onenote.md#synchronized-access),
  [ClickUp](clickup.md#synchronized-access),
  [Trello](trello.md#synchronized-access),
  [Coda](coda.md#synchronized-access),
  [Dropbox](dropbox.md#synchronized-access),
  [Nextcloud](nextcloud.md#synchronized-access),
  [Google Cloud Storage](gcs.md#synchronized-access),
  [Azure Blob Storage](azure-blob.md#synchronized-access),
  [GitBook](gitbook.md#synchronized-access),
  [Google Calendar](google-calendar.md#synchronized-access),
  [Google Chat](google-chat.md#synchronized-access),
  [Azure DevOps](azure-devops.md#synchronized-access),
  [Bitbucket Cloud](bitbucket.md#synchronized-access),
  [Guru](guru.md#synchronized-access),
  [Miro](miro.md#synchronized-access),
  [Zoom](zoom.md#synchronized-access),
  [ServiceNow](servicenow.md#synchronized-access),
  [Snowflake](snowflake.md#synchronized-access),
  [Zendesk tickets](zendesk.md#synchronized-access),
  [PostgreSQL](postgresql.md#synchronized-access),
  [S3](s3.md#synchronized-access),
  [SMB](smb.md#synchronized-access),
  [Salesforce](salesforce.md#synchronized-access),
  [Gmail](gmail.md#synchronized-access),
  [IMAP](imap.md#synchronized-access),
  [Dynamics 365](dynamics-365.md#synchronized-access),
  [Linear](linear.md#synchronized-access),
  [monday.com](monday.md#synchronized-access) and
  [YouTrack](youtrack.md#synchronized-access), a failed personal read excludes
  that reader from the result. A successful scan can revoke all grants.
  [HubSpot](hubspot.md#synchronized-access) also requires a record-level
  permission check. Two failed permission listings can revoke all grants.
  [Discourse](discourse.md#synchronized-access),
  [MediaWiki](mediawiki.md#synchronized-access),
  [RSS and Atom](rss.md#synchronized-access), [Web](web.md#synchronized-access) and
  [Zendesk Help Center](zendesk.md#synchronized-access) grant a public
  principal access to matching revisions. Two failed anonymous reads can
  revoke all public grants.
  [Intercom](intercom.md#synchronized-access) checks public visibility for
  explicitly configured profiles. It never uses personal credentials.
- Settings secrets are `{ env = "VAR" }` references, validated by the
  provider's schema (`fyrr config check`, `fyrr config schema`).
- `fyrr writer sync --dry-run` runs the provider and validates its output
  without writing anything.

[Writing a provider](authoring.md) describes the SDK contract for your own
sources.
