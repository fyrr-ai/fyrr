# Connectors

> **In short**
>
> - A connector copies documents, and who may read them, from one service into
>   fyrr. There are 66 of them, listed [below](#all-connectors).
> - To add one, install it, give it a read-only credential, describe it in
>   `fyrr.toml`, then sync and commit.
> - For other services, [import a JSON Lines file](jsonl.md) (needs v0.3.0) or
>   [write a provider](authoring.md) in Python.

## Add a source

A *source* is one `[[sources]]` table in `fyrr.toml`: one connector, one credential
and one thing to read, such as a project or a folder. This example reads an Asana
project. The steps are the same for every connector.

1. **Install the connector.** Its extra has the same name as its `type`. In a
   checkout:

   ```sh
   (cd connectors && uv sync --locked --extra asana)
   ```

   Name every extra you need in one command, because uv removes the others. The
   contributors' `scripts/doctor` removes them too. With a downloaded binary,
   [install the wheel](../deployment.md#downloadable-binaries) instead. The `fyrr`
   image already has every connector. For JSON Lines, use the `jsonl` extra.
   `local-files` needs no extra.

2. **Create a credential** at the service that can only read. Put it into the
   writer's environment. The configuration names the variable, never the value:

   ```sh
   export FYRR_ASANA_TOKEN="…"
   ```

   On the Docker Compose team server, [put it into a file](../team-server.md#add-a-source) instead.

3. **Describe the source.** Start with one space, project or folder so the first sync
   finishes quickly and you can check what it reads and costs. The connector's page has a
   block to copy:

   ```toml
   [[sources]]
   id = "asana-ops"              # your name for it; never changes
   type = "asana"
   permissions = "fixed"         # or "sync"
   readers = ["grp:ops"]         # who may read it; only with "fixed"

   [sources.settings]            # how to connect
   token = { env = "FYRR_ASANA_TOKEN" }

   [sources.scope]               # what to read
   project_gid = "1200123456789012"
   ```

   `fixed` shows every document to everybody in `readers`. `sync` gives each person
   only what they can open at the source, and needs [a few more
   steps](access.md#set-it-up): an encryption key, two intervals and accounts that
   belong to people. [Who can read synced documents](access.md) helps you choose.

4. **Try it.** A dry run reads the source and writes nothing. On a terminal (needs v0.3.0)
   it ends with how many documents and how much text it read, and with a paid embedding
   service an upper price for embeddings without retries:

   ```console
   $ fyrr config check
   $ fyrr writer sync asana-ops --dry-run
   source asana-ops (provider asana 0.1.4): ok
     content      batches=1 upserts=2 deletes=0 sections=2 text_bytes=121 oversized=0 cursor_advanced=true
     reconcile    batches=1 root_ids=2 complete=true cursor_advanced=true
   dry run: 1 source(s) passed, 0 failed
   2 documents, 121 B of text
   ```

5. **Publish.** Readers find the documents after the commit:

   ```sh
   fyrr writer sync asana-ops && fyrr writer commit
   ```

6. **Keep it up to date.** `fyrr writer serve` repeats the sync and the commit, by
   default every 15 minutes for each source. It commits what is ready after each
   `writer.commit.coalescing_timer`, so documents become searchable before a long first
   sync ends. [Scheduling](../deployment.md#scheduling) shows cron instead.

7. **Widen the scope later.** Once the first scope looks right, add more spaces, projects
   or folders and run `fyrr writer sync asana-ops --full` once so the source reads from
   the start. Unchanged documents are not written again. A smaller read is never treated
   as the complete list of a source; documents that leave a narrowed scope are removed at
   the latest after the next complete listing (`intervals.reconcile`, once a day by default).

If a step says only that the provider failed, [find out why](#when-a-connector-fails).

## All connectors

**Rights with `sync`** says where the rights come from:
[imported lists](access.md#where-the-rights-come-from), accounts you list,
[reader profiles](access.md#reader-profiles) or public pages. Every connector also
supports `fixed`.

**Tested** says how far a connector is proven:

- **Daily**: a [daily run](../../.github/workflows/live-connectors.yml) uses a real
  server or account. It finds a document as an allowed reader, hides it from another
  one, takes the access away at the source and gives it back.
- **Reads daily**: the same run reads a real service but does not change access there.
- **Simulated**: tested only against an imitation of the service. The first run
  against the real one has often found defects, so start with test data.

### Files and object storage

| Connector | `type` | Reads | Rights with `sync` | Tested |
| --- | --- | --- | --- | --- |
| [Azure Blob Storage](azure-blob.md) | `azure-blob` | Files under one container prefix | Profiles | Simulated |
| [Box](box.md) | `box` | Files in a folder or tree | Profiles | Daily |
| [Dropbox](dropbox.md) | `dropbox` | Files in a folder or tree | Profiles | Daily |
| [Google Cloud Storage](gcs.md) | `gcs` | Files under one bucket prefix | Profiles | Simulated |
| [Google Drive](google-drive.md) | `google-drive` | Docs, Sheets, Slides and uploaded files | Imported | Reads daily |
| [JSON Lines](jsonl.md) (needs v0.3.0) | `jsonl` | One file of exported documents | Fixed readers only | Local file tests |
| [Local files](local-files.md) | `local-files` | Files in directories on the writer's host | Local accounts you list | Daily |
| [Nextcloud](nextcloud.md) | `nextcloud` | Files in a folder or tree | Profiles | Daily |
| [OneDrive](onedrive.md) | `onedrive` | Files in a folder, tree or Entra group (team drives need v0.3.0) | Profiles or drive owners | Simulated |
| [S3](s3.md) | `s3` | Files under one bucket prefix | Profiles | Reads daily, on a compatible server |
| [SharePoint](sharepoint.md) | `sharepoint` | Pages of one site and a library folder or tree | Profiles | Simulated |
| [SMB](smb.md) | `smb` | Files in a folder or tree on an encrypted share | Profiles | Daily |

### Documents and wikis

| Connector | `type` | Reads | Rights with `sync` | Tested |
| --- | --- | --- | --- | --- |
| [BookStack](bookstack.md) | `bookstack` | Published pages in selected books or all visible books | Profiles | Daily |
| [Coda](coda.md) | `coda` | Visible pages of one document | Profiles | Daily |
| [Confluence Cloud](confluence.md) | `confluence` | Pages in the spaces you select | Accounts you list | Daily |
| [Confluence Data Center](confluence-dc.md) | `confluence-dc` | Pages in one global space or several (needs v0.3.0) | Profiles | Daily |
| [Discourse with login](discourse.md#forums-that-require-login) (needs v0.3.0) | `discourse-api` | Posts in selected topics or categories | Fixed readers only | Reads daily |
| [GitBook](gitbook.md) | `gitbook` | Pages in one space or an organization (needs v0.3.0) | Profiles | Reads daily |
| [Guru](guru.md) | `guru` | Published cards in one or more collections (multiple need v0.3.0) | Profiles | Simulated |
| [MediaWiki and Wikipedia](mediawiki.md) | `mediawiki` | Public pages or namespaces | Public | Daily |
| [Private MediaWiki](mediawiki.md#private-wikis-needs-v030) (needs v0.3.0) | `mediawiki-bot` | Pages or namespaces the bot can read | Fixed readers only | Reads daily |
| [Miro](miro.md) | `miro` | Text on one board | Profiles | Simulated |
| [Notion](notion.md) | `notion` | Pages and database rows under the pages you select | Profiles | Daily |
| [OneNote](onenote.md) | `onenote` | Pages in one section | Profiles | Simulated |
| [Outline](outline.md) | `outline` | Published documents in one collection | Imported | Daily |
| [Paperless-ngx](paperless-ngx.md) (needs v0.3.0) | `paperless-ngx` | Current OCR text and metadata of visible documents | Fixed readers only | Reads daily |

### Issues and code

| Connector | `type` | Reads | Rights with `sync` | Tested |
| --- | --- | --- | --- | --- |
| [Asana](asana.md) | `asana` | Tasks in one project | Profiles | Daily |
| [Azure DevOps](azure-devops.md) | `azure-devops` | Work items, wiki pages or files in one project | Profiles | Simulated |
| [Bitbucket Cloud](bitbucket.md) | `bitbucket` | Pull requests and comments in one repository | Profiles | Daily |
| [ClickUp](clickup.md) | `clickup` | Tasks and subtasks in one List or selected Spaces | Profiles | Daily |
| [Forgejo](forgejo.md) (needs v0.3.0) | `forgejo` | Issues, pull requests, comments, reviews and repository files | Fixed readers only | Reads daily |
| [Gitea](gitea.md) (needs v0.3.0) | `gitea` | Issues, pull requests, comments, reviews and repository files | Fixed readers only | Reads daily |
| [GitHub](github.md) | `github` | Issues, pull requests and docs, and code if you ask for it | Imported, private repositories only | Daily |
| [GitLab](gitlab.md) | `gitlab` | Issues and merge requests, with optional comments (needs v0.3.0) | Imported, private projects only | Daily |
| [Jira Cloud](jira.md) | `jira` | Issues, with a separate audience for each comment | Imported | Daily |
| [Jira Data Center](jira-dc.md) | `jira-dc` | Issues without a security level in one project | Profiles | Daily |
| [Linear](linear.md) | `linear` | Issues in the teams you select | Profiles | Daily |
| [monday.com](monday.md) | `monday` | Items on one board | Profiles | Daily |
| [Shortcut](shortcut.md) (needs v0.3.0) | `shortcut` | Stories and epics of one workspace with comments | Fixed readers only | Simulated |
| [Trello](trello.md) | `trello` | Open cards on one board | Profiles | Daily |
| [YouTrack](youtrack.md) | `youtrack` | Unrestricted issues across projects (needs v0.3.0 for multiple projects) | Profiles | Daily |

### Chat, mail, calendars and meetings

| Connector | `type` | Reads | Rights with `sync` | Tested |
| --- | --- | --- | --- | --- |
| [Discord](discord.md) | `discord` | One text channel, or multiple channels with forum posts and public threads (needs v0.3.0) | Accounts you list | Daily |
| [Gmail](gmail.md) | `gmail` | One label in one mailbox or a Workspace group (team mail needs v0.3.0) | Profiles or mailbox owners | Simulated |
| [Google Calendar](google-calendar.md) | `google-calendar` | Events on one calendar or the primary calendars of a Workspace group (team calendars need v0.3.0) | Profiles or calendar owners | Daily for one calendar, simulated for groups |
| [Google Chat](google-chat.md) | `google-chat` | Text messages in one named space | Profiles | Simulated |
| [Granola](granola.md) (needs v0.3.0) | `granola` | Meeting summaries and transcripts | Fixed readers only | Simulated |
| [IMAP](imap.md) | `imap` | Messages in one mailbox | Profiles | Daily |
| [Mattermost](mattermost.md) (needs v0.3.0) | `mattermost` | Threads and conversations in selected team channels | Fixed readers only | Reads daily |
| [Microsoft Teams](teams.md) | `teams` | One channel or all standard channels of one team or selected public teams (needs v0.3.0) | Profiles for one channel | Simulated |
| [Outlook](outlook.md) | `outlook` | One folder in one mailbox or an Entra group (team mail needs v0.3.0) | Profiles or mailbox owners | Simulated |
| [Outlook Calendar](outlook-calendar.md) | `outlook-calendar` | One calendar or an Entra group (team calendars need v0.3.0) | Profiles or calendar owners | Simulated |
| [Slack](slack.md) | `slack` | Conversations and threads in public and private channels | Imported | Simulated |
| [Zoom](zoom.md) | `zoom` | Transcripts of cloud recordings of one host | Profiles | Simulated |
| [Zulip](zulip.md) | `zulip` | Messages in one channel | Imported | Daily |

### Customers and support

| Connector | `type` | Reads | Rights with `sync` | Tested |
| --- | --- | --- | --- | --- |
| [Dynamics 365](dynamics-365.md) | `dynamics-365` | Active accounts in Dataverse | Profiles | Simulated |
| [HubSpot](hubspot.md) | `hubspot` | Deals or companies by ID, or all records of selected types (needs v0.3.0) | Profiles | Daily |
| [Intercom](intercom.md) | `intercom` | Public Help Center articles in one collection | Profiles without credentials | Simulated |
| [Salesforce](salesforce.md) | `salesforce` | Records by ID or selected fields of several objects (needs v0.3.0) | Profiles | Daily |
| [ServiceNow](servicenow.md) | `servicenow` | Knowledge articles, or incidents with comments | Profiles | Reads daily |
| [Zendesk](zendesk.md) | `zendesk` | Public Help Center articles, or tickets with public replies | Public, or profiles for tickets | Reads daily, public articles only |

### Databases and tables

| Connector | `type` | Reads | Rights with `sync` | Tested |
| --- | --- | --- | --- | --- |
| [Airtable](airtable.md) | `airtable` | Selected fields in one table or a whole base (multiple tables need v0.3.0) | Profiles | Reads daily |
| [PostgreSQL](postgresql.md) | `postgresql` | The columns you select from one table or view | Profiles | Daily |
| [Snowflake](snowflake.md) | `snowflake` | The columns you select from one view | Profiles | Simulated |

### Public web

| Connector | `type` | Reads | Rights with `sync` | Tested |
| --- | --- | --- | --- | --- |
| [Discourse](discourse.md) | `discourse` | Public posts in selected topics or categories | Public | Daily |
| [RSS and Atom](rss.md) | `rss` | Current items of one public feed | Public | Daily |
| [Web](web.md) | `web` | The public HTML pages you select on one site | Public | Daily |

## Microsoft 365 app registration (needs v0.3.0)

To run SharePoint, OneDrive, Teams, Outlook or Outlook Calendar unattended, use a
[Microsoft Entra app](https://learn.microsoft.com/en-us/graph/auth-v2-service).
The writer gets a Graph token and renews it before it expires, even during a scan.
App-only renewal has not been tested against a real Microsoft tenant.

1. For [Outlook team mail](outlook.md#team-mailboxes-needs-v030),
   [team calendars](outlook-calendar.md#team-calendars-needs-v030) and
   [OneDrive team drives](onedrive.md#team-drives-needs-v030), choose
   `permissions = "sync"`. For other app sources, choose
   `permissions = "fixed"`. Every listed reader can see everything the
   source indexes. The app does not check each person's Microsoft rights.
   For other sources with `sync`, keep using [delegated tokens](access.md#microsoft-accounts).
2. Register the app in the tenant that owns the data. Grant only the application
   permission on the connector's page and obtain the required consent.
3. Put the client secret **value** in the writer's `FYRR_GRAPH_SECRET` environment
   variable. Replace the source's `[sources.settings]` and `access_token` with
   this table, using the directory and application IDs from the registration.

   ```toml
   [sources.settings.app]
   tenant_id = "11111111-1111-4111-8111-111111111111"
   client_id = "22222222-2222-4222-8222-222222222222"
   client_secret = { env = "FYRR_GRAPH_SECRET" }
   ```

Keep the default Graph endpoint. The writer must reach `login.microsoftonline.com`
and `graph.microsoft.com`. Rotate the secret before it expires and restart the
writer. If Microsoft refuses the secret, check its value and expiry. For a
permission error, check the grant on the selected resource and admin consent.

## What every connector does

A connector's page tells you only what is special about it. The rest is the same
everywhere:

- **New and changed documents** appear after the next sync and commit. With `sync`,
  readers may also have to wait for
  [the next permissions run](access.md#what-readers-see-when-something-changes).
- **Deleted documents** disappear after a sync that is sure they are gone. Most connectors
  read the whole source every time. When a document is missing, they read it all again in
  the same run before they delete. GitHub, Google Drive, Granola, Jira Cloud, Notion and Slack
  read only what changed. They find some deletions only in a complete listing, once a day by
  default (`intervals.reconcile`). To run it at once:
  `fyrr writer sync SOURCE --kind reconcile`.
- **An empty folder or prefix** of a file service does not delete its documents. See
  [below](#an-empty-folder-or-prefix).
- **An incomplete answer** fails the run: a page that is missing, cut short or not what
  the service documents. No document is deleted because it was missing from such an
  answer. Changes that the run sent before stay, and the next run tries again.
- **A document that cannot be read** goes into
  [quarantine](../architecture.md#terms): invalid text, a damaged file, or text over
  `writer.document_max_bytes`. With `fixed`, readers keep the last good version. With
  `sync`, that [depends on the
  connector](access.md#what-readers-see-when-something-changes). `fyrr writer status`
  counts them.
- **A document whose link is over 4,096 bytes** is left out by most connectors, as no
  citation could hold the link. If it was indexed before, it is removed.
- **A scan has bounds**: for most connectors 100,000 documents, 10,000 requests
  including retries, and 16 MiB for each response. The connector's page lists exceptions.
  For `document_limit` or `request_limit` (needs v0.3.0), split the source into
  separate `[[sources]]` tables with distinct IDs and non-overlapping scopes.
  For example, give each GitLab project its own `scope.project_id` instead of
  reading the group. Keep the same permissions and readers. If downloads can
  resume, retry the content sync first. Before removing an old source's table,
  [retire it](../blocked-sources.md#retiring-and-purging-sources). Retirement is permanent.
- **Rate limits** are respected. The connector tries a request up to six times and
  waits up to five minutes in all. When the service asks for more, or does not say for how
  long, the run usually fails, and the next one tries again.
- **Credentials are used as they are.** Unless its page says otherwise, a connector
  does not renew a token. Replace it before it expires, and restart a running
  `fyrr writer serve`: it keeps the environment it started with.
- **`settings.api_endpoint`**, where a connector has it, is the server that receives
  the requests and your credentials. For a cloud service, set it only to use a proxy or
  a test server. It must be HTTPS: `config check` refuses `http://`, except for
  `localhost`, `127.0.0.1` and `[::1]`.

Gmail, Google Calendar, Google Chat and Miro have quotas for each minute and do not
always say how long to wait. With `fixed`, the connector waits and repeats the request
for about two minutes. With `sync` it fails at once, because waiting for one person
would hold up the rights of everybody else.

### An empty folder or prefix

This applies to Azure Blob Storage, Box, Dropbox, Google Cloud Storage, Nextcloud, OneDrive,
S3, SMB and the library of a SharePoint source. `local-files` has [the same
rule](local-files.md#an-empty-directory).

When the service lists nothing at all, the usual reason is a mistake: a mistyped `prefix`,
for which S3, Google Cloud Storage and Azure answer with an empty list, or a disk that is not
mounted on the server. The sync therefore **deletes none of these documents**. It fails with
`file_source_empty`, and they stay searchable.

- **If the files should be there,** correct the scope or mount the disk. The next sync goes on.
- **If you deleted them on purpose,** put any file in the folder or under the prefix, even an
  empty one or one that fyrr does not read, and sync again. This also applies when you delete
  the last file. To stop using the source,
  [purge it](../blocked-sources.md#retiring-and-purging-sources).

fyrr cannot notice a mistyped scope that names another folder with something in it, even if
that is only a subfolder: the documents of the old one are deleted. A source that never held
a document may be empty.

With `permissions = "sync"`, a permissions run over an empty folder takes its documents from
every reader until the files are back and the next permissions run is committed.

## When a connector fails

A sync reports `provider_failure`, and names the connector's own code on stderr:

```text
error: source drive: content: provider_failure: google_drive_file_changed
```

A dry run says `the provider failed: google_drive_file_changed`, and the log of
`fyrr writer serve` adds [`cause=google_drive_file_changed`](../operations.md#codes-of-a-failed-worker).
The connector's page explains the common codes.

fyrr shows only the codes that it knows from the bundled connectors. Any other message could
contain private data, so you see `provider_failure` alone. `fyrr config check` finds unknown
keys and wrong types, but not every mistake in `settings` and `scope`.

To see the reason when there is no code, run the connector without fyrr:

1. Install the extra `testkit` next to the one of the connector. The `fyrr` image does not
   have it, so use a [virtual environment](../deployment.md#install-the-connectors) instead.
2. Save this as `why.py`. Put in the `id` of your source and the kind that failed:
   `content`, `reconcile`, `permissions` or `members`.

   ```python
   import tomllib

   from fyrr_connectors import testkit

   with open("fyrr.toml", "rb") as file:
       sources = tomllib.load(file)["sources"]
   source = next(s for s in sources if s["id"] == "asana-ops")
   testkit.run_sync(
       source["type"],
       "content",
       permissions=source.get("permissions", "sync"),
       settings=source.get("settings"),
       scope=source.get("scope"),
   )
   ```

3. Run it with the Python that has the connector, in the writer's environment:
   `"$VIRTUAL_ENV/bin/python" why.py`.

The last line of the output names the reason. The script writes nothing to fyrr. It reads the source from the beginning, so on a
large one it takes long and uses up requests.

No output means that the read worked. The script knows neither where the last sync stopped
nor what is indexed, so it cannot show a failure that depends on them.

## HTML files (needs v0.3.0)

To find a passage in an HTML file, look for the heading in the result. Each heading
(`h1` through `h6`) starts a section. Long sections repeat the heading on each record.
A short excerpt can start past it. Ask for `output: "content"` or
[fetch the document](../mcp-tools.md#fetch) to see it.

[Local files](local-files.md#html-files-needs-v030), Azure Blob Storage, Box, Dropbox,
Google Cloud Storage, Nextcloud, OneDrive, S3, SharePoint and SMB read UTF-8 `.html`
and `.htm` files without the `documents` extra. They leave out tags, comments, `<title>`,
scripts, styles, `noscript`, hidden elements, navigation and footers. They do not load
linked resources.

- A file with no text left counts as **without text**. A commit removes its old text.
- An invalid UTF-8 file, an unclosed script or a file over the size limit goes into
  [quarantine](../architecture.md#terms). Both the file and its text, including repeated
  headings, must fit `writer.document_max_bytes`. A file can have at most 10,000
  sections including continuation records. Files over that limit go into quarantine.
- A refusal or failed read keeps the last good version in the index. With
  `permissions = "sync"`, the next [permissions run and commit](access.md#what-readers-see-when-something-changes)
  block access until the connector can confirm the file again. If a remote source
  has no readable files, the sync fails with `no_readable_items` and deletes nothing.

The remote connectors download matching HTML files in scope on the first content sync
after the upgrade. These files count toward the source limit of 100,000 documents.
Each new record can cost an embedding. The configured readers still apply. With
`permissions = "sync"`, sync permissions and commit after publishing the content.

## Subtitles (needs v0.3.0)

Azure Blob Storage, Box, Dropbox, Google Cloud Storage, Nextcloud, OneDrive, S3, SharePoint
and SMB read `.vtt` and `.srt` files as [local files](local-files.md#subtitles-needs-v030)
do: in parts of about half a minute that start with their time, such as `[0:12:34]`. The
first part starts with the file name.

The first content sync after the upgrade adds the subtitle files that are already in the
folder. They are read by default, like `.txt` files. With `permissions = "sync"`, run a
permissions sync and commit as well before anyone can find them. They count towards the
limit of 100,000 documents of a source.

A subtitle file that is not UTF-8 or cannot be read as subtitles goes into
[quarantine](../architecture.md#terms). If a source has no other file that fyrr can read,
the sync fails with `no_readable_items` and deletes nothing. Save the file as UTF-8 or
move it out of the folder.

## PDF and Office files

Azure Blob Storage, Box, Dropbox, Google Cloud Storage, Nextcloud, OneDrive, S3,
SharePoint and SMB can also read PDF, DOCX, XLSX and PPTX files when you turn them on.
[Local files](local-files.md) and [Google Drive](google-drive.md) have their own
settings for PDF and Office files.

1. Install the extra `documents` next to the one of the connector:

   ```sh
   (cd connectors && uv sync --locked --extra s3 --extra documents)
   ```

2. Turn it on in the source's scope:

   ```toml
   [sources.scope]               # for SharePoint: [sources.scope.library]
   include_documents = true
   ```

**Find the passage (needs v0.3.0).** Each PDF page with text starts a record
with its page number, such as `[Page 3]`. Blank pages still count. Word headings
start new sections. Text before the first heading stays together, including tables.
A long page or section repeats its page number or heading on each continuation
record. A short search excerpt can start past the label. Ask for `output: "content"`
or [fetch the document](../mcp-tools.md#fetch) to see it.

**After the upgrade**, [local files](local-files.md#pdf-and-office-files) and
[Google Drive](google-drive.md#documents) keep the old layout until the file gets
a new revision. The other file connectors already read files from a 0.2 index
again once to start tracking their versions. That download also picks up the new
layout. With synchronized access, sync permissions after the content commit.
Files already tracked by version need no extra download. Even `--full` leaves
unchanged local and version-tracked files without labels until the next edit.
The first commit with labels writes new record IDs and updates the access
policy for the same readers.
Each new record can cost an embedding if the namespace uses vectors.

What to expect:

- A PDF needs a text layer. fyrr does no OCR, and refuses encrypted files.
- From a Word file it reads the body and its tables, not comments, headers or
  deleted text.
- A file without any text is not indexed. If it was before, it is removed.
- A damaged file, or one that takes the parser over 20 seconds, goes into quarantine.
- Both the file and its text, including repeated labels, must fit `writer.document_max_bytes`.
- The parser runs in a process of its own, without the connector's credentials. On
  Linux it gets 768 MiB of memory and 15 seconds of processor time. If it cannot
  start, the run fails and the next one tries again.

## Python versions

Connectors run in Python 3.11 or newer. This release was tested with 3.11 to 3.14.

The `fyrr` binary itself contains no Python and no connector. It starts the Python of
the environment that `VIRTUAL_ENV` names, or the `python3` next to `fyrr` or on
`PATH`. Install the `fyrr-connectors` wheel of the same release there, not the package
from PyPI. `fyrr writer providers` lists what it finds.
