# Changelog

All notable changes to fyrr are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). The binaries follow
[Semantic Versioning](https://semver.org/); published contracts carry their
own `major.minor` versions (see [CONTRIBUTING.md](CONTRIBUTING.md)).

## [Unreleased]

### Upgrading

- Upgrading from 0.2.x to v0.3.0 reads and embeds every [Microsoft Teams](docs/connectors/teams.md) source again once. Each thread becomes one document. With fixed readers, one source can now read all standard channels of a team.
- **Before upgrading to v0.3.0**, raise or remove [`retention_days`](docs/configuration.md#how-retention_days-works) on all writers to keep older documents. The first complete listing and commit after the upgrade remove documents older than the limit from search, even if they have not changed.

### Breaking

- [Hide a document](docs/cli.md#hide-one-document) from every reader within 60 seconds of publication (needs v0.3.0). Upgrade all readers and writers first. While any document is hidden, readers and writers of 0.2.1 refuse policy 7.0 for the whole namespace.

- Omitting `[embedding]` now creates a keyword-only namespace by default (needs v0.3.0). In 0.2 it created a vector namespace. If your connector or HTTP client supplies vectors, [add an explicit table before creating a new namespace](docs/upgrades.md#namespace-formats). Existing 0.2 vector namespaces keep working unchanged.

### Added

- [Give an agent the findings of a repository](docs/cli.md#give-an-agent-the-findings-of-a-repository) with `fyrr mcp` after `fyrr init`. Claude Code starts with the newest ones. Codex starts with their number and the tools that open them. fyrr checks a finding again each time the agent opens it (needs v0.3.0).
- [Continue in another client](docs/cli.md#continue-after-another-client-ends) after the first one dies. `fyrr mcp` passes on the last confirmed check, the goal and the open question for 24 hours, also between linked worktrees (needs v0.3.0).
- Run [`fyrr init`](docs/cli.md#fyrr-init) once per new Git repository to [save, recall, correct and withdraw private findings](docs/cli.md#private-findings-in-git) with the full development build. Linked worktrees under your account share findings for 24 hours. A finding can [cite one function](docs/cli.md#cite-one-declaration) and stay readable while the rest of the file changes. Sending a finding still requires a custom runner on both builds (needs v0.3.0).
- [`fyrr init`](docs/cli.md#connect-claude-code-and-codex) finds Claude Code and Codex and connects them with their own commands after one confirmation or with `--yes`. The Codex entry applies to all repositories (needs v0.3.0).
- [`fyrr init --remove`](docs/cli.md#remove-fyrr) disconnects Claude Code and Codex and deletes the private data of the repository, each after its own question (needs v0.3.0).
- [Compare alternatives](docs/alternatives.md) covers permissions, hosting, prices and a side-by-side trial.
- [HTTP reader auditing](docs/configuration.md#http-audit-log) optionally records returned document IDs. Look up people and API keys with `writer audit` (needs v0.3.0).
- [API keys](docs/http-users.md#api-keys) can expire at a set time and read only selected sources (needs v0.3.0).
- [Open WebUI](docs/team-chat.md) adds browser chat to the team server with a shared key or each person's Keycloak login.
- The [Slack bot example](examples/slack-bot/README.md) searches with each person’s own token and replies privately.
- [MCP `list_filters`](docs/mcp-tools.md#source-freshness-needs-v030) with `include_sources` shows when fyrr last read each source you can search and when it published the index (needs v0.3.0).
- The reader accepts [MCP `2026-07-28`](docs/mcp-tools.md#transport) over HTTP and stdio without a handshake (needs v0.3.0).
- [Test your own questions](docs/team-server.md#test-your-own-questions) on the team server to check search rankings and verify that a second person cannot find or fetch a restricted page.
- A source can [mask or skip document text](docs/configuration.md#mask-text-before-indexing-needs-v030) through HTTPS before indexing or embedding it (needs v0.3.0).
- The writer can index local files on Apple silicon Macs. See [worker limits on macOS](docs/security.md#worker-limits-on-apple-silicon-needs-v030) (needs v0.3.0).
- The [offline setup](docs/network.md#run-offline) indexes and searches local notes with preloaded images and a model file.
- The [context matrix](examples/software-factory/parity/MATRIX.md) separates installed tasks by client from compiler checks and example replays on both builds. All eight installed tasks remain untested.
- The [payment ticket example](docs/software-factory.md#what-the-examples-verify) uses a checkout, a Python runner and synthetic workers to replay recovery and review (needs v0.3.0).
- [`fyrr context read`](docs/cli.md#read-the-evidence) opens a cited record or pages through a source URI with fresh permission checks (needs v0.3.0).
- [`file_uri`](docs/cli.md#read-one-file-in-parts) lets `fyrr context read` return several sections of one file per page, each with its record ID and revision (needs v0.3.0).
- [`read_all`](docs/cli.md#find-a-declaration-in-one-indexed-github-file) lets `fyrr context read` find a declaration in a GitHub file longer than one reader page (needs v0.3.0).
- [`fyrr context`](docs/cli.md#fyrr-context) gives a worker up to 8 KiB of cited evidence from a shared reader (needs v0.3.0).
- [`fyrr search`](docs/cli.md#fyrr-search), in short `fyrr s`, searches from the command line. Without a query it [searches as you type](docs/cli.md#search-as-you-type) and shows the time of each search (needs v0.3.0).
- [HTTP upserts with sections](docs/http-write.md#sections-needs-v030) let you search individual passages, restrict their readers and fetch them as one document (needs v0.3.0).
- Administrators with `write` and `admin` and no `sources` restriction can write [sectioned HTTP documents](docs/http-write.md#sections-needs-v030) over 1 MiB with a pre-issued idempotency key and an existing schema. The writer refuses the whole batch if a document in it changed since key issuance (needs v0.3.0).
- [HTTP upserts](docs/http-write.md#document-metadata-needs-v030) can supply a source URI, source type, author, project and update time for lookup and filtering (needs v0.3.0).
- [Search connector and HTTP documents together](docs/tuning.md#namespacewrite_api) in one namespace, with separate access rules for each source (needs v0.3.0).
- [Private notes](docs/configuration.md#private-notes) let you save, replace and remove text over opt-in writer MCP or from a local file with `fyrr writer note` (needs v0.3.0).
- [`writer mcp`](docs/cli.md#writer-diagnostics) lets a trusted MCP client check configuration, inspect source failures and test credentials over stdio. Access explanations require `--allow-explain` (needs v0.3.0).
- [`writer explain`](docs/cli.md#explain-access) shows why a person cannot see a document and what to check next on the writer host (needs v0.3.0).
- `writer sync` and `writer status --sources` identify [scans over 100,000 documents or 10,000 requests](docs/connectors/README.md#what-every-connector-does) and explain how to split the source (needs v0.3.0).
- [`writer sync --dry-run`](docs/connectors/README.md#add-a-source) ends on a terminal with how many documents and how much text it read, an upper price for paid embedding services (including model checks), and a warning when a source exceeds its share of the spending limit (needs v0.3.0).
- [Microsoft Entra ID and Okta sign-in](docs/identity.md#sign-in-with-microsoft-entra-id-or-okta) can match access tokens to SCIM users by immutable ID (needs v0.3.0).
- [Account links](docs/identity.md#link-source-accounts-to-people) connect source accounts to Keycloak, SCIM or snapshot users from a JSON file. `writer unlinked-accounts` lists accounts still missing a match (needs v0.3.0).
- [SCIM provisioning](docs/identity.md#scim) accepts the documented Microsoft Entra ID and Okta requests, including changes without `If-Match` (needs v0.3.0).
- One HTTP reader can serve [Claude and ChatGPT](docs/connect.md#chatgpt) on `/mcp` and `/mcp/chatgpt` with shared permissions and limits (needs v0.3.0).
- HTTP readers can show a public [setup page](docs/connect.md#the-team-setup-page) with the server address, Claude connector links and instructions for each assistant (needs v0.3.0).
- The [team server](docs/team-login.md) can import a Keycloak realm for Google Workspace, Microsoft Entra ID or [LDAP and Active Directory](docs/team-login.md#ldap-or-active-directory) sign-in.
- [S3](docs/connectors/s3.md#renew-the-content-credentials) can renew temporary keys during a scan with AWS STS AssumeRole. `writer status` explains refused or invalid credentials (needs v0.3.0).
- [Azure Blob Storage](docs/connectors/azure-blob.md#renew-the-content-token) can renew its content token during a scan with a Microsoft Entra app (needs v0.3.0).
- [Azure DevOps](docs/connectors/azure-devops.md#renew-the-content-token) can renew its content token during a scan with a Microsoft Entra service principal (needs v0.3.0).
- `writer status` distinguishes a [Miro content token](docs/connectors/miro.md#if-the-content-token-fails) that Miro refused from a malformed token and explains how to replace it (needs v0.3.0).
- [Airtable](docs/connectors/airtable.md) can read a whole base and pick up new tables and fields on the next sync (needs v0.3.0).
- [Salesforce](docs/connectors/salesforce.md#renew-the-content-token) can renew its content token during a scan with OAuth client credentials (needs v0.3.0).
- [ServiceNow](docs/connectors/servicenow.md#renew-the-content-token) can renew its content token during a scan with OAuth client credentials (needs v0.3.0).
- [Zoom](docs/connectors/zoom.md#renew-the-content-token) can renew its content token during a scan with a Server-to-Server OAuth app (needs v0.3.0).
- [Dropbox](docs/connectors/dropbox.md#renew-the-content-token) can renew its content token during a scan with an offline refresh token (needs v0.3.0).
- [Dropbox](docs/connectors/dropbox.md#scope) can index a folder tree or the whole token root with `include_subfolders = true` (needs v0.3.0).
- [OneDrive team drives](docs/connectors/onedrive.md#team-drives-needs-v030) follow an Entra group. Only the drive owner can search each copy (needs v0.3.0).
- [OneDrive](docs/connectors/onedrive.md#read-a-tree-needs-v030) and [SharePoint](docs/connectors/sharepoint.md#add-a-library-folder) can index a folder tree or a whole drive or library with `include_subfolders = true` (needs v0.3.0).
- [Box](docs/connectors/box.md#renew-the-content-token) can renew its content token during a scan with a Client Credentials Grant app (needs v0.3.0).
- [Box](docs/connectors/box.md#scope) can index a folder tree or the whole account with `include_subfolders = true` (needs v0.3.0).
- [Nextcloud](docs/connectors/nextcloud.md#read-a-tree-needs-v030) can index a tree starting at a folder or the account's files root with `include_subfolders = true` (needs v0.3.0).
- [SMB](docs/connectors/smb.md#read-a-tree-needs-v030) can index a folder tree or a whole share with `include_subfolders = true` (needs v0.3.0).
- [Google Drive](docs/connectors/google-drive.md) sources with fixed readers can index files and folders shared with a service account without domain-wide delegation (needs v0.3.0).
- [Google Drive](docs/connectors/google-drive.md#csv-and-plain-text-needs-v030) can index UTF-8 CSV and plain text uploads. Add `csv` and `txt` to `extensions` and run a full sync once to include existing files (needs v0.3.0).
- [Gmail](docs/connectors/gmail.md), [Google Calendar](docs/connectors/google-calendar.md), [Google Chat](docs/connectors/google-chat.md) and [GCS](docs/connectors/gcs.md) can renew content access tokens during a scan with a service account (needs v0.3.0).
- [Microsoft 365 sources](docs/connectors/README.md#microsoft-365-app-registration-needs-v030) with fixed readers can renew Graph tokens during a scan using an app registration, except for OneNote.
- [Outlook](docs/connectors/outlook.md#search-attachments-needs-v030) can search text in attachments with the message’s permissions when you set `include_attachments = true` (needs v0.3.0).
- [Outlook](docs/connectors/outlook.md#team-mailboxes-needs-v030) can index an Entra group with one app. Only the mailbox owner can search each copy (needs v0.3.0).
- [Outlook Calendar](docs/connectors/outlook-calendar.md#team-calendars-needs-v030) can read the default calendars of an Entra group. Each owner finds only their own copy of a meeting (needs v0.3.0).
- [Gmail](docs/connectors/gmail.md#team-mailboxes-needs-v030) can index one Workspace group with a single service account. Only each mailbox owner can search their copy (needs v0.3.0).
- [Gmail](docs/connectors/gmail.md#search-attachments-needs-v030) can search attachment text with the message’s permissions when you set `include_attachments = true` (needs v0.3.0).
- The [JSON Lines connector](docs/connectors/jsonl.md) imports exported documents from one file with fixed readers and links hits to the original pages.
- Teams [moving from Onyx](docs/move-from-onyx.md) can export one public or private connector at a time with the login saved in Onyx.
- [IMAP](docs/connectors/imap.md#search-attachments-needs-v030) can search text in attachments with the message’s permissions when you set `include_attachments = true` (needs v0.3.0).
- [Google Calendar](docs/connectors/google-calendar.md#team-calendars-needs-v030) can sync the primary calendars of a Workspace group. Each member can search only their own copy of an event (needs v0.3.0).
- [Google Calendar](docs/connectors/google-calendar.md#documents) results open the event and show how it repeats. [Outlook Calendar](docs/connectors/outlook-calendar.md#documents) shows the location and marks all-day events. The first content sync after upgrading to v0.3.0 republishes every event once. With `permissions = "sync"`, run `fyrr writer sync && fyrr writer commit` to publish the events and their rights together.
- The [web connector](docs/connectors/web.md#follow-a-sitemap) can find new pages from a sitemap and respects `robots.txt` for both sitemaps and explicit paths.
- [GitLab issues and merge requests](docs/connectors/gitlab.md#issues-and-merge-requests) can include searchable comments and replies with links back to GitLab when you set `comments = true`.
- [Slack](docs/connectors/slack.md#attachments-needs-v030) can search attached files with the readers of each channel where they are shared.
- One [BookStack](docs/connectors/bookstack.md#choose-books-needs-v030) source can follow all visible books or select books by slug, with optional exclusions (needs v0.3.0).
- One [YouTrack](docs/connectors/youtrack.md#choose-projects-needs-v030) source can read selected projects or pick up new projects automatically (needs v0.3.0).
- [Asana](docs/connectors/asana.md#select-workspace-projects-needs-v030) can follow new workspace projects from one source and index each shared task once (needs v0.3.0).
- [Jira Cloud](docs/connectors/jira.md#attachments-needs-v030) can search attached files with the issue's readers and omit files mentioned only in restricted comments.
- [ClickUp](docs/connectors/clickup.md#choose-spaces-needs-v030) can read all public, active Spaces in a Workspace or a list of Space IDs, with optional exclusions (needs v0.3.0).
- One [Guru](docs/connectors/guru.md#multiple-collections-needs-v030) source can follow new collections or read a list of collection IDs (needs v0.3.0).
- [Confluence Data Center](docs/connectors/confluence-dc.md#choose-spaces-needs-v030) can follow all current global spaces or a list of space keys, with optional exclusions (needs v0.3.0).
- [Confluence Cloud](docs/connectors/confluence.md#attachments-needs-v030) can index attached files with their page's readers and report why it skipped a file.
- [Confluence Cloud](docs/connectors/confluence.md#footer-comments-needs-v030) can index footer comments and replies with their page.
- Find [Python definitions](examples/software-factory/code_index/README.md) in selected GitHub `.pyw` and Jupyter `.ipynb` files with the optional `code` extra (needs v0.3.0). Notebook cells with syntax errors or magics leave exact single-line definitions in other cells available. Multiline, escaped or split definitions stay text and make extraction `partial`.
- Find [YAML keys, workflow jobs, Kubernetes resources, Markdown headings and embedded SQL tables](examples/software-factory/code_index/README.md) in selected GitHub files with the optional `code` extra (needs v0.3.0).
- Find [definitions in GitHub files](examples/software-factory/code_index/README.md) in Vue, Svelte, Astro, SQL, Terraform, HCL, Makefiles and Dockerfiles with the optional `code` extra (needs v0.3.0).
- Find [GitHub code definitions](examples/software-factory/code_index/README.md) in C, C++, Scala, Swift, Ruby and Lua with the optional `code` extra (needs v0.3.0).
- Search [GitHub commit history](docs/connectors/github.md#commit-history-needs-v030) by 12-character SHA, message or changed path, including removed and renamed files (needs v0.3.0). For a full 40-character SHA, use `max_token_length >= 41` or fetch by commit permalink.
- The [GitHub connector](docs/connectors/github.md#choose-repositories-needs-v030) can follow names, patterns or a whole installation with exclusions and use each repository’s default branch.
- Search [GitHub](docs/connectors/github.md#documents) and [GitLab](docs/connectors/gitlab.md#documents) files by path. The first content sync after upgrade downloads and publishes each repository file once more. With GitLab `permissions = "sync"`, sync content before permissions to restore access.
- [GitLab repository files](docs/connectors/gitlab.md#repository-files-needs-v030) can be searched by heading, with source code available on request.
- One [GitBook source](docs/connectors/gitbook.md#read-an-organization-needs-v030) can follow an organization and skip spaces whose revision has not changed (needs v0.3.0).
- [GitLab groups](docs/connectors/gitlab.md#a-whole-group-needs-v030) keep syncing when one project is unreadable. `writer sync` and `writer status` count unread projects and team mailboxes by reason (needs v0.3.0).
- The [GitLab connector](docs/connectors/gitlab.md) can follow a group and its subgroups, with separate readers for each project.
- [Self-managed GitLab](docs/connectors/gitlab.md#match-by-company-e-mail-needs-v030) can link members by confirmed company e-mail when you set `corporate_domains` and use an administrator token (needs v0.3.0).
- [`fyrr writer connect onedrive`](docs/connectors/onedrive.md#browser-sign-in) signs in through a browser, stores the token encrypted and prints a source for the folder and readers you choose (needs v0.3.0).
- [SharePoint](docs/connectors/sharepoint.md#read-multiple-sites-needs-v030) sources with `sites` can use `writer check` to count sites skipped for lack of a public group (needs v0.3.0).
- [Check a source](docs/cli.md#check-a-source) with `fyrr writer check SOURCE` before syncing Slack, GitHub, Notion or Linear (needs v0.3.0).
- Select [Notion pages](docs/connectors/notion.md#setup) by link and [Linear teams](docs/connectors/linear.md#setup) by key (needs v0.3.0).
- Follow [public Linear teams](docs/connectors/linear.md#follow-a-workspace-needs-v030) with `team_ids = ["*"]` and skip teams by key or UUID with `exclude` (needs v0.3.0).
- Search the 30 newest comments and replies on each [Linear issue](docs/connectors/linear.md#documents) and follow a result to the comment (needs v0.3.0).
- [Claude Code and Codex](docs/connect.md#look-up-earlier-decisions) can look up earlier decisions with sources and dates. [Spec Kit](docs/software-factory.md#look-up-decisions-with-spec-kit) runs the same lookup before specifications and plans.
- The [sizing guide](docs/sizing.md) covers source limits, revoked access, first import time, memory, disk and monthly costs for a company of 150 people.
- Search [Granola](docs/connectors/granola.md) meeting summaries and transcripts with fixed readers and open the original note (needs v0.3.0).
- [Private MediaWiki](docs/connectors/mediawiki.md#private-wikis-needs-v030) pages and namespaces can be indexed with a bot password for fixed readers (needs v0.3.0).
- One [Discord](docs/connectors/discord.md#select-channels-needs-v030) source can select multiple channels and index forum posts and public threads (needs v0.3.0).
- [Mattermost](docs/connectors/mattermost.md) indexes threads and conversations in public and explicitly named private channels with fixed readers (needs v0.3.0).
- [Paperless-ngx](docs/connectors/paperless-ngx.md) makes scanned documents searchable by their latest OCR text, correspondent, type, tags and date with fixed readers (needs v0.3.0).
- [Gitea](docs/connectors/gitea.md) and [Forgejo](docs/connectors/forgejo.md) index issues, pull requests, comments, reviews and repository files with fixed readers (needs v0.3.0).
- [Shortcut](docs/connectors/shortcut.md) makes the stories and epics of a workspace searchable with their comments through the beta of REST API v4, for fixed readers and with a read-only token (needs v0.3.0).
- Search [your own documents and assignments](docs/mcp-tools.md#find-your-own-documents-needs-v030) with `me` using linked accounts (needs v0.3.0).
- [Filter issues](docs/mcp-tools.md#shared-connector-attributes-needs-v030) by assignee, priority or type and discover the values you can read with `list_filters` (needs v0.3.0).
- Search hits and fetched records link to the [exact Slack message](docs/connectors/slack.md), including replies, in HTTP and structured or compact MCP (needs v0.3.0).
- Search hits and fetched records link directly to the [Jira comment](docs/connectors/jira.md#documents) you can read (needs v0.3.0).
- Search hits and fetched records open the exact [GitHub issue comment, pull request comment or submitted review](docs/connectors/github.md#documents), including inline comments (needs v0.3.0).
- HTTP search can show the [matching field and spelling](docs/http-search.md#matching-field) with `fields.snippet`, including fuzzy matches and array positions (needs v0.3.0).
- HTTP search can match [whole code identifiers](docs/http-search.md#one-code-identifier) with exact case using `query_match: "identifier"` (needs v0.3.0).
- HTTP and MCP search list [every line that uses a code name](docs/http-search.md#every-use-of-a-name) in all repositories you can read, and say when lines are left out (needs v0.3.0).
- [Search hits](docs/mcp-tools.md) show `excerpt.head_only` when no query word matches and the record continues beyond the opening passage, so assistants know to call `fetch` (needs v0.3.0).
- One [Slack source](docs/connectors/slack.md) can read 300 channels. `writer status --sources` shows how many still need their first read.
- [File connectors](docs/connectors/README.md#html-files-needs-v030) read HTML as text split at headings, without tags, scripts or styles. The upgrade alone keeps the text of already indexed local files (needs v0.3.0).
- [File connectors](docs/connectors/README.md#pdf-and-office-files) show the PDF page number or Word heading in newly indexed records (needs v0.3.0).
- [Local files](docs/connectors/local-files.md#subtitles-needs-v030) sources read `.vtt` and `.srt` subtitles in parts of about half a minute, and a result says the time (needs v0.3.0). The first content sync after the upgrade publishes the subtitle files already in the index once more; UTF-8 files that are not valid subtitles were searchable as plain text and now go to quarantine. With `permissions = "sync"`, run a permissions sync and commit as well.
- Azure Blob Storage, Box, Dropbox, Google Cloud Storage, Nextcloud, OneDrive, S3, SharePoint and SMB read [`.vtt` and `.srt` subtitles](docs/connectors/README.md#subtitles-needs-v030) too (needs v0.3.0). The first content sync after the upgrade adds those that are already in the folder; files that cannot be read as subtitles go to quarantine, and a source without any other readable file then fails with `no_readable_items` and deletes nothing. The files count towards the limit of 100,000 documents of a source. With `permissions = "sync"`, run a permissions sync and commit as well.
- Release downloads include both HTTP clients and the connector SDK with SHA-256 checksums. See [client and SDK versions](docs/upgrades.md#client-and-sdk-versions).
- Release downloads include MCP Registry and Docker MCP Catalog entries for [searching one local folder](docs/cli.md#fyrr-mcp) with Docker (needs v0.3.0).
- [Uptime checkers](docs/operations.md#check-source-reads-with-an-uptime-checker) can use `GET /healthz` on the writer metrics listener to detect stalled source reads (needs v0.3.0).
- The [reader metrics](docs/operations.md#how-often-do-searches-find-nothing) count tool calls by outcome, including searches that return no hits.
- [`uvx fyrr mcp FOLDER`](docs/deployment.md#run-a-folder-with-uvx) runs without Docker on Apple silicon with macOS 12.0 or newer and on Linux x86-64 and aarch64, including WSL2 (needs v0.3.0).
- [`fyrr mcp FOLDER`](docs/cli.md#fyrr-mcp) serves a private folder over stdio with offline keyword search and follows changes (needs v0.3.0).
- [Versioned deletes](docs/http-write.md#versioned-deletes-needs-v030) can keep older conditional upserts from bringing back deleted documents during a configurable retention period (needs v0.3.0).
- Writers can sync and publish text for keyword search without an embedding service. Omit `[embedding]` when you create the namespace (needs v0.3.0).
- [Compare keyword and hybrid search](docs/local-cache.md#when-to-add-a-model) on Czech notes with a repeatable local benchmark (needs v0.3.0).
- Readers can serve keyword-only namespaces (manifest 7.0, policy 6.0) without an embedding service. Namespaces with vectors keep their existing formats.

### Changed

- The [team server example](docs/team-login.md#google-and-microsoft) keeps a sign-in for 10 hours, also after a pause. Before, 30 minutes without use ended it. An existing realm keeps its own values (needs v0.3.0).
- The reader now defaults `LANCE_FLAT_SEARCH_PERCENT_THRESHOLD` to `2` (was `5`) unless set by the operator (`5` or Lance's `10` restores higher flat-scan cutoffs for contiguous masks), prewarms the full-text index into Lance's index cache when reserved headroom fits, and runs direct BM25 search across multi-partition, multi-segment, filtered and `query_match = "all"` queries with speculative WAND score floors starting at 3 terms.
- [Local files](docs/connectors/local-files.md#documents) with `metadata = true` are searchable by file name. The first sync after the upgrade republishes only files whose text gains the name.
- [S3](docs/connectors/s3.md) and [Nextcloud](docs/connectors/nextcloud.md) skip unchanged indexed files during content sync. The first run after the update reads every file again to record its version. With `permissions = "sync"`, updated files are hidden from the first content commit until the next successful permissions sync. Permission checks still download files as each reader.
- [Google Cloud Storage](docs/connectors/gcs.md), [Azure Blob Storage](docs/connectors/azure-blob.md) and [SMB](docs/connectors/smb.md) skip unchanged indexed files during content sync. The first run after upgrade reads every file once more. With `permissions = "sync"`, run permissions sync after the content commit to restore access.
- [Box](docs/connectors/box.md), [Dropbox](docs/connectors/dropbox.md), [OneDrive](docs/connectors/onedrive.md) and [SharePoint libraries](docs/connectors/sharepoint.md) skip unchanged indexed files during content sync. The first run after upgrade reads every file once more. With `permissions = "sync"`, run permissions sync after the content commit to restore access.
- [SCIM changes](docs/identity.md#scim) wait for a busy namespace within their 30-second deadline (needs v0.3.0).
- Large [HTTP upserts](docs/http-write.md) can finish sooner when new document IDs sort outside the ranges of older index segments (needs v0.3.0).
- HTTP readers now allow 120 requests per minute per user or key and 1,200 per reader by default. [Group limits](docs/reader-writer.md#request-limits) apply only when configured. The log names the limit behind a `429`.
- `reader search` lists hits on a terminal and keeps JSON for pipes and `--json`. Set `RUST_LOG=debug` to see `authorization_cache` counts.
- The examples, Helm chart and `fyrr mcp FOLDER` enable [search without accents](docs/tuning.md#the-analyzer-of-the-text) for new namespaces. Existing namespaces keep their setting. If you copy a new example over an old configuration, `writer status` warns when `namespace.analyzer.ascii_folding` differs.
- The examples, Helm chart and `fyrr mcp FOLDER` set `max_token_length = 128` so new indexes can find full commit hashes and other long identifiers. Existing namespaces and folder indexes keep their original limit. The default stays at 40 bytes.
- [Jira](docs/connectors/jira.md#permissions) with `permissions = "sync"` skips team-managed, service and publicly browsable projects. Each run and `writer status` show counts by reason (needs v0.3.0).
- [`writer status --sources`](docs/cli.md#status) shows when each source failed, why and when the writer will retry it (needs v0.3.0).
- `writer status` shows a table on terminals and keeps JSON for pipes and `--json`. Use `--sources` for content read times, published document counts, skipped entries and unlinked account counts.
- [`writer sync`](docs/cli.md#sync-sources) summarizes each source on a terminal and keeps JSON for pipes and `--json`. Only a complete listing gives a total.
- `writer sync` and `writer status --sources` count files without text, including scanned PDFs that need OCR.
- `writer sync` reports how many changes it quarantined for each reason on the terminal and in JSON.
- `writer sync` and `reader search` suggest fixes for first-run errors, and `writer sync` names a local source whose file patterns match nothing.
- The documentation says [which `dense_weight` to choose](docs/tuning.md#which-weight-to-choose) for questions in one language or in several.
- `writer sync` distinguishes missing folders from denied access and suggests fixes for authentication, permission and rate-limit failures. Install the matching `fyrr-connectors` wheel with the writer.

### Fixed

- The first [strong read](docs/http-search.md#consistency) after new content in a source with `permissions = "sync"` no longer fails with `authorization_unavailable` when nobody's rights changed (needs v0.3.0).
- Connectors can sync documents with creation or modification times on Linux without `tzdata` (needs v0.3.0).
- [ChatGPT connectors](docs/mcp-tools.md#chatgpt-connectors) can read matches beyond the first 64 KiB of a document (needs v0.3.0).
- [Search as you type](docs/cli.md#search-as-you-type) keeps telemetry off the terminal, including after Esc. Redirect stderr to collect it (needs v0.3.0).
- A [text the embedding service refuses](docs/architecture.md#when-a-model-refuses-a-text-needs-v030) is tried in smaller pieces. If it still fails, the writer quarantines the document and syncs the rest.
- The documentation says that temporary files can outlast `writer.purge_window`.
- The `search` tool description and the API schema say that `order: "updated_at"`
  with a query sorts only the `limit` most relevant hits.
- Local storage works in a directory whose path holds an accent or one of
  `%#~*?[]{}`. `writer namespace create` failed there with
  `conditional_put_unsupported`.
- [IMAP](docs/connectors/imap.md#documents) quarantines messages with more than 16 MIME levels, counting the message itself as level 1.
- [IMAP](docs/connectors/imap.md#documents) quarantines messages with more than 4,096 MIME parts, including the message itself.
- [IMAP](docs/connectors/imap.md#documents) quarantines messages with oversized MIME headers or subjects and continues scanning the mailbox.
- [Gmail](docs/connectors/gmail.md#large-labels-needs-v030) can import more than 9,899 messages across content syncs and skips unchanged message bodies (needs v0.3.0).
- [IMAP](docs/connectors/imap.md#documents) and [Gmail](docs/connectors/gmail.md#documents) now index the HTML text when the plain text is blank. Together with [Outlook](docs/connectors/outlook.md#documents), they index sender and recipient names and addresses (except `Bcc`) and the sent date. Results use the time of receipt. After upgrading to v0.3.0, the next content sync republishes affected messages once and embeds them again in vector namespaces.
- Web and OneNote quarantine unreadable pages, sync the rest and retry those pages on the next run (needs v0.3.0).
- [OneNote](docs/connectors/onenote.md#limits) indexes pages without a title or modification time and quarantines pages without a section instead of stopping the scan (needs v0.3.0).
- SharePoint indexes published pages without a title or modification time and quarantines pages with missing site or publication data, links or incomplete text web parts (needs v0.3.0).
- [Teams](docs/connectors/teams.md#incomplete-messages-needs-v030) indexes messages without a subject, text or author, quarantines threads without a link or with a message that may be deleted or blocked by a policy, and leaves out channels of an unknown type instead of stopping the scan (needs v0.3.0).
- [Outlook](docs/connectors/outlook.md#incomplete-messages-needs-v030) indexes messages without a text by their subject and headers, quarantines messages without a link, version, received date or text format and leaves out messages that may be private, hidden or drafts instead of stopping the scan (needs v0.3.0).
- [Outlook Calendar](docs/connectors/outlook-calendar.md#incomplete-events-needs-v030) indexes events without a subject, body or location, quarantines events without a link, version or times and leaves out events that may be private, cancelled or drafts (needs v0.3.0).
- Permissions and members syncs recheck files awaiting a download retry after a full content sync, even when the listed version is unchanged (needs v0.3.0).
- OneDrive and SharePoint quarantine unreadable files, sync the rest and retry failed downloads on the next content sync (needs v0.3.0).
- [Intercom](docs/connectors/intercom.md#documents) keeps scanning when a title, timestamp or pagination link is missing and quarantines articles without a URL. It skips translated articles and removes indexed copies if the default language does not confirm publication and an empty audience list.
- [Miro](docs/connectors/miro.md#documents) keeps scanning when optional timestamps or page counts are missing and quarantines items with missing data or sticky notes with missing content.
- [Dropbox](docs/connectors/dropbox.md#limits) skips unsafe downloads, quarantines unreadable files and retries them on the next content sync (needs v0.3.0).
- Dropbox content sync removes the previous text when a blank or zero-byte file replaces it, even if other files are unreadable (needs v0.3.0).
- [Dropbox](docs/connectors/dropbox.md#synchronized-access) matches mounted folders by `shared_folder_id` and finds shared folders below private parents without granting access to the parents' files (needs v0.3.0).
- S3, Google Cloud Storage, Azure Blob Storage, Nextcloud and SMB quarantine unreadable files and retry them on the next content sync. Unsafe names are never requested, including SMB names with characters U+007F through U+009F (needs v0.3.0).
- [S3](docs/connectors/s3.md#synchronized-access) syncs permissions and members for the rest of the bucket while an archived object awaits restoration (needs v0.3.0).
- [HubSpot](docs/connectors/hubspot.md#read-all-records-of-a-type-needs-v030) reads all records of several selected types in one source and picks up new records on the next run (needs v0.3.0).
- HubSpot, Azure DevOps, Discourse, MediaWiki and ServiceNow quarantine unreadable items and retry them on the next scan (needs v0.3.0).
- [GitHub](docs/connectors/github.md#documents) indexes issues with plain string labels and files whose tree entry omits the size or whose blob reports a null size.
- For repositories selected by numeric ID, the [GitHub connector](docs/connectors/github.md#permissions) clears permissions for removed files and excluded issues and pull requests on the next permissions sync.
- [Jira](docs/connectors/jira.md#documents) rechecks issues missing from the catch-up search and removes those that moved out of scope during the sync.
- [Discord](docs/connectors/discord.md#limits) keeps indexed messages when the bot loses **Read Message History** and Discord returns an empty list.
- The [Slack connector](docs/connectors/slack.md#documents) shows the names of public
  channels in mentions, also of those outside the source. Other channels read `#channel`,
  unless a source with `fixed` rights includes them. Published messages follow within one
  round, which takes about 12 hours and longer in a large workspace. Names no longer put a long message in quarantine.
- If a replacement goes into quarantine, the same commit removes a Jira issue with changed comment restrictions or a Slack conversation or thread missing a published message (needs v0.3.0).
- RSS, Dynamics 365, Coda and Zoom quarantine unreadable items and keep syncing
  the rest. The next run retries them even if they have not changed (needs v0.3.0).
- If a scan fails, `writer sync` keeps the documents already read and
  checked, even when they fill only part of a batch. This applies to
  snapshot connectors such as web, S3 and SMB, to local files, GitHub,
  Google Drive, Notion and Slack. The run still reports the error.
- The Linux downloads of `fyrr` and `fyrr-reader` now target glibc 2.34 for
  Ubuntu 22.04, Debian 12 and Rocky Linux 9.
- A `local-files` folder that is suddenly empty, such as the mount point of an
  unmounted disk, no longer deletes its documents. The sync fails with
  `local_files_root_empty`. If you emptied the folder on purpose,
  [put any file in it](docs/connectors/local-files.md#an-empty-directory).
- [Google Drive](docs/connectors/google-drive.md#limits) continues past an unreadable
  file or a refused Drive and retries it on the next content sync, even without an edit.
- [Google Drive](docs/connectors/google-drive.md#shared-drive-settings-needs-v030) with `sync` applies shared drive membership and organization settings to file and folder shares (needs v0.3.0).
- Google Drive requires HTTP 200 for JSON reads and validates Directory lists and change types.
- Google Drive with `sync` reads the members of a domain or group with more than 16,384 people.
  A directory too large to store fails its members run, not every commit.
- When the namespace holds the directory of another provider, the `409` of a SCIM change
  and the log now say so (`directory_of_another_provider`).
- SCIM `PATCH` returns `400 invalidValue` when asked to remove a user's `active` attribute.
- SCIM filters find users and groups whose name contains `"` or `\`.
- `config check` warns about a `sync` source of public pages when people sign in: its one
  account can be linked to one person only.
- `writer sync` for synchronized readers, `writer commit`, `writer serve` and the write API refuse a changed [`identity.hashing_key`](docs/identity.md#the-two-keys) with `hashing_key_mismatch`. [Upgrade all writers together](docs/upgrades.md#upgrade-step-by-step). The first commit upgrading identity 3.0 to 3.2 cannot detect a key changed at the same time.
- Unknown API keys trigger at most one storage read per second per writer process.
- With two writer services, a write that adds an attribute gets `503 busy` instead of `409 namespace_settings_fixed` when the other service added one first.
- A slow upload no longer holds up complete writes. If a later write to the same document goes ahead, the late upload gets `503 busy` with `Retry-After: 1`.
- A reader whose namespace does not exist reports `namespace_unavailable`
  instead of `storage_unavailable` and says what to do. An HTTP reader that
  waits for the first content names the namespace on stderr. The reader-only
  build names a local storage root that does not exist.
- Over HTTP, MCP clients that share a key or a sign-in can use the same request ID at the same time. The second call used to fail with `invalid_argument`.

### Added

- The [README](README.md) shows a handbook search in Claude Code, local resource use and test coverage by source.
- Run a [team server](docs/team-server.md) on one host with Docker Compose, HTTPS and a key per person.
- [Connect six MCP clients](docs/connect.md) to local notes or an HTTP reader and check that they search.
- One Compose file searches local notes by meaning as soon as the first batch is ready.
  Existing local cache users should change their MCP command from
  `cache reader serve` to `python3 /cache reader serve`.
- An empty folder or a mistyped `prefix` no longer deletes the documents of a source of
  type `azure-blob`, `box`, `dropbox`, `gcs`, `nextcloud`, `onedrive`, `s3`, `smb` or
  `sharepoint` (its library). The sync fails with `file_source_empty`. If you deleted the files
  on purpose, [put any file there](docs/connectors/README.md#an-empty-folder-or-prefix).

## [0.2.1] - 2026-12-24

Upgrade soon if you use `permissions`: this release closes several cases in which
a reader you removed could read a source again. **Upgrade every writer first**
([why](docs/upgrades.md#a-writer-of-020-drops-kept-readers)).

Check these when you upgrade:

- **You deleted the block of a `fixed` source, or switched one to `sync`, with
  0.2.0:** the upgrade alone does not close its documents. [Do it by
  hand](docs/blocked-sources.md#why-deleting-the-block-is-not-enough).
- **`writer serve` stops when its file names other rights** than it loaded. Let a
  service manager start it again.
- **`reader serve` does not start** without the variable of `identity.hashing_key`.
- **A connector's `api_endpoint` on another machine must be HTTPS.** Until you
  correct one, `writer sync` starts no source.

The [documentation](https://fyrr.dev/docs/quickstart) is rewritten for a first reading.

### Fixed

- `fyrr writer verify` also checks the policy and the identity that the serving
  head names. It passed a backup without its identity, which could not be
  copied back.
- `fyrr reader check` says `recovery_gate_closed`, not
  `authorization_unavailable`, for a copy that waits behind its recovery gate
  and does not know `identity.stdio_user` yet.
- `writer sync` names a bundled connector's own error code, such as
  `github_rate_wait_budget`, on stderr, `--dry-run` in its report, and
  `writer serve` as `cause=` in the `worker_failed` line. Before, every such
  error was only `provider_failure`.
- `config check` refuses a Google Drive source that can never sync: `fixed`
  without `owners`, `sync` without `admin_email` or with `shared_with_me`.
- `config check` warns about a `sync` source without `intervals.members` when
  the file has a directory.
- Jira accepts a `jql` with grouped conditions, such as `AND (...)`, and with
  any words inside quotes.
- A request could miss the end of a read it shared with another request when
  that one was cancelled or timed out, and then wait until its own deadline.
- GitHub, Google Drive, Slack and Notion with `fixed` refuse an `api_endpoint` of
  another machine over plain `http://`, which would receive the credential
  unencrypted. `config check` now finds such an address for every connector.
- `config check` says where a symlink in the `paths` of a `local-files` source
  with `fixed` leads.
- A reader whose mirror disk is nearly full answers from storage instead of
  failing with `storage_unavailable`. It still writes a small file there to
  open a new version.
- `503 outcome_unknown` and `503 unavailable` of a write, a freeze or a namespace
  deletion no longer carry `Retry-After`, which made HTTP libraries repeat a change
  that may have been applied. `503 busy` keeps it.
- A `fetch` of several `documents` sets the `document_changed` of the whole response
  when the text of one of them changed.
- The Python client refuses a malformed `reader_url` or `writer_url` when it is
  created, not at the first request.
- The API description names the `admin` role that `conditions`, `delete_where` and
  `patch_where` need, and `stale_cursor` no longer claims a check of the reader's
  release.
- `writer commit`, `writer serve` and `writer sync --directory` report each API
  key they leave out because its variable is missing or malformed, on stderr
  and in `api_keys_left_out`. `writer keys` reports the ones it fails on.
- `writer status` and `writer commit` warn about a setting of the file that has
  no effect because the namespace was created with another value, and list it in
  `fixed_settings_differ`.
- `reader serve` does not start when the variable of `identity.hashing_key` is
  missing, instead of refusing every caller.
- A local storage directory that others can open is named on stderr, beside
  `storage_unavailable`.
- `writer status` prints a local `lance_dataset` whose URI has percent-encoded
  characters, such as a space, as a path that DuckDB can open.
- The help of `writer namespace copy` says what the file in `--to-config` is
  used for.
- A `fixed` source whose `[[sources]]` block is deleted keeps the `readers` that
  were published last. A source switched from `fixed` to `sync` keeps them until
  a complete permissions read is committed. From then on a document that the
  read does not name is readable by nobody. `writer status` lists the sources that
  keep such readers in `kept_reader_sources` and warns `fixed_readers_kept`, and
  `config check` warns about a `sync` source whose connector reads no permissions.
- A SCIM `PUT` without `active` keeps the `active` of the person.
- `writer namespace recovery accept-backup-rights` refuses with
  `recovery_commit_required` while finished reads wait for a commit, reads of
  members included.
- `writer namespace copy` publishes the readers that the destination's file names
  for `fixed` sources, stdio and API keys, also without a recovery gate. A source
  that was `fixed` and for which that file names no readers keeps the published ones.
- `writer serve` stops with `configuration_changed` when its file names other
  rights than it loaded, instead of publishing over newer ones. While the file
  does not load, a write is answered with `503` at once.

### Added

- Creating or copying a namespace on S3 checks that the store honors
  `If-None-Match: *` and `If-Match` on PUT, which the namespace lease and the
  serving head rely on, and refuses it with `conditional_put_unsupported`
  otherwise. Existing namespaces are not checked.

### Changed

- On S3, a reader gives up a connection that delivers nothing for 5 s and asks
  again for what is missing, instead of waiting up to 30 s. `AWS_READ_TIMEOUT`
  [sets another limit](docs/operations.md#when-s3-goes-silent).
- A plain `strong` search of a version whose files are all local runs while its
  version check reads the head, if the requests in progress leave compute
  threads idle, and is answered once the check confirms that version and the
  caller's rights. It then takes about the longer of the two times, not their
  sum. Other searches, such as listings, batches and those with `exact`,
  `contains`, `phrase`, `fields` or reranking, and all in namespaces with
  `embedding.reader_live`, run after the check as before.

## [0.2.0] - 2026-12-23

**Recreate your namespaces.** 0.2.0 does not read what 0.1.x stored. Publish
your sources into a new namespace, on local storage also in a new root
(`storage.uri`), then switch the readers to it.
[Compatibility](docs/upgrades.md#compatibility) has the steps, and says what
fyrr promises to keep from this release on.

0.1.1 was tagged but never published, so its changes ship here for the first
time, `linux-aarch64` binaries and images among them.

The main changes:

- [51 more connectors](docs/connectors/README.md), from Confluence and Linear to
  Outlook and PostgreSQL.
- An [HTTP API](docs/http-api.md) that writes and searches documents and manages
  namespaces, with clients for [Python](clients/python/README.md) and
  [TypeScript](clients/typescript/README.md). One reader and one writer process
  can serve many namespaces.
- Searches with filter expressions, sorting, boosts, highlights, sub-queries and
  aggregations, over your own vectors if you have them.
- `fyrr writer serve` keeps its namespaces compact without a separate job.

### Added

- [51 connectors](docs/connectors/README.md) join the first six. Each one takes
  fixed readers or checks access at the source (`permissions = "sync"`). The
  page says which connectors run every day against a real server or a test
  account, and which have been tested only against synthetic APIs.
  - Planning: Airtable, Asana, Azure DevOps, ClickUp, Jira Data Center, Linear,
    Miro, monday.com, Trello and YouTrack.
  - Documentation: BookStack, Coda, Confluence Cloud, Confluence Data Center,
    GitBook, Guru, MediaWiki, OneNote, Outline and SharePoint.
  - Files: Azure Blob Storage, Box, Dropbox, Google Cloud Storage, Nextcloud,
    OneDrive, S3 and SMB.
  - Mail, calendars and chat: Discord, Discourse, Gmail, Google Calendar, Google
    Chat, IMAP, Microsoft Teams, Outlook, Outlook Calendar, Zoom and Zulip.
  - Code: Bitbucket Cloud and GitLab.
  - Customers and support: Dynamics 365, HubSpot, Intercom, Salesforce,
    ServiceNow and Zendesk.
  - Data and web: PostgreSQL, Snowflake, RSS/Atom and web pages.
- `notion` and `local-files` can check each reader's own access
  (`permissions = "sync"`): [Notion](docs/connectors/notion.md) with personal
  access tokens, [local files](docs/connectors/local-files.md) with Linux
  accounts.
- `google-drive` and `local-files` can index PDF, DOCX, XLSX and PPTX files. Both
  leave them out by default ([Google Drive](docs/connectors/google-drive.md#documents),
  [local files](docs/connectors/local-files.md#pdf-and-office-files)).
- Clients for [Python](clients/python/README.md) and
  [TypeScript](clients/typescript/README.md) cover every namespace route and
  batch bulk writes. They are not on PyPI or npm yet.
- `schemas/openapi.json` describes the HTTP API in OpenAPI 3.1. Each release
  carries it as `fyrr-openapi-<version>.json`.
- `query`, `fetch`, `aggregate` and `recall` take `consistency`. With `"strong"`
  the answer includes every write acknowledged before the request
  ([Consistency](docs/http-search.md#consistency)).
- The JSON `query` route takes `retrieval`. `"lexical"` or `"vector"` searches
  one way instead of both ([Retrieval](docs/http-search.md#retrieval)).
- A hybrid search can blend its two rankings by reciprocal rank:
  `namespace.retrieval.fusion = "rrf"`, or `fusion` on one request. The default
  stays `"l2"`. Fused `sub_queries` run their text searches beside the vector
  ones ([Fusion](docs/http-search.md#fusion-and-reranking)).
- `"diagnostics": true` on a JSON `query` reports
  [how the search ran](docs/http-search.md#executed-search-path): its candidate
  limits, filters and fallbacks. It needs an API key with `admin` and `read`.
- `reader.http.public_read = true` answers anonymous `query` requests on the
  configured namespace. It must be an open namespace of the write API
  (`write_api.open = true`), and the reader then serves no other
  ([reader settings](docs/reader-writer.md#readerhttp)).
- A write can carry an `idempotency_key` from the new `write-key` route.
  [Repeating it](docs/http-write.md#retrying-a-write) after a lost reply returns
  the first result and writes nothing again, until 16 more keyed writes have
  succeeded. Upgrade all writers before you use one: it raises the serving head
  to 4.3, which older writers refuse.
- A write can carry an attribute that the schema does not declare. Its first
  value sets the type ([Inferred attributes](docs/tuning.md#inferred-attributes)).
- `DELETE /v1/namespaces/{namespace}` on the writer deletes a namespace with its
  data ([Deleting a namespace](docs/http-api.md#deleting-a-namespace)).
- `fyrr writer serve` compacts a namespace, merges its indexes and deletes old
  files when there is work. `writer.serve.maintenance = false` turns it off.
- `reader.http.metrics_listen` and `writer.serve.metrics_listen` serve
  [Prometheus metrics](docs/operations.md#metrics).
- `identity.max_snapshot_bytes` and `identity.max_state_bytes` (16 MiB each by
  default, at most 256 MiB) bound the size of a user directory. One over its
  bound is not published, and SCIM answers `413`
  ([Directory sizes](docs/identity.md#directory-sizes)).
- `storage.kms_key_id` encrypts every object fyrr writes to S3 with your KMS key
  ([Encryption at rest](docs/security.md#encryption-at-rest)).
- A [Helm chart](docs/deployment.md#kubernetes) runs the readers and one writer of
  a namespace on Kubernetes 1.30 or newer.
- `fyrr writer status` prints the namespace's Lance dataset and the version it
  serves, for [queries with DuckDB](docs/duckdb.md#querying-the-served-version-with-duckdb).
- [Namespace pages](docs/http-api.md#namespace-pages) let HTTP, CLI, Python
  and TypeScript callers list more than 10,000 names under one prefix.
  Upgrade readers before using the new SDK iterators.
- `[reader] mcp_format = "compact"` (default `"structured"`) cuts MCP token
  overhead for LLM agents by omitting `outputSchema` from `tools/list` and
  `structuredContent` from tool replies, returning concise plain text (with
  `reader.max_response_bytes` applied to compact `search` replies). Enabled by
  default in `examples/local-cache/cache.toml`.
- `[reader] mcp_format = "chatgpt"` offers only the `search` and `fetch` that
  ChatGPT's connectors (deep research, company knowledge, the Responses API)
  call: `search` takes a `query` and returns results with an `id`, a `title`
  and an http(s) `url` to cite; `fetch` takes that `id` and returns the
  document's text and metadata. An id the caller may not read is refused like
  a malformed one.
- A [Docker Compose example](docs/local-cache.md) keeps a local
  folder of Markdown and text files searchable over MCP with a multilingual
  embedding model on the CPU. Its health check covers the model and
  scheduled sync failures through the new `fyrr_writer_failed_sources` gauge.
- The `local-files` connector adds `scope.exclude` with directory pruning
  before opening excluded subtrees, and opt-in `settings.metadata` (`title`
  and `updated_at`) and `settings.markdown_sections` (CommonMark ATX heading
  sections). Enabling either setting advances `source_revision` once so
  existing files republish with the extracted metadata or sections.
- `fyrr writer serve` counts failed head writes, unreadable envelope reads and
  blocked chain observations on `/metrics`, beside the existing log lines.
- Document writes report `delete_where_matched` and `patch_where_matched`
  for supplied filters, including zero. The patch count excludes delete
  matches. Counts of changes by ID stay separate.

- Readers can override the vector probe floor and initial rescore depth and
  opt into cosine partition ordering for individual namespaces in
  `[reader.vector_search.<name>]`. Omitted settings preserve the existing
  search plan.

- A string attribute can pin its filter index to `"bitmap"` or `"btree"` in
  configuration and the Write API. Set `index` to `true` to return to the
  default. The namespace report shows the requested and published kinds
  while maintenance replaces the index.

- An `invalid_argument` refusal of a tool call or of a `query`, `fetch`, `aggregate` or
  `recall` body names the member that failed when it can, in a new optional `member`: a
  path in the published input schema such as `caps[1].max`, never a value of the request.
  MCP contract and HTTP API document 4.1 (#1085).

- The writer writes a sidecar for each file above 1 MiB that it publishes,
  `pages/<path>.<digest>` under the namespace: the levels of the file's page tree,
  so that a later reader can check a single page. It is written in the background
  once the head that publishes the file is written, from the tree kept while the
  file was written (64 MiB per process) or by reading the file back, streamed in
  5 MiB multipart parts, and never for bytes other than the manifest records.
  Writers that publish content list `pages/` at most every 5 minutes and write
  missing sidecars; `writer repair-sidecars` does it at once and also rewrites a
  sidecar that does not hold. A namespace copy carries the source's sidecars,
  checked against its manifest. Maintenance removes sidecars no kept publication
  lists, a namespace delete removes them without an export entry, and `namespace
  create` removes those a delete left. S3 buckets need the lifecycle rule
  `AbortIncompleteMultipartUpload` (docs/deployment.md).
  New: `fyrr_writer_sidecars_total{outcome}`, `fyrr_writer_sidecar_queue_age_seconds`,
  and the codes `file_digest_mismatch` and `sidecar_too_large`
  ([#105](https://github.com/fyrr-ai/fyrr/issues/105)).

- `writer restore --missing-head` publishes the head's version again when the publication
  manifest it names is missing, in a namespace of either kind, after the newest publication
  still in storage whose chain is whole; it fails with the new code `head_unrecoverable`
  when it cannot, also while a permission or member read waits after that publication
  ([#884](https://github.com/fyrr-ai/fyrr/issues/884)).

- The connector SDK (0.1.4) offers `consistent_read`, which reads a paged listing until two
  consecutive reads agree, and `ConfirmedFacts`, which reads the facts a run reused again
  right before a batch is handed over. The GitHub connector reads its collaborator lists
  with `consistent_read` and the Jira connector keeps its per-run projects and catalogs in
  `ConfirmedFacts`, both with the reads and requests they made before.
  `docs/connectors/authoring.md` says when a provider must use them
  ([#803](https://github.com/fyrr-ai/fyrr/issues/803)).

- The connector SDK packs content batches with `ContentBatcher`: it builds and checks
  each change once, joins the built rows into a batch, starts a new batch for a root that
  is already pending, and tells the connector when a change alone is over a batch.
  Local files and the example provider use it. A local-files batch near
  `limits.max_bytes` now ends where the bound of each row with its bitmaps says, which
  may be one file earlier than before ([#761](https://github.com/fyrr-ai/fyrr/issues/761)).
  `lookup_revisions` asks the worker 256 roots at a time, and `context.all_revisions`
  reads the whole revision view under a limit. A provider that uses
  `ContentBatcher` needs `fyrr-connectors>=0.1.3`, as the example provider now does.
- `POST /v1/namespaces/{namespace}/prewarm` opens a namespace and copies it to the mirror
  in the background, ahead of its first query. It needs the `read` role and answers
  `202` at once ([prewarm](docs/http-api.md#prewarm)).
- The JSON `query` route takes `query_fuzziness` (`0`, `1`, `2` or `"auto"`): a term of a
  text query also matches words of the index within that many edits of a character, the
  first character excepted. It applies to the text ranking only, takes at most 32
  different terms that take edits, and is refused with `query_match: "all"` and for an
  n-gram index. The MCP `search` tool does not take it. See
  [matching tokens](docs/http-search.md#matching-tokens).
- The `writer_service event=worker_failed` line of `fyrr writer serve` carries
  `at=` (when the service saw the worker fail) and `retry_at=` (when it runs
  the source again), both RFC 3339 in UTC.
- The MCP `search` tool takes `phrase`, as the JSON `query` route does: the
  tokens of its `text` occur in a hit next to one another, in a namespace with
  `fts_positions`. `tools/list` describes it.
- `[namespace.analyzer]` gives the full-text index of `searchable_text` the
  settings of an attribute's analyzer: the tokenizer (`simple`, `whitespace`,
  `unicode`, `ngram`), one of 18 languages for stemming and stop words, stop
  words of its own, ASCII folding and the maximum token length. The lexical
  lane, `phrase` and `highlights` follow it. The analyzer is fixed when the
  namespace is created. See [tuning](docs/tuning.md#the-analyzer-of-the-text).

- A namespace can store token positions in the full-text index of
  `searchable_text` (`fts_positions = true` in `[namespace]`), and the JSON
  `query` route takes `phrase`: the tokens of a text next to one another in
  order, required of a hit like `filter`, for a text and a vector ranking. Its
  `slop` accepts only 0 until a newer Lance keeps every match for a larger one. A phrase on a namespace without positions is
  `invalid_argument`.

- An array of strings can have a full-text index, with one document per
  element, and the JSON `query` route takes `query_attributes`: the full-text
  attributes a text query scores, each with a weight, instead of only
  `searchable_text`. A document scores the sum of the weighted scores of the
  attributes it matches; `contains` takes an array too. An array stands alone
  in `query_attributes`. The MCP `search` tool does not take the member.

- A named vector attribute can be `multi`: a row holds a list of vectors of the
  attribute's `dimensions` (`"multi": true` in `namespace.vectors`), for models
  that represent a document by one vector per token. `search` takes `vectors`
  (1 to 32 vectors, instead of `vector`) with such a `vector_attribute`, as does a
  sub-query of the JSON `query` route, and Lance scores the query as one
  multi-vector query: a row's score is the sum, over the query vectors, of the
  best cosine similarity to any vector of the row. Only a namespace whose
  `dense_metric` is `cosine` offers it, and a multi-vector attribute has no
  `from`. The index is `IVF_RQ` as for the others, and the scores come from its
  quantized codes, so they are not exact. A patch cannot change it. See
  [tuning](docs/tuning.md#namespacevectors).

- A namespace written through the document write API can declare named vector
  attributes when it is created (`namespace.vectors`, or `settings.vectors` in
  the first write): each has its own `dimensions` and its own vector index, and
  may name a `string` attribute (`from`) that the writer embeds the vector from
  when a row carries none. Rows may leave an attribute null, and a search of it
  does not return them. `search` and the JSON `query` route take
  `vector_attribute` (and a sub-query takes one) to name the attribute the dense
  search reads; without it the built-in `vector` is searched, as before. A
  search of a named attribute uses the same permissions and filters as one of
  `vector`, but not its partition maps and centroid routing. At most 16 can be
  declared (`limits::schema::MAX_VECTOR_ATTRIBUTES`). A patch keeps the stored
  vectors and cannot change the attribute one was embedded from. The recall of
  a namespace stays that of the built-in vector. See
  [tuning](docs/tuning.md#namespacevectors).

- The JSON `query` route takes `group_documents` and `caps`.
  `group_documents: false` makes every matching record a hit, not only the best
  record of each document. `caps` limits the hits per value of 1 to 4
  attributes (`author`, `project`, `source_type` or a declared `string`
  attribute), for example at most 3 per author; the request's `limit` still
  applies. Both work for text, vector and fused rankings, and read only rows
  the caller may read. They are refused with a listing, `queries` and
  `sub_queries`. The MCP `search` tool does not take them. See
  [Grouping and caps](docs/http-search.md#grouping-and-caps).

- The JSON `query` route takes `boosts`: 1 to 8 terms added to the relevance
  score of a text, vector or fused ranking, each a weight times an
  `attribute` function `x / (x + midpoint)` of a numeric attribute or a
  `recency` function `midpoint / (midpoint + d)` of the distance of a
  `datetime` attribute from an `origin` the request gives (the reader has no
  clock). A document among the lanes' candidates can reach the first rank
  through a boost, `source_cap` still applies, and only rows the
  caller may read are boosted. They do not go with `sub_queries` or `fusion`. The MCP
  `search` tool does not take them. See [Boosts](docs/http-search.md#boosts).

- `namespace.dense_metric` (`cosine`, the default, `squared_l2` or `dot`) and
  `namespace.dense_element` (`f16`, the default, or `f32`) set the distance of
  the vector index and the type a vector is stored in. Both are fixed when the
  namespace is created, recorded in its policy and manifest and reported by
  `GET /v1/namespaces/{namespace}` in `settings`. The
  index build, the partition routing, the rescoring and the recall sample use
  the namespace's metric. See [tuning](docs/tuning.md#namespace-vector-index).
- The JSON `query` route takes `query_match`, which makes a text ranking
  require all of its terms, and `contains`, which requires a hit to hold all
  or any tokens of a string attribute with a full-text index. Both work next to
  `filter`, with a text and with a vector ranking, and under the caller's
  permissions. The MCP `search` tool does not take them.
- The JSON `query` route takes `fields.highlights`: each excerpt then lists
  the `[start, end)` ranges of its tokens that match the query, in the
  codepoints of the record like its `start` and `end`. A token matches as the
  namespace's full-text analyzer (stemming, folding, case) reduces it, so a
  stemmed match is marked. At most 100 ranges per excerpt. The MCP tools do
  not take it, and a request without it answers as before. See
  [Returned fields](docs/http-search.md#returned-fields).

- The `query` route of the HTTP API takes `sub_queries`: 1 to 16 searches in
  one request, each with its own `filter`, ranking (`query` text, `vector`, or
  both) and `limit`, read from one published version. Their hits follow one
  another in request order, or `fusion` ranks the documents of all of them.
  Every sub-query passes the same permissions as a single query, and the
  memory, response size, `max_documents` and deadline bound the whole request.
  It is no tool argument, so the MCP contract is unchanged. See
  [Sub-queries](docs/http-search.md#sub-queries).
- `writer namespace copy --to-config FILE` copies the configured namespace, as
  the one version it serves, into the `[storage]` of another configuration file
  (another bucket or region) under the same name. The copy is independent and
  writable and finds the same documents with the same access. A different
  `identity.hashing_key` fails with `hashing_key_mismatch`; a copy in the same
  storage, which would need another name and so other hashes, or in one that
  contains the source's storage or lies inside it is not supported
  (`copy_same_storage`); an interrupted copy leaves no namespace and the same
  command completes it. See [Backup and copy](docs/backup.md#backup-and-copy).
- `filter` tests the text of a `string` with `starts_with`, `contains`,
  `matches` (a regular expression) and the negations `not_starts_with`,
  `not_contains` and `not_matches`. A prefix is answered from the B-tree of a
  `string` attribute and a substring or an expression from its n-gram index
  (`ngram = true`); the negations and the patterns without a literal of three
  alphanumeric characters are scans bounded by the request deadline. A value is
  never empty, and an expression is bounded to 512 bytes and a compiled size of
  256 KiB. No case-insensitive test is offered. The write conditions and the
  filters of `delete_where` and `patch_where` take the same tests. See
  [Text tests](docs/mcp-tools.md#text-tests).
- The `query` route of the HTTP API takes `fusion` and `rerank`. `fusion`
  (`{"method":"rrf","rank_constant":60,"weights":[…]}`, with `queries`) ranks the
  documents of all sub-queries by reciprocal rank fusion instead of merging
  them round-robin. `rerank` (`{"enabled":false}`, or `attribute` and `query`)
  switches the namespace's reranker off for a request or names what it scores;
  the reranker's candidate count, deadline and spend limit still apply.
  Neither is a tool argument, so the MCP contract is unchanged. A request
  without them is answered as before. See
  [Fusion and reranking](docs/http-search.md#fusion-and-reranking).
- `POST /v1/namespaces/{namespace}/aggregate` on the reader computes `count`,
  `sum`, `avg`, `min` and `max` over the documents a caller may read and a
  `filter` selects, optionally grouped by up to four scalar fields, in key
  order. The MCP `aggregate` tool takes the same arguments and answers the
  same, so an agent counts what it may read in one call. `list_filters` now
  runs the same scan. See [Aggregate](docs/http-search.md#aggregate).
- `POST /v1/namespaces/{namespace}/recall` on the reader (an API key with the
  `admin` and `read` roles) measures the vector index against an exact search on up to 100
  stored vectors, optionally under a filter, and returns `recall_at_10`,
  `recall_at_75` and the row counts, never a document. It runs within the
  request deadline and holds one query slot. It has no MCP tool. See
  [Recall](docs/http-search.md#recall) and
  [Vector recall](docs/operations.md#vector-recall).
- `fyrr writer namespace read-only true|false` and `PATCH /v1/namespaces/{namespace}`
  with `{"read_only": …}` (an API key with the `admin` role) freeze a namespace or
  thaw it. While it is frozen API writes and connector syncs of content and
  listings are refused with `namespace_read_only`, a sync judged against the
  published head as each envelope becomes durable; envelopes prepared before the
  switch are still committed, and permission and member syncs, maintenance and
  the switch itself still work. The namespace report shows
  `read_only`. A build without the switch refuses the policy, readers included. See
  [Freezing a namespace](docs/http-api.md#freezing-a-namespace).
- `fyrr writer namespace list [--prefix P]` and `GET /v1/namespaces?prefix=P` on
  the reader list the namespaces of the storage root, in name order, that start
  with `P` and with the `namespace_prefix` of the caller's key. A namespace is
  listed while any object exists under it. One call is one delimited listing of
  `namespaces/`, and more than 10,000 matching names fail with
  `too_many_namespaces`. The route needs an API key with the `admin` or `list`
  role. See [Listing namespaces](docs/http-api.md#listing-namespaces).
- `GET /v1/namespaces/{namespace}` on the reader reports the namespace's
  settings with its attributes, approximate row count and logical bytes, the time
  of the namespace's first publication, last write time, and the rows and bytes no
  index covers yet. It is answered from the manifest the reader holds, and needs an API key with the `admin` or
  `list` role, because its numbers are not filtered by row permissions. See
  [Namespace report](docs/http-api.md#namespace-report).
- `fyrr writer serve` serves `POST /v1/namespaces/{namespace}/documents` when
  `[namespace.write_api]` is set: upserts (rows with an `id`, a text and typed
  attributes) and deletes by id, one request published whole or refused whole.
  The answer is sent when the served head holds the request. An API key with
  the `write` role authenticates it. A namespace takes its documents from
  connectors or from the API, as it was created. The path names any namespace
  the key may write, and the first request for a name creates it. See
  [HTTP write API](docs/http-write.md).
- The write API takes `patches`: rows that write some attributes, the readers
  or the text, with its vector, of an existing document. What a patch does not
  name stays as stored, the vector included, and nothing is embedded. A patch of
  a document that does not exist is skipped and counted in the answer
  (`patched`, `skipped`). A `vector` without the text, or a text without its
  vector, is refused. See
  [HTTP write API](docs/http-write.md).
- A schema says per attribute whether it has an index (`attribute_indexes`, the
  default is the index of its type) and whether a `string` also has a
  full-text or an n-gram index. A filter or sort on an attribute without an
  index is answered by a scan of the table, bounded by the request deadline. A
  write request that carries only `settings` adds attributes to a namespace that
  exists and sets the indexes of its attributes, in one publication; a new
  attribute reads null for the documents written before it, an index switched
  off is dropped with it, and one switched on is built by the next
  maintenance. Another type for an attribute and the removal of one are refused
  (`attribute_type_change_refused`, `attribute_removal_refused`); a schema
  change carries nothing else and waits for the first publication of its
  namespace (`schema_change_with_rows`, `namespace_not_published`). See
  [Changing the schema](docs/http-write.md#changing-the-schema) and
  [`[namespace.attribute_indexes]`](docs/tuning.md#namespaceattribute_indexes).
- The full-text index of an attribute has its own `analyzer`: the tokenizer
  (`simple`, `whitespace`, `unicode` for Unicode word segmentation, which finds
  the words of Chinese and Japanese text by a dictionary, or `ngram` with a
  minimum and a maximum length and a prefix-only switch), a `language` for
  stemming and stop words (18 are offered), a custom `stop_words` list,
  `ascii_folding` and `max_token_length`. A change of it is a schema
  change: the next maintenance builds the index again and publishes it, and the
  index it replaces serves until then. An index without an analyzer takes the
  analyzer of the namespace, and an analyzer without an index (`full_text` off) is
  kept and not used. See [Analyzer](docs/tuning.md#analyzer-of-a-full-text-index).
- The write API takes `delete_where` and `patch_where`: a filter whose matching
  documents are deleted, or patched with the attributes or readers of `set`.
  The committer evaluates it once against the state the request is applied to;
  more than 10,000 matches refuse the request and change nothing. Deletes by
  filter apply before the rest of the request, patches by filter next. A filter
  write ignores row permissions and needs an API key with the `admin` role
  besides `write`. See
  [HTTP write API](docs/http-write.md).
- The write API takes `conditions`: a filter by the `id` of an upsert, a patch
  or a delete that the stored document must meet when the committer applies
  the change, which may compare it with the change's own row. A change whose
  condition is not met writes nothing and is counted in `skipped`; a document
  that is not there meets the condition of an upsert only. Setting conditions
  needs an API key with the `admin` role besides `write`. See
  [Conditions](docs/http-write.md#conditions).
- A row of the write API may carry its own `vector`, and so may a section of a
  connector document (the optional `vector` column of the document-change
  contract, version 1.4). Such a row is stored with that vector and its text is
  not embedded. A vector of another dimension, with a non-finite element or
  all zeros is refused as `vector_invalid`; a `null` one of the write API is as
  if it was not given, also in a patch. A creating request declares the
  namespace's vector `model` and `dimensions` in `settings.embedding`, and a
  deployment whose documents all carry vectors needs no `[embedding]` table.
  See [HTTP write API](docs/http-write.md).
- The JSON `query` route takes `fields`: the typed attributes to return (an
  `include` list, or all of them but an `exclude` list), the vector of a row as
  an array of numbers, and with `scores` the raw lexical score and vector
  distance next to the final score. Only those columns are read, and only of
  rows the caller may read. The MCP tools keep their output. See
  [Returned fields](docs/http-search.md#returned-fields).
- `search` takes a `vector`, a query vector used instead of an embedding of the
  query text; alone, it searches the dense lane only and makes no embedding
  call. `exact: true` scans every row that passes the filters and the caller's
  permissions instead of probing the index, up to 100000 rows and the request
  deadline. The dense candidate depth is at least the request `limit`. See
  [`search`](docs/mcp-tools.md#search).
- `search` takes one `filter` argument, a tree of `and`, `or`, `not` and
  comparisons (`eq`, `ne`, `in`, `not_in`, `lt`, `lte`, `gt`, `gte`) of
  at most 64 nodes and 16 levels over the built-in fields and the namespace's typed
  attributes, over MCP and the JSON HTTP API. Values are checked against the
  attribute types; the other filter arguments compile to the same tree. See
  [Filters](docs/mcp-tools.md#filters).
- `search` without `query` takes `order_by`: up to 4 sort keys, each a built-in
  field or a typed attribute, ascending or descending. Missing values sort
  first ascending and last descending, and ties are broken by the document key.
  See [Ordering a listing](docs/mcp-tools.md#ordering-a-listing).
- A listing (`search` without `query` or `queries`) takes `offset` and a
  `limit` of up to 1000, with `offset + limit` at most 1000. Ordering by the
  document key and filtering for the key after the last one seen scans a whole
  namespace; see [Paging and scanning](docs/mcp-tools.md#paging-and-scanning)
  and the [export recipe](docs/http-api.md#export-a-namespace).
- The reader serves `search` and `fetch` as plain JSON at
  `POST /v1/namespaces/{namespace}/query` and `.../fetch`, next to MCP, with
  the same authentication, scheduler, deadline and rate limits. Errors map to
  HTTP statuses, and 429 and 503 answers carry `Retry-After`. See
  [HTTP JSON API](docs/http-api.md).
- The JSON routes serve the namespace the request path names, not only
  `namespace.name`: the reader opens it on its first request, after the
  caller's API key role and `namespace_prefix` have admitted it, and keeps up
  to 8 such namespaces open. OIDC users read the configured namespace only. A
  namespace that does not exist costs one read of its head and is answered as
  one that does not bind the caller (previously `404`). `/mcp` still serves the
  configured namespace. See
  [HTTP JSON API](docs/http-api.md).
- The Jira connector indexes the custom fields listed in the new
  `scope.fields` (rich text, string or number values) as `field` sections
  labelled with the field ID, for example acceptance criteria. See
  [Jira](docs/connectors/jira.md#documents).
- The Jira connector records each issue's key as the document attribute
  `jira.key` and starts the summary section with it (`PROJ-123 Summary`).
  `search` with `attributes: [{"key": "jira.key", "values": ["PROJ-123"]}]`
  and `order: "updated_at"` returns that issue without a `query`. Every Jira
  issue gets a new revision and its summary is embedded again: at its next
  update, or at the connector's next full rescan (the first content sync at
  least 12 hours after the previous one) and the commit that follows. To do
  it at once, run `fyrr writer sync <source> --kind content --full`, then
  `fyrr writer commit`. The key counts toward `document_max_bytes`. See
  [Jira](docs/connectors/jira.md#documents).
- HTTP MCP clients can authenticate with operator-issued API keys without an
  identity provider. Give each role its own `[[identity.api_keys]]` entry and
  `readers` grants. To revoke a key, remove it from every writer
  configuration, republish identity, and refresh the readers. An HTTP
  reader without an authentication method is now refused when `reader serve`
  starts, and `config check` reports it as a warning, instead of being a
  configuration error for every command. See
  [HTTP login and users](docs/http-users.md#api-keys).
- API keys carry `roles` (`read`, `write`, `list`, `admin`; default `read`)
  and an optional `namespace_prefix`. `fyrr writer keys` publishes the keys of
  a deployment as one artifact under the storage root and is required: readers
  refuse every API key until they can read it, refuse a key removed from it
  within two version checks, and answer `403 forbidden` to a key without the
  role a route needs. See
  [identity](docs/identity.md#identityapi_keys).
- The reader sends `instructions` in the MCP `initialize` result: what
  fyrr searches and a request to search it before looking through files.
  Clients that pass instructions on tell their agent when to search.
  `reader.instructions` (absent by default) replaces that text; an empty
  string sends none. See
  [reader and writer settings](docs/reader-writer.md).
- An optional Claude Code plugin (`plugins/fyrr`, marketplace `fyrr`)
  adds a reminder of its own at the start of every session. See
  [connect an agent](docs/connect.md).
- `writer.threads` (absent by default) bounds the CPU threads of each writer
  process: its async runtime, Lance's compute runtime, the parallel-iterator
  pool used by vector index builds and the full-text build workers. See
  [reader and writer settings](docs/reader-writer.md).
- `namespace.dense_rq_bits` (1 to 9, default 1) sets the RaBitQ bits per
  dimension of the vector index. The value is recorded and fixed when the
  namespace is created; see [tuning](docs/tuning.md).
- `namespace.dense_partition_rows` (32 to 4096, default 550) sets the target
  rows per partition of the vector index, recorded and fixed like
  `dense_rq_bits`. `writer maintain` re-partitions the index as the namespace grows,
  without leaving it unindexed or blocking readers. Each vector index entry
  of the content manifest records its `partitions`.

- `[namespace.attributes]` declares typed attributes for a new namespace:
  `string`, `int`, `float`, `bool` or `datetime`. Each is a nullable table
  column of its own with a B-tree (bitmap for `bool`) index, and the schema is
  recorded in the namespace's policy artifact and in every content manifest.
  Writes over HTTP supply the values. See
  [tuning](docs/tuning.md#namespaceattributes).
- Typed attributes take three more scalar types, `uint` (64-bit unsigned),
  `uuid` (stored in 16 bytes) and `bytes` (base64 in requests; stored, never
  filtered, sorted or indexed), and arrays of every scalar type but `bytes`,
  declared as `{ array = "string" }`. An array has a label-list index. `filter`
  tests an array with `contains`, `not_contains`, `contains_any`,
  `contains_all` and `contains_none`; `order_by` refuses an array and `bytes`. A query's `fields` returns
  them as a number, a UUID string, base64 and a JSON array. Existing schemas
  are unchanged. See
  [tuning](docs/tuning.md#namespaceattributes) and
  [Filters](docs/mcp-tools.md#filters).

### Changed

- **Breaking:** `fyrr writer namespace delete` deletes the data of the namespace
  too, not only its serving head. It asks for `--export DIR` or
  `--delete-data NAME` and otherwise only prints its plan.
- `reader.concurrency` takes up to 64, not 16. When a namespace is full, up to 64
  more HTTP requests wait at most 800 ms for a place instead of getting `busy`
  at once.
- Linux binaries and images use jemalloc as their memory allocator
  ([tuning](docs/performance.md#allocator-tuning-jemalloc)).
- `reader.concurrency` now defaults to one request per CPU thread, at least 8
  and at most 32, instead of 8. [Beyond eight](docs/reader-writer.md#searches-beyond-eight)
  in a namespace only single searches of a warm version run. They take up to
  half of the 256 MiB that `aggregate` results share. Namespaces with live
  embeddings and hosts with up to eight threads keep eight. Set
  `concurrency = 8` to keep the previous limit.
- [Namespace listings](docs/http-api.md#listing-namespaces) send the more
  specific of the requested prefix and the API key's prefix to S3. Bucket
  policies restricted to the exact `namespaces/` prefix must also permit
  the partial prefixes that callers use.
- A warm vector-only search for up to ten results can choose between 192
  and 256 probes by cosine similarity on a fully accessible one-bit cosine
  index. Approximate rankings can change. Set `reader.nprobes = 256` to
  keep the previous routing. Hybrid, filtered and exact searches are unchanged.
- Keycloak pulls with `client_id` can renew an expired service account
  token within the original timeout. A token supplied directly must
  still last for the whole read.
- `fyrr writer serve` can publish document writes to the configured namespace
  during a scheduled Keycloak read. A revocation can wait for the write
  group in progress when the read finishes.
- The reader can rescore fewer stored vectors for unfiltered one-bit cosine
  searches with full access. A warm vector-only query for up to ten results
  can use a smaller pool than a hybrid or larger request. Approximate
  rankings can change. Explicit `rescore_candidates` and exact searches
  are unchanged.
- Concurrent `aggregate` results share a 256 MiB limit outside
  `reader.memory_max_bytes` through send or disconnect. A result that
  cannot fit returns `busy` (HTTP 503) without partial groups. Retry
  after other replies finish or narrow the request if it fails alone.
- When the HTTP reader has no room for a new rate counter, it returns
  `503 busy` with `Retry-After: 1`, including for MCP cancellations.
  Requests that reach their rate limit still get `429 rate_limited`.
- A write without `Content-Length` now reserves space as it arrives. A small
  write to another namespace can finish during the upload. If the next chunk
  cannot fit alongside other bodies, the stream gets `503 busy` with
  `Retry-After: 1` before anything is written.
- `aggregate` and `list_filters` share a process-wide document deduplication
  limit set by `reader.dedup_max_bytes` (default `128MiB`) within `reader.memory_max_bytes`.
  A scan that cannot fit returns `busy` without partial counts.
- `fyrr writer serve` logs why a sync worker's provider host did not start:
  its `event=worker_failed` line ends in `cause=python_unavailable`,
  `sdk_unavailable`, `protocol_mismatch` or `python_failure` after
  `code=provider_invalid` or `code=provider_failure`. A sync worker that
  cannot use its scratch space now reports `scratch_unavailable` instead of
  `restore_working_space_exhausted`.
- On writes, `conditions` must be an object. Any other value, including
  `null`, returns `400 body_invalid` for every key. An empty object is
  equivalent to omitting it. For `delete_where` and `patch_where`, `null`
  is equivalent to omitting the member. A key without `admin` gets
  `403 forbidden` for any non-empty `conditions` object or either non-null
  filter member, even for malformed filters that previously returned
  `400 body_invalid`. Invalid JSON, repeated members, excessive nesting and
  numbers outside the JSON parser's range still return `400 body_invalid`
  before the role check. This now includes a repeated member inside a
  condition before more than 50,000 rows (previously `413 too_many_rows`).
- The writer checks filter bounds while parsing. More than 50,000 conditions
  return `400 condition_invalid`. The 1 MiB row limit also applies to
  `patch_where.set` (`413 row_too_large`). Each condition and `set` gets
  its own nesting budget. A condition of 126 nested arrays now returns
  `400 condition_invalid` instead of `400 body_invalid`, and the parser
  allows two more levels of nesting in `set`.
- **Breaking:** a provider host no longer inherits the writer's whole
  environment. A variable reaches it when its name is on an allow-list for
  Python and the network (`PATH`, `HOME`, `LANG`, `TZ`, `TMPDIR`,
  `VIRTUAL_ENV`, `LD_LIBRARY_PATH`, proxy and CA-bundle variables, and every
  name starting with `LC_` or `PYTHON`, by name alone) or when the host's own
  source references it in `settings` or `scope`. The writer's own
  `FYRR_WORKER_RESULT`, `FYRR_WORKER_MEMORY` and `FYRR_WRITER_EMBEDDING_CAP`
  never pass; see
  [how a provider runs](docs/connectors/authoring.md#how-a-provider-runs).
  Compatibility: give deployment secrets names outside the list. Python and a
  provider's imports must work with the list alone, since the standalone
  workers that list providers or read their metadata have no source; the
  supported way to pass a variable a sync needs, such as `AWS_*`, is a
  reference in a `Secret` field the provider declares (#1113).
- `writer serve` logs a failed maintenance turn with its namespace and the
  closed code of the error: `writer_service event=maintenance_failed
  namespace=NAME code=CODE`, with `cause=CATEGORY` for storage errors as other
  events have.
- [Storage requests](docs/storage-costs.md) drop on vector appends, commit
  receipts and writer status reports. Readers share one verified copy of
  identical small index files within a publication.
- The [write API](docs/http-write.md) keeps the current
  publication when every change in a group is skipped and there is no
  other work to publish. Readers can reuse it and the writer saves two
  storage writes.
- **Breaking:** the configuration refuses the source IDs `container`, `grp` and
  `usr` with "is reserved". They are the first part of reader and container
  tokens that no source scopes, so a source cannot take them.
- **Breaking:** `identity.max_tokens_per_user` is at most 8192. A configuration
  with a larger value fails `config check`; before, there was no upper limit.
- **Breaking:** `identity.stdio_readers` entries must be `usr:<id>` or
  `grp:<id>`, as a key's `readers` are. A literal `<source>:grp:<id>` or
  `container:<source>:<id>` is refused; `grp:<id>` already counts under every
  source with synchronized permissions. A recovery gate serves every literal
  reader of the stdio subject and the API keys; the rows of a source it
  withholds admit no reader until that source's permissions and reconcile reads
  have cleared.
- A caller who may read only part of a segment's indexed rows can search
  fewer vector-index partitions. Past `nprobes`, the walk of a segment now
  also stops once it has taken `nprobes` × (indexed rows ÷ readable
  rows)^`reader.probe_widening` partitions, rounded up (default `0.35`), and
  they hold as many readable rows as the search asks the index for, or all of
  the segment's readable rows if it has fewer; the previous rule still stops
  it where it did. Dense results can change and recall can fall. A pass in
  which this stop cut a walk short is the search's last: it settles a tie at
  the cutoff of its pool by document key instead of growing the pool, and
  counts it in `dense_tie_bound_hits`. Compared with `probe_widening = 1`, a
  query makes no more passes, searches in each segment and pass a prefix of
  the same pass's partitions, and rescores no more vectors; the rows it finds
  can be others, so the pages of the index and documents it reads can differ
  in either direction. Deleted rows the index still holds, state markers and
  rows of a retired source count as indexed rows, so the stop can apply to a
  caller who may read every document. `probe_widening = 1` restores the
  [previous rule](docs/performance.md#callers-who-read-few-rows). The stop does not
  apply to searches with a request filter or in a segment whose indexed rows
  the caller may all read. The reader counts the partitions it searches in
  `fyrr_reader_dense_partitions_searched_total`.
- Every private local directory (local storage root and staging, reader
  mirror, writer scratch, writer embedding cache) is checked by one rule: a
  directory, not a symlink, owned by the process's effective user ID, with no
  group or other permission bits. The mirror and local storage compared the
  real user ID; the embedding cache did not check its owner and did not check
  `embedding.local_cache` itself, and now refuses either, or a configured
  `embedding.local_cache` that is a symlink, with
  `embedding_local_cache_configuration_invalid` before it creates anything in
  it. A writer scratch directory must also give its owner read, write and
  search. A process whose effective user ID differs from the owner of an
  existing local storage root or mirror (for example run as root over a
  user's directory) is now refused: run it as the owner of the data, or change
  the owner before restarting.

- Hybrid search with a full dense candidate list now [normalizes the two
  lanes together](docs/tuning.md#namespaceretrieval). Scores and order can
  change in existing namespaces. The stored weights, raw BM25 scores,
  vector distances and lexical fallback stay the same.
- Requests to `/mcp` and `/v1/` now share one `user_requests_per_minute`
  allowance per API key. A key that uses both can reach `429 rate_limited`
  sooner.
- OpenAPI and the Python and TypeScript clients now distinguish write
  conditions from ordinary filters. Only a condition can use a row reference
  such as `{"row":"price"}` in a comparison. The server already enforced this.
- A source's sync worker starts one Python process less when a kind is due: the
  process that discovers the provider also runs the first kind it reads. Every
  other kind still runs in a process of its own.
- Writes refuse `datetime` attributes with a leap second or a year outside
  0000–9999 in UTC, as filters do. The writer checks stored reconcile listings
  against the connector's ID and count limits before applying deletes.
  OpenAPI and the TypeScript client now describe `readers` on a write row
  as optional but never null, matching the writer.
- The HTTP reader can now return `401` before reading the body on `/mcp`
  and the `/v1/` routes. This covers missing or malformed bearers, API keys
  absent from a current local copy and OIDC tokens rejected by a known,
  fresh signing key. For these requests the reader previously returned
  `413` for an oversized body, `408` for a slow or late body, or `429` or
  `503 busy` for a cancellation. On `/mcp` an unknown key could also get
  `503 storage_unavailable` when storage was unreadable.
  With stale or missing keys, an unknown signing key ID, or a
  published key that the namespace's identity does not bind, the bearer is
  judged after the body as before. A key whose publication reaches the
  reader while its request's body arrives can be refused once with `401`.

- Non-SCIM routes on the writer listener (`/admin/*` and unknown paths) now answer
  `application/json` with `{"error":"<code>"}` (`ErrorBody`) on errors (including
  `Allow: GET` on `405` for `/admin/status`, `WWW-Authenticate: Bearer` on `401`,
  and `Retry-After: 1` on retryable `503`) and `application/json` on `200 GET
  /admin/status`; RFC 7644 SCIM error bodies (`application/scim+json`) are kept for
  `/scim/v2/*` (#1110).
- A `fetch` cursor has a new form: one issued by another release answers `stale_cursor`;
  fetch again without it. A cursor expires after 15 minutes anyway (#1066).
- **Breaking:** a search that gives its execution slot up while it waits for the
  embedding provider, and cannot take a slot back before its deadline, answers
  `408 deadline_exceeded` (MCP `deadline_exceeded`). It answered with its lexical
  results, marked `degraded: ["dense"]`, before.
- **Breaking:** `writer namespace copy` copies a namespace whose rights are synchronized
  (`permissions = "sync"` sources or a directory); it failed with `copy_inputs_unsupported`,
  which is gone. The copy carries the source's member, grant and directory snapshots,
  sealed again with the `identity.encryption_key` of `--to-config`, and opens behind a
  recovery gate (identity contract 3.0 `recovery`, serving head 4.2 `recovering`): it
  serves only the readers that `--to-config` gives its stdio subject and API keys
  literally, no principal of a source or a directory, and no row of a source it
  carried or waits for through the row's readers.
  The gate opens once every read it requires has followed the copy: for each such
  source, a permissions read from the start, whole in one commit, whose container grants
  replace the source's grant set; a complete listing whose deletes all applied; a whole
  members snapshot when the members interval is set; and a Keycloak pull, or a snapshot
  file whose own `built_at` is later than the copy by more than the new
  `identity.directory.max_clock_skew` (default `10m`); a snapshot file's `built_at` was
  ignored before. While
  it waits, a worker starts each permissions read of a source from the start and writes
  its end envelope even when nothing changed, and does not skip an unchanged members
  snapshot or directory pull. `writer status` shows `recovery`: `copied_at`, `required`,
  `cleared`, and each `pending` read with its reason (`awaiting_read`,
  `kind_not_configured`, `not_sync`, `not_configured`, `provider_unavailable`,
  `provider_lacks:<kind>`, `awaiting_confirmation`, `stale_snapshot` with the file's
  `built_at` and the `built_after` it must pass, or `snapshot_unverified` with a `cause`
  when the file is missing or not a regular file, which status does not read). A subject whose every reader the gate
  withholds reads nothing, rather than a retryable error; one that names no reader is
  refused as before. A copy whose `--to-config`
  synchronizes a source through a provider without a permissions read or a listing, or
  makes `fixed` a source whose synchronized rights it carries, fails with the new code
  `copy_source_unsupported`, and the copy prints `origin_scan_seconds`,
  `credentials_not_copied` and `recovery`
  ([#312](https://github.com/fyrr-ai/fyrr/issues/312)).
- `writer namespace recovery confirm --directory` clears a copy's SCIM `directory` entry
  once the identity provider has provisioned the directory again, which no SCIM change
  tells: it prints the directory object and digest it confirmed, and publishes an empty
  directory first when no change arrived since the copy, whose SCIM API starts empty.
  `writer namespace recovery accept-backup-rights` opens the gate with the rights the copy
  carried, for when their reads will not come: a read that followed the copy keeps what it
  read, also an empty grant set, and the gate keeps only `rights_as_of`, `copied_at` and
  `accepted_at`, which `writer status` shows and a later copy keeps. Both fail with the
  new code `recovery_not_pending` when there is nothing to confirm or accept
  ([#312](https://github.com/fyrr-ai/fyrr/issues/312)).
- The first publication of a write API namespace leaves out the index on
  `author`, `project`, `updated_at` or the connector label list when the column
  has no values, and the [content manifest](docs/upgrades.md#compatibility)
  says so. A connector namespace has all four indexes.
- The reader uses document properties verified at publication to choose
  how to look up documents, count them and run lexical searches. A connector
  with one record per document can now use the same shortcuts as API writes.
  Later writes that add records, sources or distinct URIs invalidate the
  corresponding shortcuts.
- The first publication of a write API namespace now builds a single B-tree
  for document lookups. Each document has one record and its URI equals its
  root ID. Existing publications keep their indexes. Connector namespaces
  still build separate record and URI indexes. Upgrade readers before writers
  when running development builds of manifest 6.0. Earlier readers require
  the URI index and refuse the new layout.
- **Breaking:** the content manifest and a prepared envelope record a digest for
  every file (`files[].digest`, `fragments[].files[].digest`): the SHA-256 root of
  a tree over the file's 4 KiB pages. The writer takes it from the bytes it writes,
  so a publication reads no file back for it; `fyrr_writer_file_read_backs_total`
  counts the files it had to read, such as one an earlier process wrote before it
  stopped. A namespace that an unreleased build published before this change
  fails with `publication_invalid`: create it again
  ([#105](https://github.com/fyrr-ai/fyrr/issues/105)).
- `writer restore` refuses with `restore_horizon_expired` a publication a file of
  which is gone: a data or deletion file of its version, or a file of an index it
  keeps. It was published without the file. So does a publication that keeps an
  index Lance recorded no file list for, whose files cannot be checked. The refusal
  comes before any version is written or published: only the lease, which the
  head records, was taken ([#105](https://github.com/fyrr-ai/fyrr/issues/105)).
- `writer restore --missing-head` fails with `head_unrecoverable` when Lance recorded
  no file list for an index of the head's version: its files could not be checked, and
  the version could be published again without one
  ([#105](https://github.com/fyrr-ai/fyrr/issues/105)).
- `writer serve` runs one task per namespace. A directory pull or a maintenance turn of one
  namespace no longer delays the publication of a write to another; maintenance does not
  hold a write that arrives during a turn of another namespace. Publications of the write
  API still run one at a time, oldest accepted write first, and a stop settles every
  namespace before the service exits
  ([#892](https://github.com/fyrr-ai/fyrr/issues/892)).
- **Breaking:** an embedding provider that refuses a call (`400`, `401`, `403`, `404` or
  `422`) is reported with the new code `embedding_provider_refused`, which is not
  retryable. An `exact` search whose text it refuses answers `424` without `Retry-After`
  over HTTP (it was `503 storage_unavailable`) and a tool error with `retryable: false` in
  MCP (it was `storage_unavailable`); a search without `exact` still answers from the
  lexical lane with `degraded: ["dense"]`. A write API request whose texts it refuses
  answers `424` (it was `503 unavailable`), and `writer sync` reports the code (it was
  `embedding_provider_unavailable`). The same request fails again until the
  `[embedding]` endpoint, model or key is fixed. `429` and `5xx` are retried as before
  ([#922](https://github.com/fyrr-ai/fyrr/issues/922)).
- The write API and the writer's administration and SCIM routes read the
  `Authorization` header as the reader does: the scheme `Bearer` in any case
  (`bearer <key>` was `401 unauthorized`), and a request with two
  `Authorization` headers is `401 unauthorized` (the first one was used)
  ([#776](https://github.com/fyrr-ai/fyrr/issues/776)).
- Provider metadata has `revision_orders` (default `true`; `provider_info(revision_orders=...)`
  in the connector SDK 0.1.4). A provider that states `false` never sets `revision_order`:
  within one content read, the change it sends last of a document that was published or
  pending when the read began wins, so such a document sent, deleted and sent again in one
  read stays, and one sent and then deleted is gone. A document the read writes first is
  read as before for the rest of the read. A change with an order from such a provider
  fails its batch (`batch_invalid`). Every bundled
  provider but Google Drive states `false`. A provider that omits it, or states `true`, is
  read as before
  ([#915](https://github.com/fyrr-ai/fyrr/issues/915)).

- The embedding spend limit of the write API (`[embedding] spend` `limit_microusd`) is
  shared by every request of a `writer serve` process, as a reader's queries share
  theirs, instead of starting again with each request. Once it is used up, a write whose
  texts need embedding is answered `503 embedding_spend_limit_exceeded` without
  `Retry-After` (it was `503 unavailable`) until the limit is raised or the process
  starts again ([#922](https://github.com/fyrr-ai/fyrr/issues/922)).

- A filter time whose year in UTC falls outside 0000–9999, also one that only its offset
  moves out, is refused. Lance cannot plan such a time.
  - **Reader:** `400 invalid_argument`, before it reads anything. It answered
    `503 incompatible_index` (before that, `503 storage_unavailable`).
  - **Write API:** `400 condition_invalid` for a condition and `400 filter_invalid` for
    `delete_where` or `patch_where`, when the request arrives. Before, a condition on a new
    document passed with `200` and wrote it. A `delete_where` or `patch_where`, or a condition
    on a stored document, was accepted and then failed the commit at every retry
    (`commit_failed changed_row_scan_failed`), which stuck the namespace.

  ([#399](https://github.com/fyrr-ai/fyrr/issues/399), N129).

- A connector batch that the worker refuses for a reason of its own is reported with that
  code instead of `batch_rejected`: `batch_header_exceeds_limit` for a header longer than a
  batch holds, `batch_rows_exceed_limit` for more entries than a batch holds,
  `duplicate_document_change` for a document twice in a prepared content batch
  ([#903](https://github.com/fyrr-ai/fyrr/issues/903)).

- Write API requests are received, checked and written beside each other while their
  bodies together fit the body limit, instead of one at a time: a small write no longer
  waits for a large one whose texts are embedded. A request that creates a namespace or
  changes its schema is prepared alone. Requests on the same documents are still published in
  the order the writer took them in; others may be published as each is ready
  ([#742](https://github.com/fyrr-ai/fyrr/issues/742)).

- A stored contract is read from its bytes without a tree of the whole document. A field
  written twice is refused, and a data error reports its line and column in the stored
  document ([#739](https://github.com/fyrr-ai/fyrr/issues/739)).

- The Helm chart's reader readiness probe has a timeout of 5 s. A reader pod that stops
  takes connections for 5 s more, then drains its requests for up to 302 s, within a grace
  period of 310 s. `scripts/check-docs` checks the chart's `config` block and its reader port
  ([#755](https://github.com/fyrr-ai/fyrr/issues/755)).
- The Python and TypeScript clients wait at least 150 seconds for the answer to a namespace
  deletion, as the writer answers it after waiting out the namespace lease twice; its
  connection takes the client's timeout. A write is retried after a connect timeout in
  TypeScript too (the default transport reports a connection, TLS included, not made in
  time as `ETIMEDOUT` from `connect`), and a TLS certificate that does not verify is never
  retried in Python either. The Python client refuses a number of seconds for `timeout`, or
  a `max_retries` or `backoff`, out of range when it is made; `None` and an `httpx.Timeout`
  are taken as before ([#774](https://github.com/fyrr-ai/fyrr/issues/774)).

- The `slack` connector renders the text of a conversation window once. It rendered
  it twice, so a typed `&lt;` was indexed as `<`, and a typed `<@U…>` as a mention
  ([#763](https://github.com/fyrr-ai/fyrr/issues/763)).

- Google Drive builds its service-account credentials once per API and derives them per
  user. A user's sessions close after the last content or permission feed read as that
  user, and the full-ID listing's once all its reads end; no run asks for more tokens
  than before. Access facts and the listing are read as before
  ([#765](https://github.com/fyrr-ai/fyrr/issues/765)).

- GitHub's permission and member reads are cut into batches with the SDK's `split_batches`,
  with the same requests in the same order. A member snapshot over the header bytes of one
  part is handed over in several parts of one snapshot, where it failed with
  `github_member_batch_limit`; the worker uses it only once its last part arrives. A review
  takes its place in a conversation by its submission time instead of opening it
  ([#764](https://github.com/fyrr-ai/fyrr/issues/764)).

- A Jira run reads each project, the application-role list, each group named by a holder or
  comment and each project's role catalog once, and once more before it hands anything over;
  one that moved fails the run. A content sync packs its changes with the SDK's
  `ContentBatcher`. A listing's second pass checks an unchanged issue with a reconciled
  search instead of reading it again.
  Permissions are cut with `split_batches`, so a large read is split where it failed with
  `jira_snapshot_envelope_limit`. On the fake with 100 issues: 671 requests per content sync
  before, 432 after; 808 per permissions or members read before, 429 after; 405 per listing
  before, 109 after. A subject in more than 5,000 policy groups no longer fails the whole
  permissions read: the reader refuses that subject alone, by `identity.max_tokens_per_user`
  ([#762](https://github.com/fyrr-ai/fyrr/issues/762)).

- A Notion content sync packs its changes with the SDK's `ContentBatcher`, which builds and
  checks each change once. A second change of a document already in a batch starts the next
  batch, and near `max_bytes` a batch may end one change earlier; a delete the same as the
  last change handed over for that document in the run is not sent again. The Notion client
  reads each answer once, no longer follows redirects and waits at most 10 seconds to
  connect ([#766](https://github.com/fyrr-ai/fyrr/issues/766)).

- `reader.max_response_bytes` counts what each transport sends. A JSON route such as
  `POST /v1/namespaces/{namespace}/query` sends the answer once, so it now keeps every hit
  while its body fits the budget, where it was trimmed at about half of it; an MCP tool
  result, which also carries the answer as text, is sized as before
  ([#745](https://github.com/fyrr-ai/fyrr/issues/745)).

- A local-files source follows a change of its `paths`: adding, removing or reordering a path
  republishes its files under their new IDs and source URIs and deletes the old IDs, where a
  content sync used to fail until the paths were restored
  ([#600](https://github.com/fyrr-ai/fyrr/issues/600)). A file's revision now also hashes its
  source URI, so the first content sync after the upgrade republishes every local file once.
  Their text is unchanged, but each chunk the source's embedding cache no longer holds is
  embedded once more: the cache keeps 256 MiB per namespace and source, about 21,845 chunks of
  1,024 dimensions, and a new container starts without it. With `row_error` set, a change of
  `paths` needs room for the old and new rows together; until there is, the content sync
  reports `source_row_limit` (see [local files](docs/connectors/local-files.md#limits)).

- Maintenance trains a larger model of a vector index with the partition count it chose, on
  a sample of the whole table. A model of 1,024 dimensions whose rows grew past what one step
  can train between two runs, by default about 1,720 partitions, kept the partitions of its
  first write; it now grows to the most that fit. A vector attribute that fewer than half the
  rows hold kept its model; its partitions are now counted by its vectors
  ([#385](https://github.com/fyrr-ai/fyrr/issues/385)). A compaction that rewrote every
  fragment a vector index answered for let Lance train a new model sized by the rows: it
  reset a grown model, and for a column that few rows hold it asked for more partitions than
  vectors, so every later `fyrr writer maintain` failed with `index_build_failed`. A write
  that removed every fragment such an index answered for, by deleting or replacing all its
  rows, failed the same way, and the namespace published nothing more. Both now encode the
  rows against the model the index has. See
  [`dense_partition_rows`](docs/tuning.md).

- `fyrr writer maintain` and the maintenance of `fyrr writer serve` merge a full-text index
  larger than one step (300 MB of files by default) in tiers of segments, one a step, where
  one merge of the whole index passed `writer.maintenance.step_max_duration` as it grew and
  was then skipped. Such an index keeps several segments; documents and scores are those of
  one, except while a segment larger than a step holds documents of rows that are gone. See
  [full-text partitions](docs/performance.md#full-text-partitions).
- Over HTTP, the first `fetch`, full-text, named-vector or `exact` search of a subject
  no longer walks every partition of the vector index: the subject's partition maps are
  built by its first search that probes that index. The index is still opened by the
  first request of a publication that reads rows. Answers do not change.
- Maintenance runs in turns: `fyrr writer serve` gives the namespace lease up at the end of
  a step when a write to any of its namespaces or a schema change waits, and a write so waits
  behind at most one step of its namespace, not behind a run; a run that is late goes first.
  `fyrr writer maintain` gives the lease up between steps from time to time. A crowded index
  is merged first, and the fragments of those merges are joined after it. A run whose version
  cleanup was incomplete no longer records its completion, and goes on. A missing
  attribute index is built first, in a publication of its own. See
  [maintenance and waiting writes](docs/operations.md#maintenance-and-waiting-writes).
- `fyrr writer serve` with the write API maintains idle namespaces even in
  deployments above the 10,000-name HTTP and CLI listing limit. At startup and
  once an hour it lists names in bounded batches, reads each idle head and
  reuses cached manifests. Due namespaces take turns one at a time. What was deleted
  by the last request to a namespace so leaves its retained versions without another one, with
  the defaults in about two days. The namespaces of connector sources are left to the process
  that is configured with them. It needs to list `namespaces/`; where it may not, it logs
  `sweep_failed`. Every `writer serve` of a deployment needs the same `writer.purge_window`. See
  [namespaces nobody writes to](docs/operations.md#namespaces-nobody-writes-to).
- A content or permissions sync reads no envelope of another source, where it read each
  that waited. The first read of a kind of a source, and one whose cursor is lost, reads
  the envelopes of that kind one at a time, and a permissions read that is refused with
  `permission_cursor_lost` after a publication reads none.
- `telemetry.cache` is `cold` when the request read object storage, also if only the head
  or the identity that admit the caller; it was `hot` or `warm` then, and never `cold` in
  an answer with hits. A search without hits reports
  `hot`, with no work, where it reported `cold`.
- A filtered dense search on one-bit codes rescores 1,200 stored vectors, not 300, when
  the filter leaves rows whose compressed distances are flat: those of a query whose own
  neighborhood it excludes. More of their nearest rows are found, and such a query reads up to
  four times the stored vectors
  ([dense search under a request filter](docs/performance.md#dense-search-under-a-request-filter)).
- A text query whose score ties need more than one search reads the keys of its
  candidates once and not with every search, and asks for four times as many rows in
  the next search instead of twice as many. Hits and their order do not change;
  `telemetry.lexical_candidates_fetched` of such a query can.
- The reader sets `LANCE_FLAT_SEARCH_PERCENT_THRESHOLD=5` unless the operator set it, so
  a text query of a subject or a filter that admits 5 to 10 % of the rows reads the
  postings of its terms and not every admitted row. Answers do not change. A query over
  contiguous rows is slower when most other rows hold its words and hardly an admitted
  one does; the operator's value `10` is Lance's default, the former behavior.
- A compaction step of `writer maintain` joins the runs of neighboring fragments that
  fit it, at most 128 fragments, not two, and rewrites up to 64 fragments with deletions
  that fit together. After one that ran out of time, the run goes on with steps of the
  size before, and without joins if one of those runs out of time, too. 64 publications of one row join in one step of the run after the one that
  merged their index segments, not in 32. A run no longer stops at two neighbors that
  Lance does not join. A step is priced with the bytes of
  its data files, for the indexes that are no vector index and for the vectors of a
  multi-vector attribute, so it takes fewer rows than before where those are many. See
  [`step_max_duration`](docs/reader-writer.md).
- Breaking: the receipt sets are gone: `envelope_evidence` of content manifests, the
  `envelope-checkpoint` contract and the objects under `evidence/`. The watermarks of
  the served manifest tell what is taken. `fyrr writer commit --receipt` of an envelope
  that the oldest kept publication or one before it took, and no kept one applied,
  fails with `receipt_expired`, in place of a receipt without a publication. A purge of
  a source deletes, with its envelopes, the data files of theirs that no kept version
  names. Cleanup keeps the envelope at the
  watermark of a source and kind, no complete read besides. A sync reads no envelope
  that is taken.
  What an unreleased build left under `evidence/` stays until the namespace is
  deleted.
- Lance 15.0.0 (from 14.0.3). The text score of a hit in a part
  of the namespace that no index covers yet also counts the records the subject cannot
  read, for one string attribute, as the indexed part does
  ([score statistics](docs/security.md#score-statistics)). A write asks storage for two
  more reads for each segment of the vector index. `contains` with `0.0` also finds `-0.0`
  in an array of floats.
- `contains` and `query_attributes` take an attribute indexed with the `ngram` tokenizer:
  `all` asks for every n-gram of the text that the analyzer keeps
  ([matching tokens](docs/http-search.md#matching-tokens)).
- A build no longer needs `protoc` or `unzip`.
- **Breaking:** a `list_filters` that matches more readable rows than
  `reader.filter_count_max_rows` fails with the new code `scan_limit_exceeded`, which is
  not retryable, instead of `busy`; so does an `aggregate`, over HTTP with `400` and no
  `Retry-After`. `busy` still says that a queue or a budget is full.
- **Breaking:** `metadata.content_version` is gone from the MCP tools, the HTTP API and
  the Python and TypeScript clients, and `lance_version` from `/readyz`,
  `POST /admin/refresh` and `fyrr reader check`: `publication_id` names the version. The
  Lance version stays in what `fyrr writer` prints and in the serving head and the
  content manifests.
- **Breaking:** a namespace created with `write_api.open: true` refuses a write that
  names `readers`, also an empty list, in an upsert, a patch or the `set` of a
  `patch_where`: `400 readers_not_enforced`, for the whole request and with nothing
  written. It dropped them, and every subject that may read saw the row. A client that
  sends them without effect leaves them out; rows with readers belong in a namespace
  that is not open. A `readers` that is no list of strings is `readers_invalid`, as
  before.
- A writer does not write over a stored document of a newer minor than its own, whose
  new fields it would drop: the serving head with its lease, the policy, the identity,
  the content manifest, cursors, the published API keys (also of a newer major),
  directory snapshots, container grants and stored credentials. It fails with the new
  code `newer_release_required` (`503` over HTTP). Readers read a newer minor as
  before. A document that is written again takes the minor of its writer: a policy, and
  the policy, identity and cursors of a copy, kept the one they were read with.
  See [compatibility](docs/upgrades.md#compatibility).
- Readers need nothing of the writer's `inputs` in the identity artifact: an identity
  without them, or with a form of them that a build does not know, is served, and only
  the writer refuses it (`newer_release_required`). `directory` marks an identity that
  holds a published directory read, which a reader with a directory provider requires.
  With a directory provider, readers
  refuse the identity of an unreleased build (`authorization_unavailable`); recreate
  the namespace.
- **Breaking:** `writer.commit.merge_fts_segments` is removed; a configuration that
  sets it fails `config check`. Delete the line: `writer maintain` merges the
  full-text segments, as before.
- Breaking: these keys are gone, and a file that sets one fails `config check`.
  `namespace.retrieval.rescore_depth`: the rescore pool follows its default rule.
  `namespace.retrieval.dense_candidates` and `lexical_candidates`: a query takes 75
  and 200. `[namespace.composition]`: an answer holds as many fused hits as its
  `limit` asks for, so a `limit` of 75 returns up to 75 where `fusion = 50` cut it at
  50, and a reranker with `candidates` above 50 gets them. The fusion of one text
  query ranks the first 50 hits as before. A document below them can now win where a
  reranker or the fusion of several sub-queries takes more than 50 of each. The
  reserved slots `dense` and `lexical` have no successor.
  `embedding.prefix`: put it in front of `roles.document.prefix` and
  `roles.query.prefix`. `embedding.query_cache_max_bytes`: 16 MiB.
  `embedding.max_retries`: 3. The policy and the manifest do not record the removed
  settings, the HTTP API refuses them in `settings` (`settings_invalid`), and the
  schemas and the generated clients follow. The fingerprint of an embedding profile
  changes only where `embedding.prefix` was set: every other namespace keeps its
  vectors in the writer's cache. A namespace of an unreleased build is refused;
  recreate it. See [tuning](docs/tuning.md#namespaceretrieval).
- A write of the HTTP API leaves no envelope ID in a publication and no rejection
  marker: its answer is its receipt, and `fyrr writer commit --receipt` knows none of
  it. When the answer of the head that publishes it is lost, the next try finds that
  publication by its sequence and lease holder, and answers what it did.
- **Breaking: `writer.envelope_max_rows`, `writer.envelope_max_bytes`,
  `writer.commit.group_max_rows` and the table `[writer.backpressure]` are removed**; a
  configuration that sets one fails `config check`. Delete them: their defaults are
  fixed. A connector batch, a part of a permission read and the body of a write request
  hold at most 256 MiB, and a write request at most 50,000 rows
  ([request limits](docs/http-write.md#request-limits)). A publication collects at most
  1,000,000 rows; a permission read, a members snapshot and all that waits for the first
  publication are published whole, as before. A content sync is refused while 1,000
  content envelopes or 16 GiB of content wait, except `--full`, as before.
  `writer.commit.group_max_bytes` stays and may be below 256 MiB: then it also bounds
  the batch, the part and the body, as a small host set `envelope_max_bytes` before. A
  listing or members envelope is measured as its batch arrives, not as it is stored: one
  a little under a small bound can be refused by the committer, as before.
  `writer.document_max_bytes` must be below 256 MiB and the group.
- **Breaking: `reader.max_preparation`, `writer.version_grace`,
  `writer.max_envelope_age` and `writer.commit.lease_ttl` are removed**; a configuration
  that sets one fails `config check`. Delete them: their defaults are fixed. A reader
  prepares a version within 15 minutes, a version stays at least one hour after it
  stopped serving (`writer.purge_window` must exceed that), a pending envelope older
  than 3 days is rejected, and a lease expires one minute after its last renewal. Stop a
  writer that set another `lease_ttl` before a process of this release deletes or copies
  its namespace.
- The `local-files` connector also cuts its batches by bytes. With a bound below 256 MiB
  a batch of 256 short files could be over it, and its sync failed.
- A publication names the newest envelope it took of each source and kind, applied
  or refused, with its sequence: `chains` of the content manifest replaces
  `chain_applied` and `chain_resolved`. An envelope ID states its source, kind,
  sequence and rejection generation, and what is at or below
  the watermark is taken, which a listing alone shows. A lost cursor is made again
  above it, and a read from a cursor below it fails with `cursor_behind`.
  `open_rejections` replaces `rejected_envelope_ids`: at most two rejections of a
  source and kind that no read replaced. `rejected_envelope_ids` of the head, before
  the first content, has the same bound. A commit reads no envelope and no marker for
  what was rejected before: 64 requests after any number of rejections instead of 105
  after one and 116 after twelve. An envelope that was refused before it was applied
  no longer blocks its source when it is lost, and `fyrr writer status` no longer
  fails on a lost older manifest. A namespace with content of an unreleased build is
  refused; recreate those. See [operations](docs/blocked-sources.md#blocked-sources).
- **Breaking: `writer rollback` is removed.** It restored the publication before
  the served one, which after a maintenance, a settings change or a refused write
  has the same documents. Use `writer restore PUBLICATION`; see
  [Restore](docs/backup.md#restore) for how to find the ID.
- **Breaking: `writer directory --snapshot FILE` is removed.** Set
  `provider = "snapshot"` and `snapshot_file` in `[identity.directory]` and run
  `writer sync --directory`; for one publication under another provider, in a
  second file passed with `--config`. The pull publishes the file as it is: its
  `built_at` and `state` are ignored. See
  [identity](docs/identity.md#other-directory-providers).
- **Breaking: `reader.routing` is removed** with the RaBitQ centroid router; a
  configuration that sets it is refused (`config check` fails). A search of the
  vector index compares the query with every partition centroid, as `exact`, the
  default, did. `auto` chose no other way: it needed 8,192 centroids in one index
  segment, and the writer trains at most 4,096. `rabitq` has no replacement. The response
  fields `metadata.telemetry.routing_strategy` and
  `metadata.telemetry.routing_fallback` are gone from the MCP tools, the HTTP API
  and the Python and TypeScript clients.
- **Breaking: these keys are removed**; a file that sets one is refused
  (`config check` fails). Delete them.
  - `identity.oidc.jwks_validity` is always 5 minutes and `jwks_refresh_interval` 5
    seconds, their defaults. Keys are also refused 5 minutes of wall time after their
    fetch, so a process that was frozen or suspended does not trust older ones.
  - `reader.http.authorization_cache_subjects` is always 1024 (the default was 64). The
    128 MiB of the cache are the limit that matters and do not change.
  - `reader.fts_search_chunk` and `writer.fts_partition_memory_mb` only set variables
    that Lance reads: export `LANCE_FTS_SEARCH_CHUNK` to the reader and
    `LANCE_FTS_PARTITION_SIZE` to the writer instead. The reader's line
    `telemetry fts_search=layout` is gone. See
    [tuning](docs/performance.md#full-text-partitions).
  - `reader.memory_headroom_bytes` is always 128 MiB, its default. A file that set less
    raises its budget by the difference: `memory_max_bytes = "768MiB"` with a headroom of
    64 MiB is `memory_max_bytes = "832MiB"`. `memory_max_bytes` must exceed 128 MiB.
  - `reader.sparse_read` is always `masked_scan`, its default: the reader reads the
    stored vectors it rescores with a scan restricted to the candidate rows.
  - `sources[].document_max_bytes`: `writer.document_max_bytes` holds for every source.
  - `sources[].row_warning`, with `row_warning` of the sync report and of the connector
    SDK's `Limits`. `row_error` stays and stops the sync.
  - `settings.window_gap_seconds` of a Slack source is always 300, its default. A source
    that set another value reads its channels again and cuts them anew. A channel of
    more than 100,000 messages cannot be read again (`slack_history_limit`).

- `config check` warns when there are `[[sources]]` and no `embedding.endpoint`.
  The file stays valid: a connector's sections may carry their own vectors.
- Document writes of the HTTP API read the published API keys once at a time: a
  process has at most one read in flight and one waiting. Requests that arrive
  during a read share the next one; until now each made its own, also an
  unauthenticated one. Requests sent one after the other still cost one storage
  request each. A removed key is refused at the next request, as before.
- A document write of the HTTP API goes straight to the committer of the process
  that took it: it stores no envelope and no `_api` cursor, and nothing of it is
  kept for later. It is answered `200` after its publication, as before. One whose
  writer dies before that is never published, and the client repeats it. While
  another process holds the namespace lease a write waits up to 10 minutes and is
  then `503 busy`, with nothing written, instead of `503 outcome_unknown`. Freezing
  a namespace refuses the writes that were accepted and not published. A refused
  write leaves no data file. A process that always has a write for a namespace
  leaves its lease to other processes after 10 seconds. Stop a `fyrr writer serve`
  of an earlier build before this one starts on the same namespace. See
  [HTTP write API](docs/http-write.md).

- `writer restore` is a plain Lance restore under the namespace lease, for a namespace written through the write API only: its
  documents come back with the readers they had then. A namespace of connector
  sources fails with `restore_unsupported`; sync it again or copy a backup back
  with `writer namespace copy`. The restore that rewrote every row with the
  current rights is gone, with its rewind markers (`rejections/restore-*`),
  the `cursor_rewinds` of content manifests and the `restore_sequence` of
  envelopes, rejection markers and cursors. The cursor contract is 2.0; the
  codes `restore_authorization_changed` and `restore_verification_failed` are
  gone. A namespace of an earlier build is not upgraded; recreate it.

- The keys of `members/`, `grants/` and `directory/` objects carry the epoch of
  the lease they are written under, so a late delete of an earlier holder cannot
  hit an object that a later one writes with the same bytes: `grants/`,
  `directory/`, `directory/state-` and a joined `members/` snapshot that of the
  namespace lease (`{epoch}-{hash}`), a worker's `members/` part its source and
  that of the source's members cursor (`{source}-{epoch}-{hash}`). Objects under
  the old keys stay readable.
- `fyrr writer maintain` deletes the `grants/`, `directory/` and `members/`
  objects that no head of the last hour names and, for the
  parts of a members read, no envelope in the log, so these prefixes no longer
  grow with the number of commits. It deletes nothing that the lease of a live
  worker or of a later writer may still name, and no object under an older key.

- An index entry of a content manifest holds the name, UUID and partitions of
  the index. Its `kind` and `column` are gone; Lance records both.

- A namespace's settings are one type. `NamespaceConfig` embeds what the policy
  artifact stores, and each content manifest holds the settings it was built
  with in one `settings` object instead of copying them field by field, so the
  retrieval policy digest is gone and the reader compares the settings
  themselves. The policy writes `fts_positions` and `analyzer` beside the other
  settings in place of `fts`, and the HTTP API's namespace settings and the
  generated clients follow. A namespace of an unreleased build is refused, so
  recreate it.
- `PATCH` and `DELETE /v1/namespaces/{namespace}` answer `{"error":"<code>"}`
  for every status, as the other routes do, not a SCIM error; `DELETE` admits
  the key against the namespace of its path, as `PATCH` does, so a namespace
  written through the API can be deleted over HTTP, and with the write API on an
  unauthenticated `DELETE` of a name that is not a namespace name answers `404
  not_found`, not `401`. Errors of the writer map as on the write route: a
  namespace or storage root of an older build answers `409`
  (`namespace_layout_old`, `storage_root_old`), not `503`, and a `401`
  carries `WWW-Authenticate: Bearer`. The clients no longer read `scimType`.
- One analyzer cuts the text of a namespace for its index, its highlights and
  its excerpts. The keys `fts_stem`, `fts_remove_stop_words`,
  `fts_ascii_folding` and `fts_max_token_length` are gone (a file that sets one
  is refused): use `[namespace.analyzer]` with `language`, `stop_words`,
  `ascii_folding` and `max_token_length`. Its default, the `simple` tokenizer
  with tokens under 40 bytes, is recorded in the policy and the manifest
  (`fts.analyzer`, replacing `tokenizer`, `max_token_length`, `lowercase`,
  `stem`, `remove_stop_words` and `ascii_folding`), so the manifest tells what
  its index does. `fts_positions` stays. A `language` stems and removes its
  stop words; `stop_words = []` with it stems and removes none. The excerpt of a
  hit in a namespace with the default analyzer is now chosen with the tokens of
  the index, not the literal words of the query: a word the index drops (40
  bytes or more) or cuts (at `_`) no longer counts. A namespace of an
  unreleased build is refused; recreate it.
- A permission read that repeats the published rights writes no envelope and
  publishes nothing; its cursor still moves. A document is left out of the read
  when its permission revision is the one its published rows hold, and a
  container grant when it equals the published one; what the read keeps is
  compared in order, so a later change of the same document or container in
  the read is kept. The comparison is made only when nothing of the source
  waits to be published.
- `aggregate` and `list_filters` no longer build the caller's row mask and
  partition map: they read under the permission predicate alone, once. Over
  HTTP a subject's first count over 2,000 rows on a reader without a mirror
  makes 6 storage requests instead of about 300. After a change of rights, on
  stdio too, a count builds no mask; the first `search` or `fetch` that needs
  it builds it within its own deadline. Answers, refusals and limits are
  unchanged.
- A listing (`order` or `order_by` without a query), and with it an export by
  document key, builds no row mask either and scans its rows once, also under a
  filter. Over HTTP a subject's first page of 100 documents over 2,000 rows on a
  reader without a mirror makes 7 storage requests instead of about 300.
- The reader's workers share the dataset its generation opened instead of
  each opening the pinned version again. Each worker still counts its own
  storage reads.
- An explicit `null` for a member of a JSON `query` request that is no tool
  argument (`fields`, `fusion`, `rerank`, `sub_queries`, `query_match`,
  `query_attributes`, `phrase`, `contains`, `boosts`, `group_documents`,
  `caps`), and for `consistency` on `query`, `fetch`, `aggregate` and `recall`,
  now means the default instead of `400 invalid_argument`, as the OpenAPI schema
  says. A required member that is `null` is still refused.
- Each stored contract has one major, whatever a document holds. v0.2.0
  writes and reads content manifest 6.0 (6.1 without the indexes of empty
  metadata columns), policy artifact 5.0, identity artifact 3.0, prepared
  envelope and envelope rejection 6.0, connector cursor 2.0, and serving head
  and history cut 4.2 (a serving head is 4.3 after the first write with an
  `idempotency_key`). It refuses any other major, an older one before it reads the
  document. A manifest always carries `stats`, so the namespace report always has `rows`,
  `logical_bytes` and `first_published_at`, never `null`. A connector batch must have
  `sections[].vector` (a contract 1.3 batch without it is refused). A
  namespace of any earlier build is refused, so recreate it.
- A local put no longer opens a root lock file.
- `fyrr writer commit` holds the content of a source whose permissions
  cursor is lost also when its configuration does not list the source.
  Before, such a committer did not walk that permissions chain and published
  the content.
- An envelope in the log that does not parse blocks only the source whose
  chain names it, which `fyrr writer status` lists in
  `blocked_sources`; the other sources go on publishing. Before, `writer
  commit` and `writer status` failed with `publication_invalid` for every
  source; they still do for an unreadable envelope that no chain names. See
  [operations](docs/blocked-sources.md#blocked-sources).
- A cursor that does not parse blocks only its source, as an unreadable
  envelope does: `fyrr writer status` lists it in `blocked_sources`, the other
  sources go on publishing, and a purge of the source clears it. Before,
  `writer commit` and `writer status` failed with `cursor_invalid` for every
  source, and a purge of the source on local storage failed with
  `publication_invalid`. See [operations](docs/blocked-sources.md#blocked-sources).
- `fyrr writer status` lists in `blocked_sources` a source whose chain a
  publication applied and whose cursor is lost, whether the configuration
  lists the source or not. Before, it did not report a lost permissions cursor
  of a source that the configuration does not list.
- A frozen namespace (`read_only`) still takes connector syncs of permissions
  and members, and commits them, so a revoke is published while it is frozen.
  Content, listings, schema changes and API writes stay refused with
  `namespace_read_only`. See [Freezing a namespace](docs/http-api.md#freezing-a-namespace).
- Content envelopes count only once the cursor write confirmed them, as
  permission envelopes do: a page whose worker died before its cursor write
  never publishes, and the next read redoes it. `blocked_sources` also lists a source whose content chain
  is broken, and the committer logs `telemetry chain=blocked source=SOURCE_ID
  kind=KIND` in place of `telemetry permissions=blocked`. A lost content
  cursor makes a new one that confirms what was published, and the connector
  reads the source again from the start. See
  [operations](docs/blocked-sources.md#blocked-sources).
- A listing (`reconcile`) counts only once the cursor write confirmed it, as
  content and permission envelopes do: one whose worker died before its cursor
  write deletes nothing, and the next listing redoes it. `blocked_sources` also
  lists a source whose listing chain is broken, which holds its listings only,
  and an unreadable listing blocks only its source. A lost listing cursor makes
  a new one that confirms what was published. A listing that an earlier build
  left unpublished is not applied; the next one is. A listing read no longer
  lists and reads the envelope log. See
  [operations](docs/blocked-sources.md#blocked-sources).
- A members read counts only once the cursor write that completes it confirmed
  it, whole or not at all. A worker that died before that write changes no rights,
  and the next read redoes it. A source whose confirmed members envelope does not
  parse, or whose members cursor is lost while one waits, publishes nothing until
  the envelope is put back, or a members read has completed under a new cursor;
  before, an unreadable one failed `writer commit` for every source. A members
  snapshot that an earlier build left unpublished is not applied; the next read
  is. A members read no longer lists and reads the envelope log. See [operations](docs/blocked-sources.md#blocked-sources).
- A permission read is published whole, in one publication, or not at all:
  its roots are written in parts and an envelope without roots ends the read
  and moves the cursor, and the committer writes the rows a read rewrites in
  steps within 1,000,000 rows and `writer.commit.group_max_bytes`. A root
  that does not fit an envelope alone fails the read with
  `permission_root_oversized`. `writer.commit.group_max_bytes` must now hold the
  envelope that ends a read with the largest cursors, about 193 KiB (the
  default is 4 GiB); a configuration with a smaller bound is refused when it
  is loaded. `fyrr writer status` lists the sources whose permission chain is
  broken in `blocked_sources`; a worker fails a permission read with
  `permission_cursor_lost` when the cursor of such a source is missing.
  Cursor objects are internal: never delete, copy or restore them; a lost
  cursor blocks its source until `fyrr writer source purge`. See
  [operations](docs/blocked-sources.md#blocked-sources).
- The excerpt of a hit is chosen with the tokens of the full-text index of its
  namespace, as the lexical lane and `highlights` are. A passage whose only
  match is a stemmed or folded word can be the one returned. See
  [tuning](docs/tuning.md#the-analyzer-of-the-text).
- A namespace created for connectors stores `title`, `team`, `status`,
  `labels` (an array of `string`) and `created_at` (`datetime`) of its
  documents as typed columns, declared with the namespace like the attributes
  of the file, so a filter or `order_by` can use them. `search`, `fetch` and
  `list_filters` return the same fields as before. A connector namespace
  created without the columns is refused: recreate it under a new name with
  v0.2.0 and sync its sources again. The
  `key=value` attributes of a connector document stay in the `attributes`
  column. The `title` has a full-text index, so a query can rank by it with
  `query_attributes`. A namespace or a configuration made by an unreleased build between
  typed attributes (#225) and this change can be refused: one that declares the
  five connector names with exactly their types, one at the limit of declared
  attributes (the five count), or one that sets one of the five to another type.
  See [tuning](docs/tuning.md#namespaceattributes).
- `fyrr config check`, `fyrr config show` and `fyrr writer sync` load only the
  connector providers the configuration's sources name, so they no longer start
  a Python host for every installed provider and finish sooner. `fyrr writer
  providers` and `fyrr config schema` still load every installed provider.
- `fyrr writer status` reports a null `source_reads` entry for a cursor whose namespace,
  source or kind is not its own, which the writer refuses, where it reported that cursor's
  read time.
- The TypeScript client with its default transport takes a `timeoutMs` that is a whole
  number from 1 to 2,147,483,647 and refuses any other at construction with a `RangeError`;
  `nodeTransport` refuses one, without sending or retrying, when called directly. A fraction
  or a value above 2^32 − 1 failed every attempt before sending, and one from 2^31 to
  2^32 − 1 timed out after 1 ms. A transport of your own still gets any `timeoutMs` of at least 1
  ([#625](https://github.com/fyrr-ai/fyrr/issues/625)).
- A namespace opened by its request path that has served no request for one
  `reader.version_check_interval` makes no storage request until the next one,
  which reads the head first and is answered from that read. When the memory
  budget cannot fund a namespace in full, the least recently used namespace
  that serves no request is closed for it. See
  [HTTP JSON API](docs/http-api.md#routes) and
  [Revocation](docs/security.md#revocation).

- **Breaking: a namespace keeps its own index and retrieval settings.**
  `writer namespace create` records the embedding profile (`model`,
  `dimensions`, prefixes, `roles`, `send_dimensions`), the analyzer
  (`namespace.analyzer`, `fts_positions`), the vector index (`dense_rq_bits`,
  `dense_partition_rows`), `retrieval` and the reranker's
  `model`, `candidates`, `weight` and `text_chars` from the configuration file
  in the namespace's policy artifact. The file only supplies
  defaults for a new namespace: a reader or writer whose file differs serves
  the namespace with the settings it was created with, and creating a
  namespace again with other settings fails with `namespace_settings_fixed`.
  Changing a setting means a new namespace; the in-place rebuild or
  republication that followed an edit of these keys is gone. See
  [upgrades](docs/upgrades.md#upgrades).
- `writer serve` no longer takes the cursor lease, or lists the envelopes,
  to find that a kind of a source is not due: it reads the head and the
  kind's cursor, which are read only. Each sync worker reports when its
  source is next due, and the service starts the next worker then, instead
  of once a minute. A change of the served head, which carries rejections,
  makes every source due at the next committer timer tick, as
  before. A permissions or members kind that replaces a rejected read still
  takes the lease to decide.
- The `search` tool description tells agents to search a ticket's title and
  body as two `queries` for task context.
- The software factory guide and the Claude Code plugin tell an agent to
  start a task with one `search` whose two `queries` are the ticket's title
  and body. The agent takes its current ticket from the tracker; fyrr
  supplies the earlier tickets, pull requests and threads around it.
- To use connectors, install this release's `fyrr-connectors`
  wheel with your provider extras in a Python 3.11+ virtual environment (tested
  on 3.11, 3.12, 3.13 and 3.14). Set
  `VIRTUAL_ENV` to its absolute path and run `fyrr writer providers` to verify
  the installation. The full image includes the SDK and bundled providers.
  Commands that run no connector need no Python. Each sync kind runs in a
  fresh Python process; the worker memory limit applies to that process
  separately. Also:
  - A provider that aborts fails its source with `the provider failed`.
  - `PATH`, `VIRTUAL_ENV` and names starting with `PYTHON` or `LD_` are
    reserved names for stored credentials a source references;
    `fyrr config check` refuses them.
  See [how a provider runs](docs/connectors/authoring.md#how-a-provider-runs).
- The Jira connector keeps link targets (`text (url)`, smart cards as their
  URL). Under `permissions = "fixed"` it adds a `links` section with the
  parent and issue links, keys only (`blocks: PROJ-140`). Affected issues are
  republished at their next update, or at the next full rescan and commit;
  `sync --kind content --full` followed by `writer commit` does it at once. See
  [Jira](docs/connectors/jira.md#documents).
- GitHub and Jira comments start with a line naming their author
  (`ada (member):` with GitHub's `author_association`; `Ada Lovelace:`).
  Conversations and issues with comments that still fit `document_max_bytes`
  get a new revision at their next update or rotation (12-hour target) and
  the commit after it;
  `writer sync <source> --kind content --full`, then `writer commit`, does it at once.
- **Revocation latency.** A request no longer reads the serving head from
  storage for its authorization checks. It checks its grants against the
  head the reader's latest version check read
  (`reader.version_check_interval`, 30 s), and reads the head itself only
  when that read is older than two intervals. A warm query then makes no
  storage request instead of two. A published revocation, membership
  change, retired source or deleted namespace now reaches a running reader
  with its next version check, at the latest two intervals (60 s by
  default) after it was published, rather than with its next request.
  `SIGHUP` and `POST /admin/refresh` start a check at once.
- **Breaking: the reader has no clock.** Results change only with a new
  publication: the same query over the same published state returns the same
  result, and nothing disappears on its own. The reader serves the last
  published content, permissions and identity with no validity deadline, so
  while a connector, the directory provider or the writer is down, a revoked
  grant keeps serving until a publication carries the revocation; retire a
  source whose connector stays broken. The writer publishes only on a real
  change: an idle namespace gets no freshness envelope, no directory
  attestation and no publication from the commit timer. A member read whose
  snapshot equals the published one (as a set) moves only its cursor and writes
  no envelope, and so does a permission read that repeats the published
  rights. Removed: the configuration key `identity.validity_deadline` (a
  configuration that sets it is refused; configuration schema 6.0),
  `freshness` in the serving head and `writer status`, the SCIM health proof
  and the directory attestation of `writer serve`, the
  `directory_health_invalid` error, the reader's directory-age,
  identity-age and per-source hiding, `read_at` in the permission and member
  envelope payloads, `built_at` in the identity artifact, the 3.x defaults for
  manifests without `dense_rq_bits` and `dense_partition_rows`, and
  `metadata.hidden_sources` in every MCP response. `writer status`
  now reports `source_reads`: when each `permissions = "sync"` source's
  permissions and members were last read, from the source's cursor state, with
  nulls for a read that never completed. `writer sync --directory` no longer takes `--due`: the
  `writer serve` timer or your scheduler decides when to pull. A pull holds the
  namespace lease from before its read until its publication, so pulls cannot
  publish out of order.
- **Breaking: `reader.version_check` and `reader.per_request_wait` are
  removed** (configuration schema 6.0); a configuration that sets either is
  refused. `reader.version_check_interval` is the one setting. The reader
  always checks on that interval, and a reader that did not run for a
  second or more, such as an environment frozen between requests, runs a
  due check before it answers: requests wait up to 2 s for it. This
  replaces the `per-request` mode, which read the serving head for every
  request; such a reader now reads it at most once per interval and an
  answer can lag a publication by up to one interval. The `off` mode has no
  replacement. `metadata.stale_version` is now set in every reader whenever
  the answer comes from an older version than the head the reader last
  read.
- The reader's mirror reads an index file (`_indices/`: a vector partition, a
  full-text posting list, a scalar index page) of more than 2 MiB in verified
  4 KiB pages as it does a data file, instead of downloading it whole on its
  first read. A cold full-text or vector query fetches only the pages it
  touches; an index file of up to 2 MiB is still downloaded whole.
- The reader's mirror downloads a data file of up to 2 MiB whole on its
  first read instead of in pages. Opening a reader reads the footer, the
  column metadata and the first page of every data file, two or three
  dependent requests each, and warming then downloaded the file anyway.
  Opening a 100,000-row namespace on an empty mirror made 412 storage
  requests instead of 1,044 and took 0.93 s instead of 1.32 s with 25 ms
  per request, and its first search made 7 requests instead of 726. Open
  transfers the small files at once (313 MB instead of 44 MB there), which
  warming would have downloaded moments later; over a slow link the first
  answer can therefore take longer. A small file that does not fit the
  mirror is still read in pages.
- An idle `writer serve` no longer reads the whole publication history at
  every committer tick. With five publications, eight idle ticks made 152 storage
  requests instead of 472, and the manifest reads per tick no longer grow
  with the history.
- Building a subject's admission no longer reads the `source_id` column of
  every data file when no source is hidden (expired or retired); the
  predicate's scalar indexes give the rows. Opening a 100,000-row namespace
  on an empty mirror made 19 storage requests instead of 1,044 and took
  0.42 s instead of 1.32 s with 25 ms per request; its first search took
  446 ms instead of 513 ms. A namespace with fixed grants still reads
  `source_id`, which has no index.
- The reader no longer asks storage for a version manifest its publication
  does not list. Lance looks for a version under its other manifest name
  each time it opens the dataset, once per generation; the mirror now answers
  that miss from the publication's file list. Opening a 100,000-row namespace
  on an empty mirror made 35 fewer storage requests.
- The reader's mirror reads data files of more than 2 MiB in 4 KiB pages: a read
  of part of a data file fetches only the pages it lacks, instead of the whole
  file, and checks each kept page against its digest once per process before
  serving it. The size of a pinned data file is taken from the content manifest
  rather than by downloading the file. Warming still fills every file completely.
- The reader shares one immutable admission per subject between its
  authorization cache and its workers instead of copying it, and the cache
  charges an entry by an estimate of its size rather than 32 bytes per
  readable row. A subject with millions of readable rows is now cached.
- The reader fills its mirror with up to 16 files at once instead of one
  after another and reads the manifest, policy and identity of a publication
  together. When a fill fails for a storage reason and another runs out of
  mirror space in the same batch, the storage failure is the one reported.
- A caller who may read only part of a namespace searches more vector-index
  partitions: nearest first, until they hold as many of the caller's rows as
  `nprobes` partitions of average size hold. Recall of such callers no longer
  drops with their share of the rows; see
  [tuning](docs/performance.md#callers-who-read-few-rows).
- A search with a request filter searches the vector index when that reads
  fewer bytes than the exact scan of the selected rows, and then probes
  partitions until they are expected to hold enough selected rows; see
  [tuning](docs/performance.md#dense-search-under-a-request-filter). A filtered
  selection on the index returns approximate dense candidates, as an
  unfiltered search does.
- A search with a request filter (sources, authors, time range, labels)
  selects its rows from the scalar indexes of both the filter and the
  subject's grants. It no longer reads the filter columns of every row the
  subject may read. Results and authorization are unchanged.
- A query-less `search` (listing by `updated_at`) and `list_filters` select
  their rows through the scalar indexes too, instead of passing the
  subject's rows to Lance as a row mask. Results and authorization are
  unchanged.
- The GitHub connector indexes an issue or PR title as the first line of its
  first section, so title-only words are searchable. Conversations with a body
  get a new revision and are re-embedded as they refresh; run
  `fyrr writer sync github --kind content --full` to do it at once. The title
  counts toward `document_max_bytes`. See
  [GitHub documents](docs/connectors/github.md#documents).
- The Notion and Google Drive connectors index titles. A standalone Notion
  page's title and a Google Doc's file name are the first line of the first
  section; a Sheet's or Slides deck's file name is a section of its own
  before the first one. A word that occurs only in a title is found by
  full-text search. The title counts toward `document_max_bytes`: a page or
  file that was just under the limit is quarantined when it is read again
  and keeps its last good revision until the limit is raised.
- Existing pages and files get their title when next edited; `fyrr writer sync
  <source> --kind content --full` followed by a commit republishes all that
  fit the limit. Going back to an earlier release on the same index is not
  supported for Google Drive: its revision order now includes the rendering,
  so the earlier release would skip edits and deletions of published files.

### Removed

- The reader no longer samples every 100th dense search in the background: the
  `telemetry` events with `recall_*` fields and the metric
  `fyrr_reader_recall_samples_total` are gone. Measure recall with
  [`POST /v1/namespaces/{namespace}/recall`](docs/http-search.md#recall).

### Fixed

- The `bitbucket` connector no longer requests the comments of pull requests
  that have none, so larger repositories fit Bitbucket's hourly request limit.
- The `confluence-dc` connector no longer rejects every page of a real server
  with `confluence_dc_page_invalid`. Confluence labels the rendered view
  `storage`.
- The `imap` connector no longer fails a scan because a message arrives, is read
  or is deleted meanwhile. A folder in constant use never synced. A message
  above 16 MiB is now quarantined, where it stopped the whole folder with
  `imap_literal_limit`.
- The `jira` connector finishes sources of more than about 750 issues. A content
  sync stopped by `--timeout` started over, so issues behind that point never
  arrived, and twelve hours after a complete sync no change, deletion or
  revocation did. It now goes on where it was stopped, and eight issues are read
  at once. A permissions read is still published as a whole: above about 5,000
  issues it needs a [longer timeout](docs/connectors/jira.md#limits).
- The `outlook` connector no longer rejects a whole folder with
  `outlook_visibility_invalid` if Microsoft Graph leaves out the extended
  properties of a message that has no sensitivity, hidden or private flag.
- New mail during a sync no longer fails the `outlook` connector, nor does a new
  event fail `outlook-calendar`. Microsoft Graph then repeats an item on the next
  page. The busier the folder, the fewer permission syncs passed, and a reader
  could lose all messages until the next one.
- An issue, merge request, page, document or article created during a sync no
  longer fails the `gitlab`, `bookstack`, `outline` and `servicenow` connectors.
  The busier and larger the source, the fewer syncs passed.
- With `permissions = "fixed"`, the `gmail`, `google-calendar`, `google-chat`
  and `miro` connectors wait when a
  [quota per minute](docs/connectors/README.md#what-every-connector-does) is used
  up, instead of failing at once. Before, a Gmail label of 100 messages
  never synced.
- One ordinary file or folder no longer stops a whole source: a name with a line
  break, a space at its end or bytes outside UTF-8 and a long path
  (`local-files`), a macOS screenshot (`smb`), a folder that was not scanned yet
  (`nextcloud`) and an Office file that SharePoint rewrites on download
  (`onedrive`, `sharepoint`).
- A file that Microsoft marked as malware no longer stops the whole source of the
  `onedrive` connector or a `sharepoint` library. It is quarantined without a
  download. Before, no change, deletion or revocation arrived while it was there.
- An emptied text file of the `local-files` connector no longer stays searchable
  with its old text.
- A push no longer makes the `github` connector read and publish every file of
  the branch again, at two requests a file. The first sync of a repository with
  some thousand files and a push every hour never finished within GitHub's hourly
  request limit. An empty file is no longer read in every sync either, and a push
  during a content sync no longer fails it.
- A Keycloak directory pull no longer fails because a user is in an organization
  group or because two enabled accounts share a verified address. Until then no
  revocation of the realm landed. A shared address now
  [maps to neither account](docs/identity.md#identitydirectory).
- A Keycloak directory pull no longer fails because the realm lists LDAP users
  that Keycloak does not store. Until then, removed members and disabled users
  of the whole realm kept their access. With *Import Users* off, LDAP users are
  now published. A user whom Keycloak cannot store, such as one of two with the
  same e-mail, is [left out](docs/identity.md#identitydirectory).
- The `jira-dc` connector reads issues from Jira Data Center 10.3 and asks
  Jira to leave out issues with a security level.
- An issue created during a sync no longer fails the `jira-dc` connector. The
  busier the project, the fewer permission syncs passed, and a reader could lose
  all issues until the next one.
- The `dynamics-365` connector sends the OData version headers with its
  identity check, too. Microsoft asks for them on every Dataverse request.
- One ordinary item no longer stops a whole source: an all-day event next to the
  window (`outlook-calendar`), a `~` in a title (`outline`), a closed or pinned
  topic (`discourse`), a hidden description (`jira-dc`), a file uploaded in the
  web portal (`zoom`) and, in `rss`, a date in `-0000` or a zone such as `CET`, a
  long `guid` or a long link.
- A source that changes during every sync no longer fails with
  `unstable_snapshot`. Its deleted documents stayed searchable, and up to 255 of
  its new and changed ones never arrived. A document is now deleted when two
  complete scans both miss it, even if the scans differ otherwise, and changes
  are handed over before the second scan. This concerns every connector except
  `github`, `google-drive`, `jira`, `local-files`, `notion` and `slack`.
- A permission or member sync no longer fails because a document changed between
  its two passes over the source. A document goes to the readers that both passes
  found. Before, a source that changes all the time got no new readers and no
  revocations. The run still fails if a reader has documents in only one of the
  passes. This concerns every connector except `github`, `google-drive`, `jira`
  and `slack`.
- Snapshot connectors now compare update times in UTC. Readers in other time
  zones can receive access to the same revision. Documents previously indexed
  with a nonzero offset get a new revision once. For synchronized access, run
  a content sync followed by a permissions sync to renew those grants.
- A content sync of a `github` source that needs more requests than GitHub allows in
  an hour no longer starts over each time. The first sync of a repository with some
  hundred pull requests, or the one after a long outage, never finished. A sync now
  hands over what it has read on the way and
  [the next one goes on](docs/connectors/github.md#limits), also after a stop at
  `--timeout`, and it leaves requests to the permission reads.
- The `jira` connector no longer finds changes late when its account's time
  zone is not UTC. The first sync of each kind after the upgrade is a full
  rescan.
- One `jira` issue could stop every permissions and members read of its source
  with `jira_published_visibility_stale`: its comment restrictions had changed
  and its new version was quarantined, for example because its comments were
  restricted to three groups. An issue with comments for too many groups is
  now indexed, and nobody reads those comments. Any other quarantined issue
  whose restrictions changed leaves the index until a version can be indexed.
  A source that is stopped already recovers with the next full rescan, within
  12 hours, or with a content sync with `--full`.
- The `jira` connector keeps syncing the other projects of `scope.projects`
  after one of them was deleted or the account may no longer browse it. Once the
  issues of that project had left the index, every sync of the source failed.
- A SCIM PATCH `remove` of `members` or `emails` with a `value` array removes the
  entries it names. It removed the whole list before. Names compare without
  regard to ASCII case, those of emails as the directory compares addresses. An
  empty array, any other `value` that is not null, and an entry without a `value`
  of its own answer `400`. A null `value` still removes the whole list.
- A [SCIM](docs/identity.md#other-directory-providers) change that finds the
  namespace lease busy still returns `503` immediately. It now includes
  `Retry-After: 1`, as do responses to other transient failures. A read
  that finds no namespace and a change refused by a process with
  `writer.serve.committer = false` omit the header.
- The `teams` connector with `permissions = "sync"` accepts channel members
  as Microsoft's examples show them: without a history start or with a null one,
  and with the role `Member` or `Owner`. These readers were refused before. They
  receive access at the next successful permissions sync and commit.
- A deleted channel that stays in `scope.include` by its ID no longer stops a
  `slack` source once its documents are gone. Each sync kind skips a channel
  that it opened before. An ID that it never opened still fails the sync.
- A deleted Help Center section no longer stops the other sections of a `zendesk`
  source. No change or deletion arrived any more, and with
  `permissions = "sync"` nobody could read any of the articles.
- A content sync of a `slack` source that does not fit into `--timeout` no longer
  starts over each time. The first sync of channels with several hundred
  threads, or the one after an outage of some hours, never finished. Now
  [the next sync goes on](docs/connectors/slack.md#documents) where the last one
  was stopped, and a change of `scope` reads only the added channels in full. The
  messages of one channel must still be listed
  [within one `--timeout`](docs/connectors/slack.md#limits).
- A `slack` source no longer loses the earlier part of a conversation of more
  than about an hour for up to 12 hours, and no longer publishes parts of
  a conversation twice if it has more than 32 channels. The first reply to
  a message that is in no document, such as one of a bot with `bots = false`, is
  now found also when it comes late, [usually in half a day, with 64 channels in
  about a day](docs/connectors/slack.md#documents).
- A content sync of a `slack` source reads a thread when it
  [shows something new](docs/connectors/slack.md#documents), and not each time.
  Only the newest 100 threads that it meets are read again in every sync.
  A channel with several hundred threads after its last other message, such as
  those of a bot, took all of `--timeout` in every sync, and old edits and
  deletions were no longer found.
- Permission reads and listings of a `slack` source
  [no longer read every thread](docs/connectors/slack.md#permissions). With
  several hundred threads they never fit into `--timeout`, so with
  `permissions = "sync"` no document could be read, and changes of access and
  deleted messages never arrived.
- If the configuration changes a source to `fixed` or removes it without
  retirement, its stored member and permission reads stop granting access
  at the next commit that applies the configuration or publication of a
  changed directory. The reads stay stored, and `writer status`
  warns `unsynced_source_inputs` with the source in `unsynced_sources`. Rows of
  such a source that carry its synchronized readers are read by no one until
  they are published again or the source is retired
  ([configuration](docs/configuration.md#sources)).
- The reader decodes OIDC signing keys when it fetches them. While the trusted
  key set holds no key that can verify a token, `/readyz` answers 503 instead
  of 200, and a request whose token passes the header checks gets
  `503 authorization_unavailable` instead of 401. When keys are fetched and
  how long they are trusted do not change.
- A section with readers of its own keeps only those its document's readers
  name in the first publication of a connector namespace too, as in every
  later one. The first publication stored the section's readers as stated.
  Rows an earlier build stored that way keep those readers until the
  document's content gets a new revision or a permission envelope with another
  revision arrives: a redelivered content revision and an unchanged permission
  revision are skipped, and `writer namespace copy` and `writer restore` carry
  rows as stored. To apply the rule to every row, [publish a fresh
  namespace alongside the old one](docs/upgrades.md#upgrades). Sync the
  sources, commit and verify the new namespace before switching readers.
- When the namespace was deleted, or deleted and created again, while several
  of the reader's head reads were in flight, the read that ended last decided:
  until the head aged out, the reader could hold the deleted namespace's head
  or keep the new one out, and within one incarnation an older head could
  replace a newer one. The reader now holds a head only when no overlapping
  read saw another incarnation or no head. A read that leaves both reads the
  head once more; if that read leaves both too, the request answers
  `503 storage_unavailable`. A head read that saw an older head than one the
  reader already has now returns the newer one instead of the older head or
  `503 storage_unavailable`. A request is answered from the held head only
  where it was before, so a publication is never seen later than before.
- Over HTTP, a `fetch` cursor worked for every subject of one principal, so the
  new secret of a rotated API key continued the earlier secret's cursors. It is
  now `stale_cursor`, as is an HTTP cursor issued by an earlier build. Fetch the
  first page again. Stdio cursors are unchanged.
- The example provider `markdown-dir` sends a file that was renamed, copied or put
  back with an older modification time. No content sync sent such a file before, so
  the text of a renamed one was gone from the index after the next listing.
- The connector SDK testkit accepts nullable `anyOf` in schemas with secret
  fields. It reports the location of unsupported forms such as other
  `anyOf` branches, `$anchor`, `$dynamicAnchor`, a nested `$id` or a `%` in
  a `$ref`. The testkit checks optional fields even when omitted and stops
  after 4,096 visits. The writer walks only fields present in the supplied
  value and allows 4,096 visits plus 16 per JSON node in that value. A
  schema can therefore fail the testkit even if a particular source runs.
- Restoring an older publication keeps the order of attributes added since
  that publication. Previously, a concurrent API write could silently swap
  values between attributes of the same type. If a queued write encounters
  a different column order, the API returns 503 so the client can retry.
  This does not repair previously written values.
- The write API refuses a body, or a `patch_where`, that is a JSON list
  (`400 body_invalid`), as the documentation states: the body is one object. Before,
  a list was read as the fields of the request in their order, so `[null,[],["a"]]`
  deleted `a` and `[]` was `400 empty_request`.
- The write API refuses a body in which an object, at any depth, names a member
  twice (`400 body_invalid`), as the reader's JSON routes refuse one. Before, a
  row or the settings kept the last of the repeated members, so
  `{"id":"a","text":"t","text":"u"}` was written with the text `u`.
- A content batch whose Arrow schema names a field twice, at the top or inside
  `sections`, is refused (`batch_rejected`, `field … appears twice`). Before, the writer
  read the first column of that name and ignored the other, which another reader of the
  same batch could take instead.
- The connector SDK's `check_document_changes` and `testkit.run_sync` refuse such a batch
  too, with the same `field … appears twice`, so a provider's own tests catch it. Before,
  they accepted a repeated top-level field that matched the contract, and a repeated
  field inside `sections` failed with pyarrow's own error.
- `fyrr writer source purge` deletes every envelope of the source that does not parse,
  also an older one behind another unreadable envelope of the same chain, which the
  chain no longer names: it finds them by the source their ID states. Before, such an
  envelope was left behind, and `fyrr writer commit` and `fyrr writer status` then failed
  with `publication_invalid` for the whole namespace until it was deleted by hand
  ([#966](https://github.com/fyrr-ai/fyrr/issues/966)).
- A Notion wiki that contains a database no longer stops its source with
  `notion_response_invalid`. The database is read like one on a page.
- Two ordinary shared drives no longer stop every permission sync of the
  `google-drive` connector, and with it every revocation: one whose first member
  by address cannot edit it, and one of another organization. In the first, file
  permissions are now [asked for as a manager or an editor](docs/connectors/google-drive.md#permissions);
  the second has no members for fyrr.
- The Notion connector publishes the pages beneath a synced block when a copy of that block
  comes before it on the same page: a content sync that renders the page found them only
  by search before ([#934](https://github.com/fyrr-ai/fyrr/issues/934)).

- A write API request whose publication fails for a reason no retry passes, one answered
  without `Retry-After`, is answered at once instead of tried every 500 ms until its
  deadline. A storage read that fails while the first publication of connectors is checked
  fails that commit, which is tried again, instead of rejecting every content envelope
  ([#906](https://github.com/fyrr-ai/fyrr/issues/906)).

- A delete is never quarantined for its size, from a connector or the write API: it
  carries only an ID.

- The connector SDK's batch splitter no longer refuses a resume whose start cursor is
  longer than the cursors it emits when the entries left fit the final part together: they
  go out as that part, as before the split of Drive and Jira snapshots
  ([#399](https://github.com/fyrr-ai/fyrr/issues/399), N98).

- The reader keeps serving after a failed accept, where it used to exit with
  `transport_unavailable`. A peer that left before its accept is skipped; any other error,
  such as running out of file descriptors, is logged as `telemetry listener=accept_failed`
  and retried after one second. The metrics and administration listeners share the same
  accept loop ([#768](https://github.com/fyrr-ai/fyrr/issues/768)).

- A client that is still sending a large body gets the answer of a refusal (`401`,
  `403`, `413`, `415`, the write API's `503 busy`) instead of a reset connection or a
  broken pipe: the listener reads and drops the rest of the body for up to
  [30 seconds](docs/http-api.md#limits). A client that sends
  `Expect: 100-continue` still has to wait for the answer before it sends.

- One deleted issue no longer stops a `github` source. GitHub answers 410 for it, which
  failed every listing and permissions pass and in time the content pass. Its document is
  now removed, and until then the next permissions pass leaves it without readers. A push to
  the repository while a pull request is read no longer fails the content pass.
- A GitHub permission pass reads each repository's collaborator list as one consistent
  snapshot: GitHub pages it by offset, so a change between two pages could shift it. The
  list is read again until two reads agree; if none of four do, the pass fails with
  `github_acl_snapshot_unstable` and the last good grants stay
  ([GitHub](docs/connectors/github.md#permissions)).
- Permission reads and complete listings of a `github` source no longer ask for each
  issue and pull request: the repository's list already names them. With some hundred
  pull requests these reads could use up GitHub's hourly limit and never finish, and
  nobody could read a source with `permissions = "sync"`. A push while they run no
  longer makes them fail. A collaborator who joins during a permission read gets access
  with the next one.
- A row of a multi-vector attribute counts as its vectors, not as one. A request of several
  queries reserves memory for the rows it may rescore at the longest list a row of the
  attribute has held, which each publication now records (`longest_lists`), where rows of
  long lists passed its claim. While a query of it scans rows flat, it also reserves what
  that scan holds at once; such a scan reads batches of about 1 MiB of vectors (at most
  1,024), one ahead. The encode and copy steps of maintenance count the vectors
  of the fragments they take, as compaction does, and a copy step joins neighboring
  segments by their vectors, where a step of long lists ran past
  `writer.maintenance.step_max_duration`.
- Documents of many records with many readers or containers stop no commit. A listing is
  compared with them in batches that fit in memory one by one, and what a permissions
  read or a purge rewrites of them is read and written in steps whose columns hold at
  most 1.5 GiB: each failed, at every try, past 2 GiB. A sync splits a page of them,
  where the worker ended, and quarantines a document that is over that alone
  (`document_oversized`); a write request that is over it is refused
  (`413 request_too_large`).
- A content sync counts only the content of its own source toward the 1,000 envelopes or
  16 GiB that may wait (`content_backpressure`). A source whose content waits, as while
  its rejected permissions read is not replaced, stopped the content syncs of all.
- A write that creates a namespace over objects that a deleted one left is
  `409 namespace_not_empty`, whatever the objects are. It was `503 unavailable` with
  `Retry-After` for ever, unless they were envelopes. While the deletion runs it is
  `503 unavailable`, as before.
- `DELETE /v1/namespaces/{namespace}` on a store without conditional delete is
  `409 conditional_delete_unsupported`, not `503 unavailable` with `Retry-After`.
- `fyrr writer namespace delete` ends with `namespace_deleting` (over HTTP
  `409 namespace_not_empty`) when a listed object is not removed by a delete, as the
  folder marker `x/` on S3. It listed and deleted it without end.
- A permissions read that changes nothing writes its cursor once less.
- A source with `permissions = "sync"` whose content sync is stopped at
  `--timeout`, or whose worker crashes, still has its permissions and members
  read: `fyrr writer sync` starts one more worker for them at once, and
  `fyrr writer serve` reads them first when it retries the source. Before, they
  waited until a content sync finished in time.
- A commit of many small connector envelopes with distinct documents takes time in
  proportion to them, not to their square: what they change is read back in one scan for
  1,000 documents of a source, not one for each envelope, and those of a group are one
  change of the table. A publication group collects at most 1,000 envelopes, but for a
  unit that is published whole, so that permissions wait for no larger one.
- A listing with `rerank` is `400 invalid_argument`, as one with `boosts` or `caps` is,
  unless it sets `enabled` to `false`. The reranker was ignored.
- `contains_any`, `contains_all` and `contains_none` take `-0.0` and `0.0` of an array
  of floats for one value, as `contains` does.
- The schemas say that the `dimensions` of a vector attribute are a multiple of 8 from 8,
  as the server does.
- `queries` and `sub_queries` claim memory for the largest `dimensions` of the vector
  attributes they name, when those are above the built-in vector's.
- A namespace that failed to open is not closed in place of an idle one when memory or
  mirror room is wanted. It freed neither, and the request waited up to 5 s.
- `fyrr writer maintain` keeps the parts of a listing over 3 days old until its last one
  is applied, and a listing of which a part is gone is rejected
  (`listing_rewind_required`) and read again. It was taken without its deletes, so a
  document that the source no longer has stayed readable until the next listing.
  What replaces a rejected listing is read with no cursor, from its part 0; a worker
  refuses a listing that starts with no cursor at another part, and a part that does not
  follow the one before it in the same read.
- A write of the write API whose data file cannot be read is no longer `409 rejected`,
  which a data file now gets only when it is gone or is not the one written. When the
  first read of its publication fails, the write alone is `503 unavailable` and the
  writes beside it are published; when a later one fails, the publication of all of them
  is tried again, as after any other storage error.
- A listing no longer deletes a document that a content read delivered again in the
  served revision, or in one that was quarantined, after the listing was read and before
  it was committed, unless `writer maintain` has deleted the publication it was read
  against.
- `writer namespace create` refuses what the HTTP API refuses (`settings_invalid`): a
  namespace of the write API whose `text_attribute` is `id`, the key of a row, or that
  declares an attribute `id`. Every upsert to the first was `400 text_missing`, and no
  row could set the second. A namespace that has either works as before.
- A request that creates a namespace with `settings.rerank` on a process without
  `[namespace.rerank]` is `400 settings_invalid`, not `503 unavailable` at every repeat.
- The HTTP API answers a serving head or a policy that is damaged or of a newer major
  with `503 unavailable` on every write route. `PATCH` and `DELETE` of a namespace
  answered `400 settings_invalid`.
- `schemas/openapi.json` says that the bodies of `query`, `fetch`, `aggregate` and
  `recall` take no other members (`additionalProperties: false`), as the server does.
- `upserted`, `deleted`, `patched` and `skipped` of a conditional write are what its
  publication applied. They were counted in the newest head: a change that another
  publication overwrote meanwhile was counted as skipped, and one whose condition was
  not met as applied when `patch_where` or `delete_where` wrote its document. A
  conditional write makes 5 fewer storage requests.
- `fyrr reader search` works with `[reader.http]` in the file: it searches as
  `identity.stdio_user`, as `reader serve` without HTTP does. It always ended with
  `authorization_unavailable`.
- Maintenance no longer removes the text of documents whose readers were not read
  yet. In the first sync of a large source with `permissions = "sync"`, that hit
  every document published before the permissions. With `google-drive` and
  `notion` such documents stayed missing. To get them back, run
  `fyrr writer sync SOURCE --kind content --full` once.
- After a purge of a source an idle tick of `fyrr writer serve` looks for late envelopes
  of it by their names. It read every envelope of the log for that, each tick.
- A `429` of `POST /admin/refresh` says `Retry-After: 5`, its own window, not 60.
- An archived Jira issue no longer fails every listing of a source with
  `scope.projects` (`jira_listing_search_lag`, which is gone). Search does not
  return it while a direct read still does; the listing now deletes it, as it
  does for `scope.jql`, and the other deletions with it. A restored issue returns
  with the first content sync or 12-hour rescan whose search finds it.

- A delete ends the rights of its document. A document that a source with
  `permissions = "sync"` deletes and delivers again, as news or from an older log
  (`--full`, a copy, a refused envelope, a lost cursor), came back with the
  readers it had; it is now hidden until a permissions read published after its
  delete names readers, as a new document is. A document deleted by an earlier
  build keeps the readers of its marker until it is deleted again.

- A delivery of a document as it was served, when the document is deleted,
  replaced or purged by the time it is applied, no longer fails the commit of
  every source with `changed_rows_invalid`: the delivery is refused, and the
  next read brings the document back. Nor does such a delivery fail the commit
  when later reads in it replace the document and bring its revision back.

- A source that delivers one revision of a document with different row counts
  no longer fails the commit of every source with `changed_rows_invalid`. A
  delivery of the revision that is served is skipped, whatever its rows, as it
  already was when the revision was published before; after another revision or
  a delete, the last delivery is applied. Before the first publication such
  deliveries had the content of every source rejected at each commit.

- The configuration refuses an S3 `storage.uri` that fyrr and Lance read as two
  different prefixes: one with a `.`, `..` or empty segment, or with a character
  other than ASCII letters, digits, spaces and `!$&'()+,-.:;=@_` (so also one
  with percent-encoding, `?` or `#`). No namespace could be published to such a
  prefix, and what a command left of it could lie inside another namespace's
  storage.

- A refused `writer restore` publishes nothing, as documented: after an
  interrupted commit it published the recovery of the served version first.

- A fetch cursor belongs to one incarnation of its namespace. One issued before
  a namespace was deleted and created again answered with text of the new
  namespace at the same Lance version; it is now `stale_cursor`. A cursor
  issued by an earlier build is `stale_cursor` too; fetch the first page again.

- On local storage, a read of an object whose directory another process created
  at that moment failed as `storage_unavailable`: two sources that sync for the
  first time in a namespace could fail one of them. The object is now missing,
  as it was when the read looked.

- An envelope that a commit refuses while it applies it (a revision conflict,
  also of one document of several) is rejected only: the manifest no longer
  lists it in `envelope_ids` too.
- `fyrr writer commit --receipt` answers `receipt_unpublished` for an envelope
  that a publication rejected, also one that publication lists as applied and
  as rejected, such as a revision conflict. It succeeded before,
  while the manifest was retained and after maintenance deleted it.
  "Applied" means applied and rejected by none, as the committer reads it.

- Excerpt highlights mark only whole tokens of the record. With a tokenizer
  other than `simple`, an excerpt whose edge cut a token could mark part of
  it: with `whitespace`, an excerpt ending at the `-` of `cat-dog` marked
  `cat`. The cut was judged by alphanumeric characters; it is now judged by
  the namespace's tokenizer.

- A listing of several parts is applied whole or not at all. When a commit
  rejects one of its parts (`envelope_expired`, for example), it rejects the
  others with it (`listing_rewind_required`), also one that lands later, and the
  worker lists again; documents were deleted by the parts left. A commit takes
  the parts of a listing that wait together, not one per publication. A listing
  is judged for its age and bounds with its first part: one a publication applied
  a part of is finished, also after a crash between its deletes.

- Of the complete listings of a source that wait for a commit only the newest
  that is whole and not rejected deletes documents; the older ones are resolved
  without deleting, also one that a crash stopped between its deletes. An older
  listing deleted a document that a newer one named again.

- A commit rejects no content or listing past an older one of its source that
  waits. Content held back by a permissions read that the same commit rejects is
  judged once the read is replaced, and before the first content a read that found
  nothing is rejected with a later one of its source and read again with it.
  While only held-back content waits, a commit takes no lease and writes nothing.
  Content of a retired source is never held back: the next commit rejects it.

- Before the first content of a namespace, members snapshots and content reads
  that found nothing, over the rows or bytes of one commit group, or a waiting
  listing, no longer keep a newer snapshot, or content that only deletes, from
  being committed: every commit takes all the snapshots that wait, and assembles
  the newest of each source without reading the envelope log again. A content
  read that found nothing waits with them, and commits beside it write nothing.
  A commit reads each rejection marker once.
- A root whose rows are over 1,000,000 or
  `writer.commit.group_max_bytes` no longer fails `fyrr writer restore` or the commit of a
  content change that replaces it with `envelope_bounds_invalid`, nor does the
  commit of more deletes than a group holds before the first content: the
  rows are written in steps within those bounds, in one publication, as a
  permission read's are, the rows of a write API request too. A patch is
  refused (`envelope_bounds_exceeded`, `409 rejected` on the write API) only
  when the stored rows it loads are over the bounds of a group; rewritten
  rows that grow past them now publish in steps.
- A serving reader no longer turns its generation cold when a second
  subject's admission is built. The roots of the vector index grow a little
  after their first searches, and each admission compared that new size with
  the reservation again; at 3,000,000 rows the second one found 143 KB too
  little and every dense query after it scanned all rows exactly.
- The TypeScript client treated a write with an empty `conditions` object as a
  conditional one and never repeated it after a lost connection; the Python
  client and the server read it as no conditions. All three now agree: only a
  non-empty `conditions` stops the retry of a write.
- A GitHub issue, PR or file the connector contract rejects no longer stalls
  the content sync: display values are fitted (control characters to spaces,
  cut to 1,024 bytes, at most 32 labels), anything still rejected is
  quarantined, and the sync continues. Valid documents keep their revision.
- `fyrr reader search` accepts a query that starts with `-`, such as an issue
  title; put `--` before a query that is exactly an option name.
- A sync worker no longer reads every publication manifest the namespace ever
  wrote: the newest one is enough.
- `fyrr writer maintain` deletes the publication manifests outside
  `writer.purge_window`, so these no longer grow with the number of commits. The oldest manifest it
  keeps is recorded first in the `history-cut` object; a walk of the history
  ends there, and a manifest missing anywhere else is `publication_invalid`.
- `fyrr writer maintain` also deletes the policy and identity generations
  older than any generation the serving head or a retained publication names,
  so `policy/` and `identity/` no longer grow with the number of commits.

- The HTTP reader answers an API key `503 storage_unavailable`, no longer
  `503 authorization_unavailable`, when storage cannot be read while the key is
  admitted, as when the published keys cannot be read. An OIDC user still gets
  `authorization_unavailable`, the same for every namespace name.

### Security

- A reader that opens a namespace for the first time refuses it when the namespace was
  deleted and created again meanwhile, as a running reader does: `reader serve`, `search`,
  `check` and `prewarm` end with `preparation_superseded`, an HTTP request that names the
  namespace is `503 authorization_unavailable` and the next one opens the new namespace.
  It could answer with the rows of the new one under the policy of the old one, for up to
  two `reader.version_check_interval`s. An open reads the serving head once more. A
  running reader switches to the version it prepared also when a newer one was published
  meanwhile, which it takes a second later; it discarded it and started over.
- A row mask that a reader builds for a namespace is used for no other namespace created
  at the same place: a build still running when the namespace was deleted and created
  again could give its subject rows of the new one that it may not read, on a reader
  without memory for partition maps.
- The README, quickstart and software factory guide no longer store
  `FYRR_IDENTITY_KEY` in Claude Code's settings: they add the reader
  without `-e` and start Claude Code from a shell with the key exported.
  If you added fyrr with `-e FYRR_IDENTITY_KEY=...`, remove it and add it
  again as the updated docs show: after the README or quickstart, run
  `claude mcp remove fyrr --scope user`; after the software factory guide,
  run `claude mcp remove fyrr --scope local` in each project where you
  added it.

## [0.1.1] - 2026-11-19

### Added

- Releases carry `linux-aarch64` binaries next to `linux-x86_64`, and the
  `fyrr` and `fyrr-reader` images are published for `linux/amd64` and
  `linux/arm64` under one tag.

### Changed

- Release binaries and image archives carry their platform in the file
  name, for example `fyrr-image-<version>-linux-x86_64.tar.gz`. Each
  platform has its own `manifest-<platform>.txt`; `manifest.txt` lists the
  platforms.

## [0.1.0] - 2026-11-18

### Changed

- Local storage (`file://`) no longer serializes every write through one
  lock on the storage root. Creating an object takes no lock, replacing or
  removing one locks only that object, and nothing is flushed under a lock,
  so a busy disk no longer fails `writer sync` with `storage_unavailable` or
  `sync_lease_lost`. Each write is tagged with 128 random bits instead of a
  number from a counter on `.fyrr-storage.lock`, and stages in
  `.fyrr-storage.stage.d/`. Existing roots need no migration: the first
  write of this release removes the counter, and objects keep the tags they
  have. Earlier releases then refuse to write to that root, so upgrade every
  process that writes to it together; going back to an earlier release is
  not supported.
- Reader concurrency defaults to eight independent requests (configuration
  schema 5.0). Pin `reader.concurrency = 2` for the previous limit; memory sizing
  accounts for 64 bytes per physical row per prepared reader plus shared caches.

- Default fusion weights favour the dense lane more (dense_weight 0.5,
  lexical_candidates 200). Configuration schema 4.0 records the new defaults;
  dense candidates and rescoring are unchanged. Existing publications retain
  their policy digest: pin `dense_weight = 0.25` and `lexical_candidates = 50`
  to keep it, or run `fyrr writer commit` with the new settings before starting
  readers that use them. A policy mismatch is refused with `incompatible_index`.
- MCP contract 3.0 removes query embedding cache-hit and provider-call
  counters and provider-stage timing from responses to prevent disclosure of
  shared cache activity; search responses also suppress explicit durations.

### Fixed

- **A late head read is not used for authorization.** When a check waited for
  a shared head read that storage answered after more than two version-check
  intervals, the check was served with the head as it was when the read
  began, so a revocation published meanwhile could be missed for longer than
  the documented two intervals. Such a read now fails the checks that waited
  for it with `authorization_unavailable`, and the next check reads again.
  If the reader answers so persistently, storage takes longer than two
  intervals to return the head: raise `reader.version_check_interval`.
- Prepared sync timeout errors name the elapsed worker limit and `--timeout`,
  including deadline exhaustion during cleanup. Deployment guidance covers
  larger initial loads, durable envelopes, source leases and vector-cache reuse.

- Local-file extraction replaces NUL and other non-whitespace C0 controls with
  spaces instead of quarantining otherwise valid UTF-8 text. Raw-byte source
  revisions remain unchanged.

### Added

- A controlled reader-memory investigation and offline replay driver. Four
  fresh-process runs at 2304/1536/1536/2304 MiB returned identical ranks and scores
  for all 250 queries; the report retains the original Lambda uncertainty.

- Opt-in ObjectStore boundary diagnostics in a private JSONL file, including
  hashed keys, fixed error codes, latency, and observed S3 HTTP status/retries.
  Native transport facts that the boundary cannot observe remain null.

- MCP tools `search`, `fetch` and `list_filters`, served over stdio for one
  user or over Streamable HTTP with per-user OIDC tokens.
- Permission-aware hybrid retrieval: full-text and vector candidates are
  generated only from rows the caller may read, fused, grouped per document
  and optionally reranked.
- Fail-closed authorization: missing or malformed policy or identity refuses
  the request with `authorization_unavailable`, sources whose permission
  reads stop succeeding are hidden at their freshness deadline, and the
  reader rechecks live authorization before returning any result or error.
- Publication on S3: per-source sync into durable prepared batches, a single
  committer, immutable Lance publications switched atomically, restore and
  rollback that never revive revoked grants, retention and purge.
- Local storage for a single host: `storage.uri = "file:///absolute/path"`
  keeps the namespace in a private directory, with the same conditional
  writes, leases and publications as on S3, and runs the quickstart without
  Docker (`examples/quickstart/fyrr.toml`).
- Two builds of one binary: the full build (writer and reader, embedded
  Python for connectors) and the reader-only build (no Python).
- Python connector SDK `fyrr-connectors` 0.1.0 with bundled providers for
  local files, Google Drive, Notion, GitHub, Slack and Jira, and an example
  third-party provider.
- Directory sync from Keycloak, SCIM or a snapshot file, or operator-managed
  identities without a directory (`provider = "none"`).
- Container images for both builds, generated JSON Schemas and contract
  fixtures, and `scripts/ci`, which checks the reference documentation
  against the binaries.

[Unreleased]: https://github.com/fyrr-ai/fyrr/compare/v0.2.1...HEAD
[0.2.1]: https://github.com/fyrr-ai/fyrr/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/fyrr-ai/fyrr/compare/v0.1.1...v0.2.0
[0.1.1]: https://github.com/fyrr-ai/fyrr/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/fyrr-ai/fyrr/releases/tag/v0.1.0
