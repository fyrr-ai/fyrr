<p align="center">
  <a href="https://fyrr.dev"><img src="docs/assets/banner.png" alt="fyrr: serverless context layer for software factories and AI agents. No database. Just a bucket. The logo over a dithered sea chart of knowledge islands named after the apps it indexes." width="100%"></a>
</p>

<p align="center"><b>Blazing-fast, serverless context layer for software factories and AI agents. No database. Just a bucket.</b></p>

<p align="center">
  <a href="https://fyrr.dev">Website</a> ·
  <a href="https://fyrr.dev/docs/quickstart">Docs</a> ·
  <a href="https://fyrr.dev/use-cases">Use cases</a> ·
  <a href="https://fyrr.dev/compare">Compare</a> ·
  <a href="CHANGELOG.md">Changelog</a>
</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-blue.svg" alt="License: Apache-2.0"></a>
  <a href="rust-toolchain.toml"><img src="https://img.shields.io/badge/rust-1.100%2B-orange.svg" alt="Rust 1.100+"></a>
</p>

> **Pre-1.0.** Some connectors are [checked daily](docs/connectors/README.md) against real
> services, the others only against synthetic APIs.

## For coding agents

**Coding agents know your code. fyrr gives them everything else.** An agent
that writes code on its own sees only the repository. It does not know why
the ticket exists, what the team agreed in chat or what was already tried.
fyrr lets it look that up.

- **Understand: it reads the ticket and the discussion first.** Before it
  writes code, the agent searches your tickets, chats, pull requests and docs
  for what was asked, agreed and already tried
  ([MCP tools](docs/mcp-tools.md)).
- **Scale: run as many agents as you like.** Every agent searches the same
  index straight from your S3 bucket. There is no server to grow when you add
  more agents ([topology](docs/deployment.md#topology)).
- **Protect: each agent sees only what it needs.** Let bug-fixing agents read
  engineering docs and nothing else. If a malicious issue tricks one into
  looking for salaries, it finds nothing ([security](docs/security.md)).
- **Trace: see what the agent had read.** Every search result says which
  version of your knowledge it came from. When a change goes wrong, you can
  check what the agent knew.

A software factory is a set of coding agents that turn tickets into pull
requests with nobody watching each step.
[Set one up with fyrr](docs/software-factory.md).

## For people and their AI

**Ask the whole company. Without asking the whole company.** The same context
layer answers the AI apps your people already use. Everyone asks in their own
words and gets only what they are allowed to read.

- **Find: works in the AI you already use.** Plug fyrr into Claude, Cursor or
  any MCP app. Ask there, and it searches your docs, chats, tickets and code
  over stdio or Streamable HTTP ([MCP tools](docs/mcp-tools.md)).
- **Protect: only what each person may read.** fyrr syncs each document's
  access rules with its content and checks them inside the search, before
  anything is ranked. A forbidden document looks exactly like one that does
  not exist, and missing permission data refuses rather than guesses
  ([how](docs/architecture.md#authorization), [security](docs/security.md)).
- **Scale: as many readers as you need.** Readers only read from the bucket
  and never coordinate, so you add more as you grow.
- **Own: your data stays yours.** It runs in your own cloud. Text leaves it
  only for the embedding model you choose.

fyrr includes connectors for local files, Google Drive, Notion, GitHub,
Slack, Jira Cloud, Jira Data Center, Asana, Airtable, ClickUp, Linear, monday.com,
YouTrack, Confluence Cloud, Confluence Data Center, Outline, GitLab, BookStack, Box, OneDrive, OneNote, Microsoft Teams, SharePoint, Outlook Calendar, Outlook, Trello, Coda, Dropbox, Nextcloud, Google Cloud Storage, Azure Blob Storage, GitBook, Google Calendar, Google Chat, Azure DevOps, Bitbucket Cloud, Guru, Miro, Zoom, ServiceNow, Snowflake, Zendesk, S3, SMB, Salesforce, Dynamics 365, Discord, Discourse, public web pages, RSS/Atom, MediaWiki, Zulip, PostgreSQL, IMAP, Intercom, HubSpot and Gmail.
The Python SDK lets you [write your own](docs/connectors/authoring.md).

## 15 milliseconds. 95% recall@10.

Fast enough for an agent to search at every step: a repeated search answers in
15 ms at the median and 18 ms at p95; a first ask, which waits for the
embedding provider, in 263 ms. Accurate enough to trust what comes back: on
EnterpriseRAG-Bench, 94.8% recall@10 over 235 questions. Measured on 20,000
documents on local storage, 250 searches each, one client
([results](site/data/compare-results.json), with the date, commit and
hardware). The [open comparison](https://fyrr.dev/compare) measures quality,
latency, ingest and running cost against self-hosted alternatives, with its
full protocol.

## No database. Just a bucket.

Everything fyrr knows lives as files in one S3 bucket, or in a private local
directory. Small teams run nothing around the clock; a whole company adds one
small service. The reader also runs on [AWS Lambda](docs/lambda.md)
(experimental): no always-on reader server, pay per request.

<picture>
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
  <img src="docs/assets/architecture.svg" alt="Sources sync through the writer into S3 or local disk; the reader checks permissions before returning MCP results.">
</picture>

## From one laptop to the whole company.

| Way | What runs |
| --- | --- |
| **Just you** | Your files, notes and repos, searched by your coding agent. |
| **A team** | One shared index, no server. Each teammate's agent searches it directly. |
| **The company** | One index and one server, behind your company login. |
| **Training & evals** | A fixed index that changes only when you update it. Search it in parallel. |

Every way: no database. See [use cases](https://fyrr.dev/use-cases) and
[deployment](docs/deployment.md).

## Quick start

For a folder you edit often, [run a local cache with Docker Compose](docs/local-cache.md).
fyrr watches for changes to Markdown and text files. A small multilingual
model runs on your CPU, so you can search English notes in Czech, for example.

With Docker, the [published image](docs/quickstart.md#fastest-the-published-image)
indexes a Markdown folder and answers over MCP in a few commands, with no
build.

To build from source, follow the [quickstart](docs/quickstart.md) to search a Markdown folder from
Claude Code using a private local directory. It needs Linux (x86-64 or aarch64) and the
tools git, curl, openssl, Python 3.11+, rustup, uv, a C compiler (GCC 12+ or Clang 6+), jq,
binutils, network access and about 10 GiB free; no accounts
or embedding keys are needed. The guide also covers adding Slack and trying
Ada/Grace permissions. For shared deployments, see
[deployment](docs/deployment.md).

After setup in the quickstart:

```sh
fyrr writer namespace create
fyrr writer sync
fyrr writer commit
claude mcp add fyrr --scope user -- "$PWD/target/debug/fyrr" --config "$FYRR_CONFIG" reader serve
```

Start Claude Code from the same shell, so that the reader gets
`FYRR_IDENTITY_KEY`, and ask:

> Use fyrr search and fetch to answer: How do I restore a backup? Quote the handbook.

The example's top hit is `notes/backup.md`, with the answer:
"To restore a backup, run the restore job and verify the checksum."

## Limits

- **You need a stable release.** fyrr is pre-1.0.
  [Compatibility](docs/operations.md#compatibility) says what it promises from
  v0.2.0 on; a breaking format change republishes data and migrates nothing.
  [Releases](https://github.com/fyrr-ai/fyrr/releases) carry binaries, images
  and the SDK wheel.
- **You need proven cloud connectors.** GitHub, Slack, Google Drive, SharePoint,
  Microsoft Teams and others have been tested only against synthetic APIs.
  [Connectors](docs/connectors/README.md) lists what runs against real services.
- **You need OCR.** [OneDrive](docs/connectors/onedrive.md#pdf-and-office-files)
  and other file connectors can extract embedded text from PDF and Office
  documents. Scanned images require separate OCR.
- **You cannot send text to an embeddings service.** Document and query text
  goes to the configured OpenAI-compatible `/embeddings` endpoint. You can
  [run it on the same machine](docs/local-cache.md).
- **You do not run Linux.** Linux (x86_64, aarch64) is the only supported
  platform, for builds, binaries and images.
- **You want TLS built in.** The HTTP listener speaks plain HTTP; outside
  loopback it needs a TLS-terminating proxy.

## Documentation

<!-- docs-index:begin (scripts/check-docs --render) -->

| Section | Pages |
| --- | --- |
| Get started | [Quickstart](docs/quickstart.md) · [Local cache with Docker Compose](docs/local-cache.md) · [How fyrr works](docs/architecture.md) |
| Guides | [Test against local storage](docs/guides/testing.md) · [Vector search](docs/guides/vector-search.md) · [Full-text search](docs/guides/full-text-search.md) · [Hybrid search with fusion](docs/guides/hybrid-search.md) · [Permissions on written documents](docs/guides/permissions.md) · [Bulk loading](docs/guides/bulk-loading.md) |
| Run it | [Security model](docs/security.md) · [HTTP login and users](docs/http-users.md) · [Deployment](docs/deployment.md) · [AWS Lambda (experimental)](docs/lambda.md) · [Operations](docs/operations.md) · [Storage request costs](docs/storage-costs.md) · [Software factories](docs/software-factory.md) · [Connect an agent](docs/connect.md) |
| Reference | [Configuration](docs/configuration.md) · [Identity and access](docs/identity.md) · [Tuning](docs/tuning.md) · [Query benchmark at 10M rows on S3](docs/investigations/query-10m-s3.md) · [Reader memory investigation](docs/investigations/reader-memory-budget.md) · [Reader query and fetch costs](docs/investigations/reader-query-and-fetch.md) · [Retrieval evaluation](docs/investigations/retrieval-evaluation.md) · [Write latency investigation](docs/investigations/write-latency.md) · [Bounded API batch handoff](docs/investigations/writer-handoff.md) · [Directory pulls and write latency](docs/investigations/directory-pull-ordering.md) · [Million-row query investigation](docs/investigations/million-row-query.md) · [Contract load investigation](docs/investigations/contract-load.md) · [Config for the process and for one namespace](docs/investigations/config-per-namespace.md) · [Reader and writer](docs/reader-writer.md) · [CLI](docs/cli.md) · [MCP tools](docs/mcp-tools.md) · [HTTP JSON API](docs/http-api.md) · [API reference](docs/api-reference.md) · [Guarantees](docs/guarantees.md) · [Limits](docs/limits.md) |
| Connectors | [Overview](docs/connectors/README.md) · [Local files](docs/connectors/local-files.md) · [Google Drive](docs/connectors/google-drive.md) · [Notion](docs/connectors/notion.md) · [GitHub](docs/connectors/github.md) · [Slack](docs/connectors/slack.md) · [Jira](docs/connectors/jira.md) · [Jira Data Center](docs/connectors/jira-dc.md) · [Asana](docs/connectors/asana.md) · [Confluence Cloud](docs/connectors/confluence.md) · [Confluence Data Center](docs/connectors/confluence-dc.md) · [Outline](docs/connectors/outline.md) · [GitLab](docs/connectors/gitlab.md) · [Airtable](docs/connectors/airtable.md) · [BookStack](docs/connectors/bookstack.md) · [Box](docs/connectors/box.md) · [OneDrive](docs/connectors/onedrive.md) · [Outlook](docs/connectors/outlook.md) · [Outlook Calendar](docs/connectors/outlook-calendar.md) · [SharePoint](docs/connectors/sharepoint.md) · [Microsoft Teams](docs/connectors/teams.md) · [OneNote](docs/connectors/onenote.md) · [ClickUp](docs/connectors/clickup.md) · [Trello](docs/connectors/trello.md) · [Coda](docs/connectors/coda.md) · [Dropbox](docs/connectors/dropbox.md) · [Nextcloud](docs/connectors/nextcloud.md) · [Google Cloud Storage](docs/connectors/gcs.md) · [Azure Blob Storage](docs/connectors/azure-blob.md) · [GitBook](docs/connectors/gitbook.md) · [Google Calendar](docs/connectors/google-calendar.md) · [Google Chat](docs/connectors/google-chat.md) · [Azure DevOps](docs/connectors/azure-devops.md) · [Bitbucket Cloud](docs/connectors/bitbucket.md) · [Guru](docs/connectors/guru.md) · [Miro](docs/connectors/miro.md) · [Zoom](docs/connectors/zoom.md) · [ServiceNow](docs/connectors/servicenow.md) · [Snowflake](docs/connectors/snowflake.md) · [Zendesk](docs/connectors/zendesk.md) · [PostgreSQL](docs/connectors/postgresql.md) · [S3](docs/connectors/s3.md) · [SMB](docs/connectors/smb.md) · [Salesforce](docs/connectors/salesforce.md) · [Dynamics 365](docs/connectors/dynamics-365.md) · [Discord](docs/connectors/discord.md) · [Discourse](docs/connectors/discourse.md) · [MediaWiki and Wikipedia](docs/connectors/mediawiki.md) · [RSS and Atom](docs/connectors/rss.md) · [Web](docs/connectors/web.md) · [Zulip](docs/connectors/zulip.md) · [Intercom](docs/connectors/intercom.md) · [HubSpot](docs/connectors/hubspot.md) · [Gmail](docs/connectors/gmail.md) · [IMAP](docs/connectors/imap.md) · [Linear](docs/connectors/linear.md) · [monday.com](docs/connectors/monday.md) · [YouTrack](docs/connectors/youtrack.md) · [Writing a provider](docs/connectors/authoring.md) |

<!-- docs-index:end -->

## Contributing

Bug reports, connector requests and pull requests are welcome; for larger
changes, open an [issue](https://github.com/fyrr-ai/fyrr/issues/new/choose)
first. [CONTRIBUTING.md](CONTRIBUTING.md) covers the build, `scripts/ci` and
the contract rules. Report vulnerabilities privately as described in
[SECURITY.md](SECURITY.md), and follow the
[code of conduct](CODE_OF_CONDUCT.md). Notable changes are listed in the
[changelog](CHANGELOG.md).

## License

fyrr is licensed under the [Apache License 2.0](LICENSE); see [NOTICE](NOTICE).
