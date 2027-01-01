<p align="center">
  <a href="https://fyrr.dev"><img src="docs/assets/banner.png" alt="fyrr: a sea chart with a compass. Its lands, islands and ports carry the names of work apps such as Notion, Jira, Slack and Google Drive."></a>
</p>

<p align="center">
  <a href="https://github.com/fyrr-ai/fyrr/releases"><img src="https://img.shields.io/github/v/release/fyrr-ai/fyrr?color=ffea5d" alt="Latest release"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-ffea5d" alt="License: Apache-2.0"></a>
</p>

<p align="center">
  <a href="https://fyrr.dev"><img src="https://img.shields.io/badge/-Website-ffea5d?style=for-the-badge" alt="Website"></a>
  <a href="#quick-start"><img src="https://img.shields.io/badge/-Quick_start-ffea5d?style=for-the-badge" alt="Quick start"></a>
  <a href="https://fyrr.dev/docs"><img src="https://img.shields.io/badge/-Docs-ffea5d?style=for-the-badge" alt="Docs"></a>
  <a href="https://github.com/fyrr-ai/fyrr/discussions"><img src="https://img.shields.io/badge/-Discussions-ffea5d?style=for-the-badge" alt="Discussions"></a>
</p>

**fyrr gives software factories the history behind a ticket.** Before adding
payment retries, search indexed reviews for the one that explains a double charge.
With v0.2.1, use open source full-text and vector search in
[your AI client](docs/connect.md) or [team chat](docs/team-chat.md).

**Search a Git worktree (needs v0.3.0).** With Git and the full
[development build](CONTRIBUTING.md#building) on `PATH`, run these commands
in a repository without a [reader configuration](docs/cli.md#search-an-initialized-git-worktree).
Replace `charge_once` with a function from the current commit.

```sh
fyrr init
fyrr search charge_once
```

Setup keeps the index private and leaves learning off. Existing linked
worktrees share [private findings](docs/cli.md#private-findings-in-git)
and search their own commits. No account or Python environment is required.

The [payment exercise](docs/software-factory.md) uses a source checkout,
a v0.3.0 development build and a custom Python runner to
[verify a failed check after the sandbox disappears](https://fyrr.dev/blog/recover-a-check).
Recovery and handoff between installed clients remain
[untested](examples/software-factory/parity/MATRIX.md#installed-tasks).
See a separate [offline example of how to verify a Rust call](https://fyrr.dev/blog/proving-a-call).

![A terminal. fyrr search finds the right files among 20,000 while the words are typed. Then Claude Code asks fyrr why GPUs ran out in us-east and answers with the ticket IDs INC-2025-0112 and INT-517.](docs/assets/demo.gif)

A real terminal at real speed. [`fyrr search`](docs/cli.md#search-as-you-type) (needs v0.3.0) finds the
right ones of 20,000 files as you type, then Claude Code answers a question from them.
[How it was recorded](docs/assets/demo-run.json).

## Quick start

Let your agent search a folder of your notes. fyrr runs on your CPU, without an account or an API key.
You need Docker Compose 2.23.1 or later. The first start downloads 667 MB.

```sh
curl -fsSLO https://raw.githubusercontent.com/fyrr-ai/fyrr/main/examples/local-cache/compose.yaml
echo "FYRR_NOTES=$HOME/notes" > .env   # your folder with Markdown and text files
docker compose up --wait
```

Connect Claude Code, then ask it about your notes:

```sh
claude mcp add fyrr --scope user -- \
  docker compose -p fyrr-local-cache exec -T fyrr python3 /cache reader serve
```

Other agents: [Codex](docs/connect.md#codex) · [Cursor](docs/connect.md#cursor) ·
[VS Code](docs/connect.md#vs-code) · [Claude Desktop](docs/connect.md#claude-desktop) ·
[OpenCode](docs/connect.md#opencode). On Windows, or if something fails, see
[the full guide](docs/local-cache.md).

**Or let your agent set it up.** Paste this:

```text
Set up fyrr so that you can search my notes in ~/notes. Follow
https://raw.githubusercontent.com/fyrr-ai/fyrr/main/docs/local-cache.md
```

## Everyone finds only what they may read

fyrr respects the permissions from your apps.

![Ada, Grace and an agent ask the same question. Each of them finds different documents, and the ones they may not read stay hidden.](docs/assets/access.png)

An [HTTP reader](docs/http-users.md) knows who asks and checks the permissions
[before it ranks the results](docs/architecture.md#authorization). Access that ends in the app
ends in fyrr [after the next sync](docs/security.md#revocation). Keep the keys to the bucket on the
server: [anyone who can read the bucket can read everything](docs/security.md#trust-boundaries).

## No database. Just a bucket.

Kill any server. Nothing is lost.

![Your apps feed any number of writers. They publish content, vectors, full-text index, permissions and every version to one S3 bucket. Any number of readers answer your agents from it. Writers and readers call the embedding model you choose. Writers, bucket and readers run in your cloud.](docs/assets/system.png)

Readers answer from the last published version, even while the writer is down.
[How fyrr works](docs/architecture.md).

## From one laptop to the whole company

No server until everyone joins.

![Just you: a folder on your laptop, no server. Your team: one shared S3 bucket, no server. Everyone who can open it can read all of it, permissions per person need a server. The company: one fyrr server in front of the bucket checks the company login, and everyone finds only what they may read.](docs/assets/teams.png)

Start with [your own notes](docs/local-cache.md), [a shared bucket](docs/deployment.md#topology),
[a team server](docs/team-server.md) or [company login](docs/http-users.md).
Already running Onyx? [Move one source at a time](docs/move-from-onyx.md).

## 57 connectors

Missing one? [Write it in Python](docs/connectors/authoring.md).

![Logos of 23 apps, among them Slack, Gmail, Notion, Confluence, Jira, GitHub, Salesforce and PostgreSQL, and 34 more.](docs/assets/connectors.png)

In fyrr 0.2.1, 33 are tested [daily](.github/workflows/live-connectors.yml) against the real app,
6 more only for reading, 18 against simulated APIs. [Add a source](docs/connectors/README.md#add-a-source).

<details>
<summary>All 57 and how each one is tested</summary>

| Tested | Sources |
| --- | --- |
| Daily on the real service, including withdrawn access (33) | Box, Dropbox, Local files, Nextcloud, SMB, BookStack, Coda, Confluence Cloud, Confluence Data Center, MediaWiki and Wikipedia, Notion, Outline, Asana, Bitbucket Cloud, ClickUp, GitHub, GitLab, Jira Cloud, Jira Data Center, Linear, monday.com, Trello, YouTrack, Discord, Google Calendar, IMAP, Zulip, HubSpot, Salesforce, PostgreSQL, Discourse, RSS and Atom, Web |
| Daily reads from a real service or compatible server only (6) | S3 (compatible server), Google Drive, GitBook, ServiceNow, Zendesk (public articles only), Airtable |
| Tested only against an imitation (18) | Azure Blob Storage, Google Cloud Storage, OneDrive, SharePoint, Guru, Miro, OneNote, Azure DevOps, Gmail, Google Chat, Microsoft Teams, Outlook, Outlook Calendar, Slack, Zoom, Dynamics 365, Intercom, Snowflake |

</details>

## Documentation

Read it at [fyrr.dev/docs](https://fyrr.dev/docs). Agents start at
[llms.txt](https://fyrr.dev/llms.txt).

[Quickstart](docs/quickstart.md) · [Connect an agent](docs/connect.md) ·
[Deployment](docs/deployment.md) · [Security](docs/security.md) ·
[MCP tools](docs/mcp-tools.md) · [HTTP API](docs/http-api.md)

Starting with v0.3.0, the [downloadable Linux binaries](docs/deployment.md#downloadable-binaries)
target glibc 2.34 or newer. To run connectors outside a container, you also need
Python 3.11 or newer and the `fyrr-connectors` SDK wheel from the same release.

<details>
<summary>All pages</summary>

<!-- docs-index:begin (scripts/check-docs --render) -->

| Section | Pages |
| --- | --- |
| Get started | [Quickstart](docs/quickstart.md) · [Connect an agent](docs/connect.md) · [Local cache with Docker Compose](docs/local-cache.md) · [How fyrr works](docs/architecture.md) · [Compare alternatives](docs/alternatives.md) · [Move from Onyx](docs/move-from-onyx.md) |
| Guides | [Test against local storage](docs/guides/testing.md) · [Vector search](docs/guides/vector-search.md) · [Full-text search](docs/guides/full-text-search.md) · [Hybrid search with fusion](docs/guides/hybrid-search.md) · [Permissions on written documents](docs/guides/permissions.md) · [Bulk loading](docs/guides/bulk-loading.md) |
| Run it | [Deployment](docs/deployment.md) · [Will a company of 150 people fit?](docs/sizing.md) · [A team server with Docker Compose](docs/team-server.md) · [Company sign-in with Keycloak](docs/team-login.md) · [Team chat with Open WebUI](docs/team-chat.md) · [HTTP login and users](docs/http-users.md) · [Security model](docs/security.md) · [Where data goes](docs/network.md) · [Operations](docs/operations.md) · [Retired and blocked sources](docs/blocked-sources.md) · [Backup and restore](docs/backup.md) · [Compatibility and upgrades](docs/upgrades.md) · [Query the data with DuckDB](docs/duckdb.md) · [Storage request costs](docs/storage-costs.md) · [AWS Lambda (experimental)](docs/lambda.md) · [Software factories](docs/software-factory.md) |
| Reference | [CLI](docs/cli.md) · [Configuration](docs/configuration.md) · [Identity and access](docs/identity.md) · [Reader and writer](docs/reader-writer.md) · [Namespace settings](docs/tuning.md) · [Search performance and memory](docs/performance.md) · [MCP tools](docs/mcp-tools.md) · [HTTP JSON API](docs/http-api.md) · [Search over HTTP](docs/http-search.md) · [Write documents over HTTP](docs/http-write.md) · [API reference](docs/api-reference.md) · [Guarantees](docs/guarantees.md) · [Limits](docs/limits.md) |
| Connectors | [All connectors](docs/connectors/README.md) · [Who can read synced documents](docs/connectors/access.md) · [Writing a provider](docs/connectors/authoring.md) |
| Measurements | [Queries over 10M rows on S3](docs/investigations/query-10m-s3.md) · [Queries over 3M rows](docs/investigations/million-row-query.md) · [Retrieval evaluation](docs/investigations/retrieval-evaluation.md) · [Query and fetch costs](docs/investigations/reader-query-and-fetch.md) · [Reader memory budget](docs/investigations/reader-memory-budget.md) · [Reader cache capacity](docs/investigations/reader-cache-capacity.md) · [Write latency](docs/investigations/write-latency.md) · [Batches inside the writer](docs/investigations/writer-handoff.md) · [Directory pulls and writes](docs/investigations/directory-pull-ordering.md) · [Contract load](docs/investigations/contract-load.md) · [Process and namespace settings](docs/investigations/config-per-namespace.md) |

<!-- docs-index:end -->

</details>

## Contributing

Ask a question in [Q&A](https://github.com/fyrr-ai/fyrr/discussions/categories/q-a) or tell
others [how you use fyrr](https://github.com/fyrr-ai/fyrr/discussions/categories/show-and-tell).
Bug reports, connector requests and pull requests are welcome. To start, take a
[good first issue](https://github.com/fyrr-ai/fyrr/labels/good%20first%20issue). For a larger change,
open an [issue](https://github.com/fyrr-ai/fyrr/issues/new/choose) first. [CONTRIBUTING.md](CONTRIBUTING.md)
covers the build and the tests. Report vulnerabilities privately as described in
[SECURITY.md](SECURITY.md), and follow the [code of conduct](CODE_OF_CONDUCT.md).

## License

[Apache License 2.0](LICENSE). See [NOTICE](NOTICE).
