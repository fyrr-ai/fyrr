# fyrr

fyrr [searches your company's documents or your own](docs/architecture.md) for AI agents,
and each person who asks through an [HTTP reader](docs/http-users.md) sees only
[what they may read](docs/security.md#who-may-read-what).

[Try the sample](docs/quickstart.md) · [Compare alternatives](docs/alternatives.md) ·
[Search your notes](#quick-start) ·
[Chat in Open WebUI](docs/team-chat.md) ·
[Connect an agent](docs/connect.md) · [Tested sources](#which-sources-have-been-tested) ·
[Documentation](#documentation) · [Website](https://fyrr.dev)

| Local setup | [fyrr 0.2.0 on Linux amd64, 24 December 2026](docs/assets/handbook-run.json) |
| --- | --- |
| Download | 667 MB for both images and the embedding model, excluding Docker and your agent |
| Memory | 239 MiB idle after searching 4 documents in the [sample handbook](examples/quickstart/handbook), excluding the agent |
| What runs | [Docker Compose 2.23.1 or later](examples/local-cache/compose.yaml) runs the writer and a CPU embedding model. The agent starts a [reader](docs/local-cache.md#connect-an-agent) when it connects. |
| License | [Apache-2.0](LICENSE). [No paid edition](#license). |

Of the [57 connectors](#which-sources-have-been-tested) in fyrr 0.2.1 on 24 December 2026,
29 have daily tests for withdrawn access, 6 have daily read tests only and 22 have simulated tests only.

**Why did checkout releases move to Tuesday?** Claude Code searches a
[ticket](examples/quickstart/handbook/ticket.md), a [discussion](examples/quickstart/handbook/discussion.md)
and a [decision](examples/quickstart/handbook/deploys.md) through [MCP](docs/mcp-tools.md).

![Claude Code searches the handbook. A Friday checkout failure exposed a gap in weekend coverage. Tuesday gives the team three staffed days. The payments lead approves the rollback plan.](docs/assets/handbook.gif)

<details>
<summary>Repeat the recording</summary>

From a checkout, use [Docker Compose](docs/quickstart.md), Bash, jq and a
configured [Claude Code](docs/connect.md#claude-code). The [demo script](scripts/handbook-demo)
connects only for this session. A hosted agent can send the sample text to its model provider.

```sh
(
  export COMPOSE_PROJECT_NAME=fyrr-handbook
  export FYRR_NOTES="$PWD/examples/quickstart/handbook"
  trap 'docker compose -f examples/local-cache/compose.yaml down' EXIT
  docker compose -f examples/local-cache/compose.yaml up --wait || exit 1
  scripts/handbook-demo
)
```

Recorded on 24 December 2026 with Claude Code 2.1.355 and local Qwen3.5-4B
against the [setup above](docs/assets/handbook-run.json). The recording replays
the script's output with shorter waits. Answers vary by model.

</details>

## Which sources have been tested?

These groups follow the **Tested** column in the [connector table](docs/connectors/README.md#all-connectors)
for fyrr 0.2.1 on 24 December 2026. See the [daily checks](.github/workflows/live-connectors.yml).

| Tested | Sources |
| --- | --- |
| Daily on the real service, including withdrawn access (29) | Box, Local files, Nextcloud, SMB, BookStack, Coda, Confluence Cloud, Confluence Data Center, MediaWiki and Wikipedia, Notion, Outline, Asana, Bitbucket Cloud, ClickUp, GitLab, Jira Cloud, Jira Data Center, Linear, monday.com, Trello, YouTrack, IMAP, Zulip, HubSpot, Salesforce, PostgreSQL, Discourse, RSS and Atom, Web |
| Daily reads from a real service or compatible server only (6) | S3 (compatible server), GitBook, Discord, ServiceNow, Zendesk (public articles only), Airtable |
| Tested only against an imitation (22) | Azure Blob Storage, Dropbox, Google Cloud Storage, Google Drive, OneDrive, SharePoint, Guru, Miro, OneNote, Azure DevOps, GitHub, Gmail, Google Calendar, Google Chat, Microsoft Teams, Outlook, Outlook Calendar, Slack, Zoom, Dynamics 365, Intercom, Snowflake |

[Add a source](docs/connectors/README.md#add-a-source) or
[write a connector](docs/connectors/authoring.md) in Python.

## Quick start

Search a folder of Markdown and text files by meaning. [Docker Compose](docs/local-cache.md#start-and-search)
runs fyrr and a multilingual model on your CPU. No clone, account or API key.
Use an empty working directory and replace the notes path with your own, or
[try the sample notes](docs/quickstart.md).

**Linux and macOS**

```sh
curl -fsSLO https://raw.githubusercontent.com/fyrr-ai/fyrr/main/examples/local-cache/compose.yaml
notes=$(printf '%s' "$HOME/notes" | sed "s/'/\\\\'/g")
printf "FYRR_NOTES='%s'\n" "$notes" > .env
docker compose up --wait || { docker compose logs --tail 1 check; false; }
```

**Windows with Docker Desktop and WSL2** (PowerShell)

```powershell
Invoke-WebRequest https://raw.githubusercontent.com/fyrr-ai/fyrr/main/examples/local-cache/compose.yaml -OutFile compose.yaml
$notes = "$HOME\notes".Replace("'", "\'")
Set-Content -Encoding utf8 .env "FYRR_NOTES='$notes'"
docker compose up --wait
if ($LASTEXITCODE) { docker compose logs --tail 1 check; throw "Could not start fyrr" }
```

Once the first notes are searchable, ask about your folder in either shell.

```sh
docker compose exec -T fyrr python3 /cache reader search 'How do I restore a backup?' --limit 3
```

The [local cache](docs/local-cache.md) follows edits and deletions. You can
[connect an agent](docs/local-cache.md#connect-an-agent),
[deploy for a team](docs/deployment.md) or
[build from source](docs/quickstart.md#build-from-source).

## Who can read the index?

A [writer](docs/architecture.md#the-two-halves) copies documents and access rules into
a local directory or an S3 bucket. Readers search the last published version, even
when the writer is offline.

- **Personal notes or a shared bucket without a server.** Each agent runs a reader
  with direct storage access. [Anyone who can read the bucket can read every document](docs/security.md#trust-boundaries).
- **People with different permissions.** Keep storage credentials on the server.
  An [HTTP reader](docs/http-users.md) checks published permissions
  [before ranking results](docs/architecture.md#authorization).
  [Revocations](docs/security.md#revocation) take effect after sync, publication and reader refresh.

<picture>
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.svg">
  <img src="docs/assets/architecture.svg" alt="The writer publishes an index to S3 or local disk. The reader checks permissions before returning MCP results.">
</picture>

[Choose a deployment](docs/deployment.md#topology) · [Set up coding agents](docs/software-factory.md) ·
[Run a reader on AWS Lambda](docs/lambda.md) (experimental)

## How fast was search?

In [our own EnterpriseRAG-Bench run](site/data/compare-results.json) on
17 November 2026, fyrr 0.1.0 made 19,999 of 20,000 submitted documents searchable
and rejected one. We used local storage and one client.
Median latency was 15 ms for a repeated search and 263 ms for a
first search including the wait for the embedding service. See the
[protocol and comparison](https://fyrr.dev/compare).

## When fyrr is not a fit

- **You need a stable format.** An incompatible change requires you to
  [publish your data again](docs/upgrades.md#compatibility).
- **You need a proven integration.** Check [which sources have been tested](#which-sources-have-been-tested)
  before relying on one.
- **Your documents are scans.** The [PDF and Office readers](docs/connectors/README.md#pdf-and-office-files)
  extract text but do no OCR.
- **Your text cannot go to an external service.** Check which services
  [receive text](docs/network.md#outbound-connections) or [run offline](docs/network.md#run-offline).
- **You need native binaries outside Linux.** See the [supported platforms](docs/deployment.md#downloadable-binaries)
  or use [Docker Desktop](docs/local-cache.md).
- **You need built-in TLS.** Put a [TLS proxy](docs/http-users.md#3-start-the-writer-and-the-reader)
  in front of the HTTP reader.

## Documentation

<!-- docs-index:begin (scripts/check-docs --render) -->

| Section | Pages |
| --- | --- |
| Get started | [Quickstart](docs/quickstart.md) · [Connect an agent](docs/connect.md) · [Local cache with Docker Compose](docs/local-cache.md) · [How fyrr works](docs/architecture.md) · [Compare alternatives](docs/alternatives.md) |
| Guides | [Test against local storage](docs/guides/testing.md) · [Vector search](docs/guides/vector-search.md) · [Full-text search](docs/guides/full-text-search.md) · [Hybrid search with fusion](docs/guides/hybrid-search.md) · [Permissions on written documents](docs/guides/permissions.md) · [Bulk loading](docs/guides/bulk-loading.md) |
| Run it | [Deployment](docs/deployment.md) · [Will a company of 150 people fit?](docs/sizing.md) · [A team server with Docker Compose](docs/team-server.md) · [Company sign-in with Keycloak](docs/team-login.md) · [Team chat with Open WebUI](docs/team-chat.md) · [HTTP login and users](docs/http-users.md) · [Security model](docs/security.md) · [Where data goes](docs/network.md) · [Operations](docs/operations.md) · [Retired and blocked sources](docs/blocked-sources.md) · [Backup and restore](docs/backup.md) · [Compatibility and upgrades](docs/upgrades.md) · [Query the data with DuckDB](docs/duckdb.md) · [Storage request costs](docs/storage-costs.md) · [AWS Lambda (experimental)](docs/lambda.md) · [Software factories](docs/software-factory.md) |
| Reference | [CLI](docs/cli.md) · [Configuration](docs/configuration.md) · [Identity and access](docs/identity.md) · [Reader and writer](docs/reader-writer.md) · [Namespace settings](docs/tuning.md) · [Search performance and memory](docs/performance.md) · [MCP tools](docs/mcp-tools.md) · [HTTP JSON API](docs/http-api.md) · [Search over HTTP](docs/http-search.md) · [Write documents over HTTP](docs/http-write.md) · [API reference](docs/api-reference.md) · [Guarantees](docs/guarantees.md) · [Limits](docs/limits.md) |
| Connectors | [All connectors](docs/connectors/README.md) · [Who can read synced documents](docs/connectors/access.md) · [Writing a provider](docs/connectors/authoring.md) |
| Measurements | [Queries over 10M rows on S3](docs/investigations/query-10m-s3.md) · [Queries over 3M rows](docs/investigations/million-row-query.md) · [Retrieval evaluation](docs/investigations/retrieval-evaluation.md) · [Query and fetch costs](docs/investigations/reader-query-and-fetch.md) · [Reader memory budget](docs/investigations/reader-memory-budget.md) · [Write latency](docs/investigations/write-latency.md) · [Batches inside the writer](docs/investigations/writer-handoff.md) · [Directory pulls and writes](docs/investigations/directory-pull-ordering.md) · [Contract load](docs/investigations/contract-load.md) · [Process and namespace settings](docs/investigations/config-per-namespace.md) |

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

All of fyrr is available under the [Apache License 2.0](LICENSE).
There is no paid edition. See [NOTICE](NOTICE).
