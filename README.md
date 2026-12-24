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

> **Pre-1.0.** Some connectors are checked daily against the real service, the others only
> against an imitation of it. The [connector table](docs/connectors/README.md#all-connectors)
> says which.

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
- **Trace: see what the agent had read.** By default, every answer names the
  version of your knowledge it came from. Log it with the hits, and you can
  check what the agent knew when a change goes wrong.

A software factory is a set of coding agents that turn tickets into pull
requests with nobody watching each step.
[Set one up with fyrr](docs/software-factory.md).

## For people and their AI

**Ask the whole company. Without asking the whole company.** The same context
layer answers the AI apps your people already use. Everyone asks in their own
words and gets only what they are allowed to read.

- **Find: works in the AI you already use.** [Connect Claude Code, Codex, Cursor,
  VS Code, Claude Desktop or OpenCode](docs/connect.md). Your agent can search
  docs, chats, tickets and code over stdio or Streamable HTTP
  ([MCP tools](docs/mcp-tools.md)).
- **Protect: only what each person may read.** fyrr copies the access rules
  from the source, or you name the readers of a source yourself. It checks
  them inside the search, before anything is ranked. A forbidden document is
  never returned, and somebody fyrr does not know gets nothing
  ([how](docs/architecture.md#authorization), [security](docs/security.md)).
- **Scale: as many readers as you need.** Readers only read from the bucket
  and never coordinate, so you add more as you grow.
- **Own: your data stays yours.** It runs in your own cloud. fyrr sends text
  only to the embedding model you choose, and to a reranker if you add one.

fyrr has [57 connectors](docs/connectors/README.md#all-connectors), among them Slack, Google
Drive, SharePoint, Notion, Confluence, Jira, GitHub, GitLab, Microsoft Teams and local files.
You can [write your own](docs/connectors/authoring.md) in Python.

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

Search a folder of Markdown and text files by meaning. Docker Compose 2.23.1 or later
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

## When fyrr is not a fit

- **You need a finished, stable product.** fyrr is pre-1.0.
  [Compatibility](docs/upgrades.md#compatibility) says what it promises from v0.2.0 on. When
  a format changes in an incompatible way, you publish your data again; nothing is migrated.
- **You depend on a connector that is not proven yet.** GitHub, Slack, Google Drive,
  SharePoint, Microsoft Teams and others have been tested only against an imitation of the
  service. The [connector table](docs/connectors/README.md#all-connectors) lists what runs
  against the real one.
- **Your documents are scans.** fyrr reads the text in
  [PDF and Office files](docs/connectors/README.md#pdf-and-office-files), but it does no OCR.
- **Your texts and questions may not go to an embedding service.** fyrr sends both to the
  OpenAI-compatible service that you configure. That can be one
  [on the same machine](docs/local-cache.md).
- **You do not run Linux.** Builds, binaries and images exist for Linux on x86-64 and
  aarch64 only. The [downloadable binaries](docs/deployment.md#downloadable-binaries)
  target glibc 2.34 or newer starting with v0.3.0. To run connectors outside Docker,
  you also need Python 3.11 or newer and the `fyrr-connectors` SDK wheel from the
  same release.
- **You want TLS built in.** fyrr speaks plain HTTP. Outside one machine, put a proxy that
  ends TLS in front of it.

## Documentation

<!-- docs-index:begin (scripts/check-docs --render) -->

| Section | Pages |
| --- | --- |
| Get started | [Quickstart](docs/quickstart.md) · [Connect an agent](docs/connect.md) · [Local cache with Docker Compose](docs/local-cache.md) · [How fyrr works](docs/architecture.md) |
| Guides | [Test against local storage](docs/guides/testing.md) · [Vector search](docs/guides/vector-search.md) · [Full-text search](docs/guides/full-text-search.md) · [Hybrid search with fusion](docs/guides/hybrid-search.md) · [Permissions on written documents](docs/guides/permissions.md) · [Bulk loading](docs/guides/bulk-loading.md) |
| Run it | [Deployment](docs/deployment.md) · [HTTP login and users](docs/http-users.md) · [Security model](docs/security.md) · [Operations](docs/operations.md) · [Retired and blocked sources](docs/blocked-sources.md) · [Backup and restore](docs/backup.md) · [Compatibility and upgrades](docs/upgrades.md) · [Query the data with DuckDB](docs/duckdb.md) · [Storage request costs](docs/storage-costs.md) · [AWS Lambda (experimental)](docs/lambda.md) · [Software factories](docs/software-factory.md) |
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

fyrr is licensed under the [Apache License 2.0](LICENSE); see [NOTICE](NOTICE).
