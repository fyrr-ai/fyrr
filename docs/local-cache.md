# Local cache with Docker Compose

Keep your notes in their usual folder. fyrr indexes Markdown and plain text,
updates the index as you edit, and answers searches over the CLI or MCP.
Both fyrr and the embedding model run on your CPU. You need Linux,
Docker Compose with `up --wait`, and a checkout of the
[fyrr repository](https://github.com/fyrr-ai/fyrr). No GPU or API key is
required.

Use this cache when you remember the meaning of a note, especially if you
ask in a different language. For a known literal string, `rg -F` in the
original folder works immediately, even during the first import.

## Choose a folder

Start in the repository root. Try the sample handbook first, or replace
`$PWD/../quickstart/handbook` with the absolute path to your notes, such as
`$HOME/notes`. If `.env` already exists, edit it instead. An exported
`FYRR_NOTES` in your shell takes precedence over the file.

```sh
cd examples/local-cache
(set -C; printf "FYRR_NOTES='%s'\n" "$PWD/../quickstart/handbook" > .env)
```

Choose a trusted folder readable by the container's user (UID 10001).
The [Compose file](../examples/local-cache/compose.yaml) mounts it read-only.
The [local files connector](connectors/local-files.md) includes nested
`.md`, `.markdown` and `.txt` files in UTF-8, splits Markdown files by
headings into sections, and records each file's `title` and `updated_at`
modification time. It skips symlinks and excludes `.git`, `node_modules`,
`target`, `.venv`, `.obsidian` and `.trash` by default (edit
`sources.scope.exclude` in [`cache.toml`](../examples/local-cache/cache.toml)
to add more). Other matching files, including hidden ones, are visible to the
same local reader.

By default, the embedding server auto-detects physical CPU cores
(`--threads -1`). To cap background CPU usage, add `FYRR_EMBED_THREADS=4` to
`.env`.

## Start and search

The example targets the 0.2.0 image. Before that release, or to test a
checkout, [build the image locally](#use-a-local-build) first. Run the
remaining commands from `examples/local-cache`.

```sh
docker compose up --wait
docker compose exec -T fyrr cache reader search 'Jak obnovím data ze zálohy?' --limit 3
```

The Czech question asks how to restore a backup. The sample's first hit
is [`backup.md`](../examples/quickstart/handbook/backup.md), in English.
With your own folder, ask about one of your documents.

- The first start downloads the images and [Bekko A25M Q8_0 (137 MB)](https://huggingface.co/hotchpotch/bekko-embedding-v1-a25m-GGUF).
  Only the download job has external network access. It checks the SHA-256
  digest before the model starts and replaces a damaged copy only after
  verifying the new download. The writer and embedding server share an
  internal network with no published ports.
- `--wait` waits for the first sync and commit. Watch startup stages
  (`creating namespace`, `initial sync`, `committing index`, `serving`) in
  another terminal with `docker compose logs -f fyrr`. The writer then scans
  the folder every 30 seconds and commits pending changes every five seconds.
  Open MCP readers check for new commits every five seconds. Allow extra
  time for embedding new text.

## Check the cache

```sh
docker compose ps
docker compose exec -T fyrr cache health
```

The first import can take minutes on a CPU. `fyrr` stays in `starting`
until the initial sync and commit finish and the scheduler starts. Then
`cache health` checks the embedding server and the scheduler's
[failed source count](operations.md#metrics) on loopback. It exits nonzero
on failure. Two consecutive failures ten seconds apart mark the service
`unhealthy`. The next successful probe clears it.

- If the model is down, a query can return only keyword matches. Look for
  `dense` in `metadata.degraded`. Run `docker compose up --wait` to bring
  back a stopped service.
- If a sync fails, check `docker compose logs fyrr` for `worker_failed`
  and `retry_at`. Fix the cause, such as an unreadable subdirectory.
  The scheduler retries automatically. The last published data stays readable.
- A healthy service can still have unpublished edits or quarantined files.
  Check `pending_envelopes` and `quarantine` in
  `docker compose exec -T fyrr cache writer status`. To test the published
  index itself, run `docker compose exec -T fyrr cache reader check`.

## Connect an agent

Run one command from this directory. The absolute paths let the agent start
a stdio reader from any project. Keep the Compose services running.

```sh
codex mcp add fyrr -- docker compose --env-file "$PWD/.env" -f "$PWD/compose.yaml" exec -T fyrr cache reader serve
# Or, for Claude Code
claude mcp add fyrr --scope user -- docker compose --env-file "$PWD/.env" -f "$PWD/compose.yaml" exec -T fyrr cache reader serve
```

The agent can read every indexed file. A hosted agent can send search
results to its own model provider.

Keep the MCP session open for repeated searches. It reuses the reader and
cached query vectors. [`cache.toml`](../examples/local-cache/cache.toml) sets
[`reader.mcp_format = "compact"`](reader-writer.md#reader) so MCP replies send
concise plain text without `outputSchema` or duplicated `structuredContent`
JSON, and sets [`reader.instructions`](reader-writer.md#reader) tailored to
local notes so agents know when to search by meaning, pass `phrase`, sort by
recency, or open a hit's `root_id` directly.

For a known error message or identifier, ask the agent to pass a `phrase`
filter to the [search tool](mcp-tools.md#search). For example, the following
arguments find the sample backup procedure.

```json
{"query":"how to recover data","phrase":{"text":"restore job"},"limit":3}
```

The example stores [token positions](tuning.md#the-size-of-the-positions)
to support this filter. It matches consecutive tokens, so punctuation or
case can differ from an exact byte match.

Because each note carries its file modification time in `updated_at`, an agent
can also list recent notes or restrict a search to recent edits:

```json
{"order":"updated_at","limit":5}
```

```json
{"query":"backup restore","updated_after":"2026-01-01T00:00:00Z","limit":5}
```

## Stop and reuse the cache

`docker compose down` keeps the model, index, cached document vectors and
generated identity key in Docker volumes. Run `docker compose up --wait`
again to pick up changes made while stopped. Unchanged files need no new
embeddings. Treat the volumes as private copies of the documents. Removing
a file from search can leave previous versions on disk.

To switch to a different folder cleanly, discard the cache first so nothing
from the old folder can remain visible—in particular, a quarantined (invalid
UTF-8 or oversized) file in the new folder with the same relative path would
otherwise keep the old folder's last valid revision readable:

```sh
docker compose down --volumes
# Edit FYRR_NOTES in .env
docker compose up --wait
```

To keep separate folders isolated with their own caches, run each in its own
Compose project (`docker compose -p my-other-notes ...`). `docker compose down --volumes`
discards **all** cached data including the key and model, and leaves the
original files untouched.

Start with a fresh cache when moving from 0.1.x to 0.2.0. The
[compatibility promise](operations.md#compatibility) starts with 0.2.0.

## Why this model

[Bekko A25M](https://huggingface.co/hotchpotch/bekko-embedding-v1-a25m)
supports over 100 languages. Its author provides CPU weights for llama.cpp
under the MIT license. It encodes documents and queries without prompts
into 384-dimensional vectors. The [configuration](../examples/local-cache/cache.toml)
gives vector matches 80% of the weight in [hybrid search](guides/hybrid-search.md)
so common words in the question are less likely to outrank a passage in
another language.

fyrr splits long files into chunks of up to 16 KiB. Bekko accepts 8,192
tokens per input. A chunk of dense text such as encoded binary data can
exceed that limit and fail the sync. Move such files outside the indexed
folder or split them into smaller files, then retry `docker compose up --wait`.

### Alternative models

Bekko A25M is chosen for fast CPU indexing and small memory footprint. If you
prefer higher retrieval quality at the cost of slower CPU embedding and more
RAM, you can swap in another GGUF embedding model supported by `llama.cpp`
(such as Voyage 4 Nano or EmbeddingGemma):

1. In [`compose.yaml`](../examples/local-cache/compose.yaml), update the
   download URL, SHA-256 digest, `--model`, `--alias`, `--pooling`, and
   `--ctx-size` (`parallel × model_max_tokens`, with `--batch-size` and
   `--ubatch-size` equal to `model_max_tokens`).
2. In [`cache.toml`](../examples/local-cache/cache.toml), update
   `embedding.model`, `embedding.dimensions`, and any required
   `embedding.roles.document.prefix` / `embedding.roles.query.prefix`.
3. Recreate the volumes so the index and cached vectors are rebuilt with the
   new model: `docker compose down --volumes && docker compose up --wait`.

## Troubleshooting

- **Permission denied on `FYRR_NOTES` (`source_unavailable`)**: the `fyrr`
  container runs as UID `10001` so it owns its private state under
  `/home/fyrr` inside the `cache` volume. Do not override `user:` in
  `compose.yaml` (fyrr refuses a data directory owned by another UID).
  Instead, grant UID `10001` read and directory-traverse access on the host:

  ```sh
  # Grant only UID 10001 read/traverse access (keeps 0700 for other local users):
  setfacl -m u:10001:x "$HOME"
  setfacl -R -m u:10001:rX -m d:u:10001:rX "$HOME/notes"
  ```

- **First `docker compose up --wait` takes a long time**: run
  `docker compose logs -f fyrr` in another terminal to watch the startup
  stages and sync progress. Unchanged files reuse cached vectors on later
  starts. Set `FYRR_EMBED_THREADS` in `.env` if the embedding server is using
  too much or too little CPU.
- **Sync fails on a dense or non-UTF-8 file**: non-UTF-8 files and files over
  `writer.document_max_bytes` are quarantined automatically; chunks over 8,192
  tokens fail the embedding call. Add noise directories to
  `sources.scope.exclude` in `cache.toml` or move binary/generated files out
  of `FYRR_NOTES`.

## Use a local build

From `examples/local-cache`, after creating `.env`, run the repository's
[image checks](deployment.md#images). They require the
[build tools](../CONTRIBUTING.md) and can take a while on the first run.

```sh
(
  cd ../.. || exit 1
  export FYRR_FIXTURE_ID="local-cache-$$"
  trap 'scripts/s3-fixture stop' EXIT
  scripts/doctor && scripts/images
) &&
awk '$1 == "full" {print "FYRR_IMAGE=" $2}' ../../target/images/sizes.txt >> .env
```

Return to [Start and search](#start-and-search). Remove the `FYRR_IMAGE`
line from `.env` to use the published image again.
