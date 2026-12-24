# Local cache with Docker Compose

> **In short**
>
> - Search your own notes by meaning, on one machine. fyrr and the embedding model both
>   run on your CPU, without a GPU or an API key.
> - Your notes stay in their folder. fyrr reads Markdown and plain text and follows your
>   edits.
> - You ask in any language, in the terminal or through an agent over MCP.
> - To find an exact string, `rg -F` in the folder is quicker, and works during the first
>   import.

## What you need

- Linux with Docker Compose that knows `up --wait`.
- A checkout of the [fyrr repository](https://github.com/fyrr-ai/fyrr).
- A folder of `.md`, `.markdown` or `.txt` files in UTF-8. A sample handbook is included.

## Start and search

1. **Choose the folder.** From the root of the repository:

   ```sh
   cd examples/local-cache
   (set -C; printf "FYRR_NOTES='%s'\n" "$PWD/../quickstart/handbook" > .env)
   ```

   This uses the sample. For your own notes, put an absolute path such as `$HOME/notes`
   in its place. When `.env` already exists, edit it instead. A
   `FYRR_NOTES` exported in your shell wins over the file.

   The container's user (UID 10001) must be able to read the folder
   ([permission denied](#permission-denied)). Every agent that you connect can read all
   indexed files.

2. **Start the cache.** Run this and all later commands in `examples/local-cache`:

   ```sh
   docker compose up --wait
   ```

   The first start downloads the images and
   [Bekko A25M Q8_0 (137 MB)](https://huggingface.co/hotchpotch/bekko-embedding-v1-a25m-GGUF).
   Then it indexes your notes, which can take minutes. To watch it, run
   `docker compose logs -f fyrr` in another terminal. The stages are `creating namespace`,
   `initial sync`, `committing index` and `serving`.

3. **Search:**

   ```sh
   docker compose exec -T fyrr cache reader search 'Jak obnovím data ze zálohy?' --limit 3
   ```

   `cache` is a small script in the container. It loads the identity key and runs `fyrr`
   with the rest of the line.

   The Czech question asks how to restore a backup. The first hit in the sample is the
   English [`backup.md`](../examples/quickstart/handbook/backup.md). In your own folder,
   ask about one of your documents.

From here on, fyrr looks at the folder every 30 seconds, and publishes and picks up
changes every five seconds. New text also needs time for its embedding.

## Connect an agent

Run one of these commands in `examples/local-cache`, and keep the cache running:

```sh
codex mcp add fyrr -- docker compose --env-file "$PWD/.env" -f "$PWD/compose.yaml" exec -T fyrr cache reader serve
# Or, for Claude Code
claude mcp add fyrr --scope user -- docker compose --env-file "$PWD/.env" -f "$PWD/compose.yaml" exec -T fyrr cache reader serve
```

The commands contain absolute paths, so the agent can start its reader from any project.
Keep one MCP session open for several searches: it reuses the reader and the embeddings of
your queries.

**A hosted agent can send what it finds to its model provider.**

Agents can also use other arguments of the [search tool](mcp-tools.md#search):

- **A known error message or name.** `phrase` finds words that follow each other.
  Punctuation and case may differ.

  ```json
  {"query":"how to recover data","phrase":{"text":"restore job"},"limit":3}
  ```

- **Recent notes,** by the time a file last changed:

  ```json
  {"order":"updated_at","limit":5}
  ```

  ```json
  {"query":"backup restore","updated_after":"2026-01-01T00:00:00Z","limit":5}
  ```

The example's [`cache.toml`](../examples/local-cache/cache.toml) is set up for agents. It
[answers in short plain text](reader-writer.md#reader) (`reader.mcp_format = "compact"`),
tells the agent when to search (`reader.instructions`), and stores the
[token positions](tuning.md#the-size-of-the-positions) that `phrase` needs.

## Check that it works

```sh
docker compose ps
docker compose exec -T fyrr cache health
```

`fyrr` is `starting` until the first import has finished. After that, `cache health`
checks the embedding server and [failed syncs](operations.md#metrics), and exits nonzero
when one of them fails. Two failures in a row, ten seconds apart, make the service
`unhealthy` until the next good check.

| What you see | What it means | What to do |
| --- | --- | --- |
| `degraded: dense` in an answer to the agent, `"degraded":["dense"]` in the terminal | The model did not answer in time. Matches by meaning can be missing | Search again. If it stays, run `docker compose up --wait` |
| `worker_failed` and `retry_at` in `docker compose logs fyrr` | A sync failed. The last published notes stay searchable | Fix the cause, such as a directory that cannot be read. fyrr tries again on its own |
| Healthy, but every search fails with `publication_unavailable` | Nothing is published, because the folder has no file that fyrr indexes | Check `FYRR_NOTES` in `.env` |
| Healthy, but an edit is missing | The edit waits for publication, or the file is in [quarantine](architecture.md#terms) | Look at `pending_envelopes` (waiting batches) and `quarantine` in `docker compose exec -T fyrr cache writer status` |

To test the published index itself, run `docker compose exec -T fyrr cache reader check`.

## Stop, switch folders, start over

| You want to | Do this |
| --- | --- |
| Stop, and keep everything | `docker compose down` |
| Start again | `docker compose up --wait`. Files that did not change need no new embedding |
| Index another folder | Delete the cache first, as below |
| Keep two folders apart | Give the second one a project of its own: `FYRR_NOTES="$HOME/other" docker compose -p my-other-notes up --wait`. Use the same variable and `-p` in every later command for it |
| Move from 0.1.x to 0.2.0 | Delete the cache. The [compatibility promise](upgrades.md#compatibility) starts with 0.2.0 |

To delete the cache and switch to another folder:

```sh
docker compose down --volumes
# Edit FYRR_NOTES in .env
docker compose up --wait
```

**`docker compose down --volumes` deletes all cached data,** also the identity key and the
model. Your original files are not touched. Do not skip it when you switch: a file in the
new folder that cannot be indexed would keep showing the old folder's file of the same
name.

The volumes hold private copies of your notes. A file that you remove from the folder
disappears from search, but earlier versions of it can remain on disk.

## Change what is indexed

The [Compose file](../examples/local-cache/compose.yaml) mounts your folder read-only. The
[local files connector](connectors/local-files.md) reads it with these settings from
`cache.toml`:

- **Read:** `.md`, `.markdown` and `.txt` files in all subfolders, hidden ones too.
- **Skipped:** symlinks, and the directories `.git`, `node_modules`, `target`, `.venv`,
  `.obsidian` and `.trash`. Add your own to `sources.scope.exclude`.
- **Stored with each file:** its `title`, and the time it last changed as `updated_at`.
  Markdown files are split at their headings.

## Troubleshooting

### Permission denied

`provider_failure` for `FYRR_NOTES` means that UID `10001`, the user of the `fyrr`
container, cannot read the folder. Give it access on the host. This keeps the folder
closed to other local users:

```sh
# Grant only UID 10001 read/traverse access (keeps 0700 for other local users):
setfacl -m u:10001:x "$HOME"
setfacl -R -m u:10001:rX -m d:u:10001:rX "$HOME/notes"
```

Do not change `user:` in `compose.yaml`. fyrr refuses to open its index, in the
`cache` volume, when it belongs to another UID.

### The first start takes long

Embedding on a CPU is slow, but it happens once for each text.
`docker compose logs -f fyrr` shows the progress. The model uses all physical cores by
default (`--threads -1`). To limit it, add `FYRR_EMBED_THREADS=4` to `.env`.

### A file is not found or breaks the sync

| File | What happens |
| --- | --- |
| Not UTF-8, or over `writer.document_max_bytes` | It goes into quarantine. Everything else works |
| Very dense text, such as encoded binary data | The sync fails |

The second case comes from the model. fyrr splits long files into chunks of up to 16 KiB,
and Bekko accepts 8,192 tokens per chunk. Dense text can exceed that. Move such files out
of the folder, split them, or add their directory to `sources.scope.exclude`. Then run
`docker compose up --wait` again.

## The embedding model

[Bekko A25M](https://huggingface.co/hotchpotch/bekko-embedding-v1-a25m) is small and fast
on a CPU, and knows over 100 languages. Its license is MIT. It makes vectors with 384
dimensions and needs no prompts. `cache.toml` gives vector matches 80% of the weight in
[hybrid search](guides/hybrid-search.md), so that a passage in another language can win
over common words of your question.

**fyrr and the model have no internet access.** Only the job that downloads the model
does. That job never sees the notes, and it checks the model's SHA-256 before the model
starts. fyrr and the model share an internal network and publish no ports.

### Use another model

You can use any GGUF embedding model that `llama.cpp` supports, such as Voyage 4 Nano or
EmbeddingGemma. A larger one can find better matches, but is slower and needs more memory.

1. In [`compose.yaml`](../examples/local-cache/compose.yaml), change the download URL, the
   SHA-256 digest, `--model`, `--alias` and `--pooling`. Set `--batch-size` and
   `--ubatch-size` to the most tokens that the model accepts, and `--ctx-size` to that
   number times `--parallel`.
2. In [`cache.toml`](../examples/local-cache/cache.toml), change `embedding.model` and
   `embedding.dimensions`. If the model needs prompts, set
   `embedding.roles.document.prefix` and `embedding.roles.query.prefix`.
3. Build the index again: `docker compose down --volumes && docker compose up --wait`.

## Use a local build

The example uses the 0.2.1 image. To test a checkout instead, create `.env` as above and
then run this in `examples/local-cache`. It builds and
[tests the images](deployment.md#images), needs the [build tools](../CONTRIBUTING.md) and
takes a while the first time:

```sh
(
  cd ../.. || exit 1
  export FYRR_FIXTURE_ID="local-cache-$$"
  trap 'scripts/s3-fixture stop' EXIT
  scripts/doctor && scripts/images
) &&
awk '$1 == "full" {print "FYRR_IMAGE=" $2}' ../../target/images/sizes.txt >> .env
```

Then [start the cache](#start-and-search). To return to the published image, remove the
`FYRR_IMAGE` line from `.env`.
