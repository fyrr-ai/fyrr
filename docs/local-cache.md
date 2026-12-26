# Local cache with Docker Compose

Search your Markdown and text files by meaning. A multilingual model runs on your
CPU. You need Docker Compose 2.23.1 or later for the inline configuration.
No clone, account, API key or host networking. To try it without your own files,
[use the sample handbook](quickstart.md).
See [when to add a model](#when-to-add-a-model) to compare it with keyword search alone.

## Start and search

In an empty directory, download the [Compose file](../examples/local-cache/compose.yaml).
Replace the example path with the absolute path of a folder of UTF-8 notes.
Every agent you connect can read every indexed file.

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

The first start downloads the images and
[Bekko A25M Q8_0 (137 MB)](https://huggingface.co/hotchpotch/bekko-embedding-v1-a25m-GGUF).
The folder check runs before the model download. If it fails, check the path in
`.env` and [the permissions](#permission-denied). An exported `FYRR_NOTES` overrides
the file.

Once a search returns a hit, the wait ends. Larger folders keep indexing.
In either shell, ask about one of your documents.

```sh
docker compose exec -T fyrr python3 /cache reader search 'Jak obnovím data ze zálohy?' --limit 3
```

The Czech question finds the English [backup note](../examples/quickstart/handbook/backup.md)
in the sample. The `/cache` script loads the private identity and runs fyrr.

From here on, fyrr looks at the folder every 30 seconds, and publishes and picks up
changes every five seconds. New text also needs time for its embedding.

## Connect an agent

Keep the cache running. Choose your agent and follow **Local Compose**.

[Claude Code](connect.md#claude-code) · [Codex](connect.md#codex) ·
[Cursor](connect.md#cursor) · [VS Code](connect.md#vs-code) ·
[Claude Desktop](connect.md#claude-desktop) · [OpenCode](connect.md#opencode)

If you used the old multi-file example, update your agent command from
`cache reader serve` to `python3 /cache reader serve`. The first run builds a
separate index for the configured path.

[Check that the agent searches](connect.md#check-that-the-agent-searches).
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

The [Compose file](../examples/local-cache/compose.yaml) is set up for agents. It
[answers in short plain text](reader-writer.md#reader) (`reader.mcp_format = "compact"`),
tells the agent when to search (`reader.instructions`), and stores the
[token positions](tuning.md#the-size-of-the-positions) that `phrase` needs.

## Check that it works

```sh
docker compose ps
docker compose exec -T fyrr python3 /cache health
```

The health check waits for a real hit on startup, then checks the model and looks for
[failed syncs](operations.md#metrics). Watch the import with `docker compose logs -f fyrr`.

| What you see | What it means | What to do |
| --- | --- | --- |
| `degraded: dense` in an answer to the agent, `"degraded":["dense"]` in the terminal | The model did not answer in time. Matches by meaning can be missing | Search again. If it stays, run `docker compose up --wait` |
| `worker_failed` and `retry_at` in `docker compose logs fyrr` | A sync failed. The last published notes stay searchable | Fix the cause, such as a directory that cannot be read. fyrr tries again on its own |
| `check` exited with code 1 | No matching files, or a permission problem | Run `docker compose logs check`. Fix the folder and repeat `docker compose up --wait` |
| Healthy, but an edit is missing | The edit waits for publication, or the file is in [quarantine](architecture.md#terms) | Look at `pending_envelopes` (waiting batches) and `quarantine` in `docker compose exec -T fyrr python3 /cache writer status` |

To test the published index itself, run `docker compose exec -T fyrr python3 /cache reader check`.

## Stop, switch folders, start over

| You want to | Do this |
| --- | --- |
| Stop, and keep everything | `docker compose down` |
| Start again | `docker compose up --wait`. Files that did not change need no new embedding |
| Index another folder | Change the absolute path in `.env` and run `docker compose up --wait`. Each path gets its own index, mirror and identity |
| Refresh the images | Run `docker compose pull` then `docker compose up --wait`. The named volumes survive both |
| Move from 0.1.x to 0.2.0 | Delete the cache. The [compatibility promise](upgrades.md#compatibility) starts with 0.2.0 |

Docker restarts both services after a reboot unless you stopped them. Reusing the
same path for unrelated files can show old matches until the next successful sync.
Use a new path or delete the cache first.

**`docker compose down --volumes` deletes all cached data,** also the identity key and the
model. Your original files are not touched.

The volumes hold private copies of your notes. A file that you remove from the folder
disappears from search, but earlier versions of it can remain on disk.

## Change what is indexed

The [Compose file](../examples/local-cache/compose.yaml) mounts your folder read-only. The
[local files connector](connectors/local-files.md) reads it with these settings:

- **Read:** `.md`, `.markdown` and `.txt` files in all subfolders, hidden ones too.
- **Skipped:** symlinks, and the directories `.git`, `node_modules`, `target`, `.venv`,
  `.obsidian` and `.trash`. Add your own to `sources.scope.exclude`.
- **Stored with each file:** its `title`, and the time it last changed as `updated_at`.
  Markdown files are split at their headings.

After editing the inline configuration in `compose.yaml`, run
`docker compose up --wait --force-recreate`. Otherwise Compose can keep using
the old settings. The named volumes survive recreation.

## Troubleshooting

### Permission denied

Run `docker compose logs check`. The check names the folder and counts unreadable
matching files and subfolders. It cannot count what is inside a closed directory.
On Linux, container UID 10001 can map to a different host UID, especially with
rootless Docker. Read the mapping from the check container and grant that host
UID read and directory traversal access. Replace `$HOME/notes` with your folder.
If `setfacl` is missing, install the `acl` package.

```sh
host_uid=$(docker compose run --rm --no-deps --entrypoint cat check /proc/self/uid_map |
  awk '$1 <= 10001 && 10001 < $1 + $3 {print $2 + 10001 - $1}')
test -n "$host_uid" && setfacl -R -m "u:${host_uid}:rX" -m "d:u:${host_uid}:rX" "$HOME/notes"
```

On Docker Desktop, make sure Docker can share the folder. Run
`docker compose up --wait` again after fixing access.

Do not change `user:` in `compose.yaml`. fyrr refuses to open its index, in the
`cache` volume, when it belongs to another UID.

### The first start takes long

Embedding on a CPU is slow, but it happens once for each text.
`docker compose logs -f fyrr` shows the progress. The model uses all physical cores by
default (`--threads -1`). To limit it, add `FYRR_EMBED_THREADS=4` to `.env`.

### A file is missing

Files over `writer.document_max_bytes` and files that are not UTF-8 go into
[quarantine](architecture.md#terms). Other files keep syncing.

fyrr splits long files into chunks of up to 16 KiB. Bekko accepts 8,192 tokens. A Markdown
image encoded in base64 can exceed that. In 0.2, split the file or move it
out of the folder to let the sync finish.

**Automatic retries need v0.3.0.** The writer [tries smaller
pieces](architecture.md#when-a-model-refuses-a-text-needs-v030). If that fails,
`writer status` counts the file under `embedding_text_refused`. The last good
version stays searchable. Edit the refused text to try it again. To retry unchanged
text after a service update, set `local_cache` in the Compose file's `[embedding]`
table to a fresh directory under `/home/fyrr` and recreate the containers as
[above](#change-what-is-indexed).

## When to add a model

Start with [keyword search only](configuration.md#without-an-embeddings-service)
(needs v0.3.0) if people look up names, ticket numbers or error codes. Add a model
if they ask in other words or another language. For example, only hybrid search
found the Czech note about borrowing tools for “Who can lend me a drill?”
Adding a model later requires a [new namespace and a fresh sync](upgrades.md#namespace-formats).

We searched 12 short Czech notes. Each row has one query per note. Each cell gives
two counts out of 12. The first counts the intended note at rank one, the second
anywhere in the top three. Hybrid combines keywords with Bekko. The local cache
turns on accent folding (`ascii_folding`).

| Queries | Keywords, folding off | Keywords, folding on | Hybrid, folding off | Hybrid, folding on |
| --- | ---: | ---: | ---: | ---: |
| Names, codes and exact words | 12 / 12 | 11 / 12 | 12 / 12 | 12 / 12 |
| Czech terms with accents | 12 / 12 | 12 / 12 | 12 / 12 | 12 / 12 |
| The same terms without accents | 0 / 0 | 12 / 12 | 10 / 11 | 10 / 12 |
| Czech questions in other words | 5 / 5 | 5 / 5 | 9 / 12 | 9 / 12 |
| The same questions in English | 0 / 1 | 0 / 1 | 9 / 12 | 9 / 12 |

For missing accents alone, [turn on folding](tuning.md#the-analyzer-of-the-text)
before creating the namespace. Keep it off if accents distinguish important words.
With folding, keyword search ranked the note about a passport (`pas`) above the one
about a seat belt for `pás`. Try your own questions before deciding. These counts
describe a small, hand-written sample.

### Repeat the comparison

From a checkout with the [Linux build tools](../CONTRIBUTING.md#build-host)
and Docker Compose, run the following commands (needs v0.3.0).

```sh
scripts/doctor
scripts/cargo build --locked -p fyrr
scripts/bench-keyword-hybrid > target/keyword-hybrid.json
```

The [benchmark](../scripts/bench-keyword-hybrid) starts a separate Compose project,
downloads the model, and exposes it on a temporary loopback port. It syncs the same
files into four fresh namespaces, prints the counts and saves each query, expected
file and ranked hits in the JSON file. It removes the indexes and model volume on exit.

The [recorded run](assets/keyword-hybrid.json) used a full debug build at
`50025e813` on Linux with an Intel Core i9-12900H and local storage. That checkout
still reports `0.2.1`. The released 0.2.1 binary cannot create keyword-only namespaces.

The hybrid runs used the llama.cpp image and `bekko-embedding-v1-a25m` Q8_0 pinned
in the [Compose file](../examples/local-cache/compose.yaml), with two CPU threads,
384 dimensions and `dense_weight = 0.8`. The keyword-only runs omitted `[embedding]`.

## The embedding model

[Bekko A25M](https://huggingface.co/hotchpotch/bekko-embedding-v1-a25m) is small and fast
on a CPU, and knows over 100 languages. Its license is MIT. It makes vectors with 384
dimensions and needs no prompts. The configuration gives vector matches 80% of the weight in
[hybrid search](guides/hybrid-search.md), so that a passage in another language can win
over common words of your question.

If you ask in the language of your notes, set `dense_weight` to `0.5` in
[`compose.yaml`](../examples/local-cache/compose.yaml) before the first start. fyrr then
[finds more of them](tuning.md#which-weight-to-choose). An index keeps the weight it was
built with, and with another one in the file fyrr stops with `namespace_settings_fixed`.
To change it later, [build the index again](#use-another-model).

The model runs only on an internal network. The download job checks the model's
SHA-256 and never sees your notes. No ports are published. **fyrr can reach the
internet.** To add a public [RSS feed](connectors/rss.md), uncomment the last
block in the Compose file, set the origin and path and run
`docker compose up --wait --force-recreate`.

### Use another model

You can use any GGUF embedding model that `llama.cpp` supports, such as Voyage 4 Nano or
EmbeddingGemma. A larger one can find better matches, but is slower and needs more memory.

1. In [`compose.yaml`](../examples/local-cache/compose.yaml), change the download URL, the
   SHA-256 digest, `--model`, `--alias` and `--pooling`. Set `--batch-size` and
   `--ubatch-size` to the most tokens that the model accepts, and `--ctx-size` to that
   number times `--parallel`.
2. In the same file, change `embedding.model` and
   `embedding.dimensions`. If the model needs prompts, set
   `embedding.roles.document.prefix` and `embedding.roles.query.prefix`.
3. Build the index again: `docker compose down --volumes && docker compose up --wait`.

## Use a local build

To test a checkout, create `.env` beside its `examples/local-cache/compose.yaml`
and run this from that directory. It builds and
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
