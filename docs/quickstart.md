# Quickstart

> **In short**
>
> - You index two small notes on your own machine, search them, and let Claude Code
>   answer from them. Then you point fyrr at your own folder.
> - You need Linux and Docker. No account and no API key.
> - Other ways to start: [build fyrr from source](#build-from-source), or run the
>   [local cache](local-cache.md), which watches a folder and searches it by meaning.

You need Docker, `curl`, `openssl` and Python 3, and for step 5
[Claude Code](https://claude.com/claude-code). Run all commands in one shell. `jq` is
optional; it makes the results easier to read.

## Fastest: the published image

### 1. Get two notes and an embedding service

```sh
mkdir -p fyrr-try/notes && cd fyrr-try
echo 'To restore a backup, run the restore job and verify the checksum.' > notes/backup.md
echo 'Deploys go out every Tuesday after the release review.' > notes/deploys.md

curl -fsSLO https://raw.githubusercontent.com/fyrr-ai/fyrr/v0.2.1/examples/quickstart/toy-embeddings.py
python3 toy-embeddings.py &
```

To search by meaning, fyrr asks an embedding service to turn each text into a vector. This
toy service runs on your machine and costs nothing, but it only compares words. You
replace it with a real one [later](#next-steps). Keep it running while you search.

### 2. Describe what to index

```sh
(umask 077; openssl rand -hex 32 > identity.key)
export FYRR_IDENTITY_KEY="$(cat identity.key)"
cat > fyrr.toml <<'TOML'
[namespace]
name = "notes"                       # the name of this index

[storage]
uri = "file:///home/fyrr/index"      # a directory in the Docker volume

[embedding]                          # the toy service
endpoint = "http://127.0.0.1:8089/v1"
model = "toy-hash-1024"
dimensions = 1024
reader_live = true                   # searches may call it as well

[embedding.spend]                    # required limit, in millionths of a dollar
limit_microusd = 100000
max_call_microusd = 1

[identity]                           # who is searching: you
stdio_user = "me"
stdio_readers = ["usr:me"]           # usr: is a person, grp: a group
hashing_key = { env = "FYRR_IDENTITY_KEY" }

[[sources]]                          # what to index, and who may read it
id = "notes"
type = "local-files"
permissions = "fixed"
readers = ["usr:me"]

[sources.scope]
paths = ["/notes"]
include = ["**/*.md"]
TOML
```

fyrr stores the names of readers only as hashes, made with the key in `identity.key`. Keep
that file. With another key, every search is refused (`authorization_unavailable`).

### 3. Index the notes

Define `fyrr` as a short name for the container, then create the index and fill it:

```sh
export NOTES="$PWD/notes"
fyrr() {
  docker run --rm -i --network host -e FYRR_IDENTITY_KEY \
    -v "$PWD/fyrr.toml:/etc/fyrr/fyrr.toml:ro" -v "$NOTES:/notes:ro" \
    -v fyrr-quickstart:/home/fyrr ghcr.io/fyrr-ai/fyrr:0.2.1 --config /etc/fyrr/fyrr.toml "$@"
}
fyrr writer namespace create
fyrr writer sync
fyrr writer commit
```

- `namespace create` makes an empty index. You need it once.
- `sync` reads the folder and prepares what is new. Look for `"upserts":2` and
  `"failed":false` in its report.
- `commit` publishes it. Only now can a search find it.

Each command warns that every listed reader may read every document. That is right here:
the list holds only you.

### 4. Search

```sh
fyrr reader search 'How do I restore a backup?' --limit 3 \
  | jq '.hits[] | {root_id, score, text: .excerpt.text}'
```

```json
{
  "root_id": "backup.md",
  "score": 0.6155292893150024,
  "text": "To restore a backup, run the restore job and verify the checksum."
}
{
  "root_id": "deploys.md",
  "score": 0.13447071068499755,
  "text": "Deploys go out every Tuesday after the release review.\n"
}
```

### 5. Ask Claude Code

Add fyrr to Claude Code, then start Claude Code from the same shell. It passes
`FYRR_IDENTITY_KEY` on to fyrr:

```sh
claude mcp add fyrr --scope user \
  -- docker run --rm -i --network host -e FYRR_IDENTITY_KEY \
  -v "$PWD/fyrr.toml:/etc/fyrr/fyrr.toml:ro" -v fyrr-quickstart:/home/fyrr \
  ghcr.io/fyrr-ai/fyrr:0.2.1 --config /etc/fyrr/fyrr.toml reader serve
claude
```

Ask:

> Use fyrr to answer: How do I restore a backup? Quote the note.

Claude calls the tools `search` and `fetch`, and quotes "To restore a backup, run the
restore job and verify the checksum."

### Use your own notes

Point `NOTES` at your folder and publish again:

```sh
export NOTES="$HOME/notes"
fyrr writer sync && fyrr writer commit
```

The two sample notes disappear, and the `.md` files of your folder and its subfolders
appear. For other text files, add a pattern such as `"**/*.txt"` to `include`. Repeat the
last line whenever your notes change.

A first load may take longer than the ten minutes that one sync has. Then run
`fyrr writer sync --timeout 1h && fyrr writer commit`. If you stop it, run the same line
again: finished batches are kept ([interrupted
syncs](deployment.md#when-a-run-is-interrupted)).

## When something does not work

| What you see | What to do |
| --- | --- |
| Claude Code lists fyrr as failed under `/mcp` | Start Claude Code from a shell that has `FYRR_IDENTITY_KEY`. In a new shell, first run `export FYRR_IDENTITY_KEY="$(cat identity.key)"` in `fyrr-try` |
| The sync fails with `embedding_provider_unavailable` | Start `toy-embeddings.py` again |
| A search answers with `"degraded":["dense"]` | The embedding service did not answer, so the search used words alone. Start it again |
| The sync fails with `provider_failure` | The container runs as another user and cannot read your folder. `chmod -R o+rX "$NOTES"` lets it in, and with it every other user of this machine. For private notes, [install fyrr](deployment.md#downloadable-binaries) instead: it then runs as you |
| All documents disappeared after a sync | Check the path in `NOTES`. Docker creates a folder that does not exist, and fyrr then finds it empty |
| A search does not find what you added | Run `fyrr writer sync && fyrr writer commit` |

To remove everything again:

```sh
claude mcp remove fyrr --scope user
docker volume rm fyrr-quickstart
kill %1                              # the toy embedding service
```

## Next steps

| You want to | Go to |
| --- | --- |
| Search by meaning, with a real model | [Embedding](configuration.md#embedding). An index belongs to one model, so use a new `namespace.name` |
| Search your notes all the time, without any commands | [Local cache with Docker Compose](local-cache.md) |
| Add Slack, GitHub, Google Drive or another service | [Add a source](connectors/README.md#add-a-source) |
| Write documents from your own program | [Test against local storage](guides/testing.md), the first of six short guides |
| Use Codex, ChatGPT or another client | [Connect an agent](connect.md) |
| Share one index with your team or company | [Deployment](deployment.md) |
| Understand what sync and commit do | [How fyrr works](architecture.md) |

## Build from source

You need Linux (x86-64 or aarch64), git, curl, openssl, Python 3.11+, rustup, uv, a C
compiler (GCC 12+ or Clang 6+), jq, binutils and about 10 GiB free. Run everything from
the checkout, in one shell.

### 1. Build and start toy embeddings

```sh
git clone https://github.com/fyrr-ai/fyrr.git
cd fyrr
export PATH="$HOME/.cargo/bin:$PATH"
scripts/doctor --local
cargo build --locked -p fyrr
export PATH="$PWD/target/debug:$PATH" VIRTUAL_ENV="$PWD/connectors/.venv"
python3 examples/quickstart/toy-embeddings.py &
```

`scripts/doctor` checks your tools and creates the Python environment of the connectors.
`VIRTUAL_ENV` tells fyrr where that environment is.

### 2. Index the sample handbook

Copy the [example configuration](../examples/quickstart/fyrr.toml), and let it store the
index in your home directory:

```sh
mkdir -p "$HOME/.config/fyrr"
export FYRR_CONFIG="$HOME/.config/fyrr/quickstart.toml"
sed "s|/home/you/|$(realpath "$HOME")/|" examples/quickstart/fyrr.toml > "$FYRR_CONFIG"
[ -f "$HOME/.config/fyrr/identity.key" ] || (umask 077; openssl rand -hex 32 > "$HOME/.config/fyrr/identity.key")
export FYRR_IDENTITY_KEY="$(cat "$HOME/.config/fyrr/identity.key")"

fyrr config check
fyrr writer namespace create
fyrr writer sync && fyrr writer commit
fyrr reader search 'How do I restore a backup?' --limit 3
```

The first hit is `backup.md`. To index your own notes, change `paths` in the configuration
to their absolute path. Keep this index on a local disk, for one user on one machine. To
share one, use a [bucket](deployment.md).

In a new shell, go back to the checkout and repeat the `export` lines of both steps.

### 3. Connect Claude Code

```sh
claude mcp add fyrr --scope user \
  -- "$PWD/target/debug/fyrr" --config "$FYRR_CONFIG" reader serve
```

Start Claude Code from this shell and ask the question from
[step 5 above](#5-ask-claude-code).

## See permissions in action

[`permissions.toml`](../examples/quickstart/permissions.toml) indexes two folders with
different readers. Ada is in `grp:engineering` and finds the handbook, but nothing of the
payroll. Grace is in `grp:finance` and finds the payroll. If Ada asks for the payroll
document by its ID, she gets the same empty answer as for a document that does not exist.

In a checkout that you have built, this command runs the whole quickstart and checks both
people:

```sh
examples/quickstart/run
```

With `--s3`, it uses an S3 server in Docker instead of a local directory.
