# Quickstart

Why did checkout releases move to Tuesday, and who has to approve them?
Search a ticket, a discussion and a decision on your own machine. Docker Compose
2.23.1 or later runs fyrr and the multilingual model on your CPU. You need no
account, API key or host networking.

## 1. Get the Compose file and sample notes

Start in an empty directory. To use your own folder instead, follow
[Local cache](local-cache.md).

**Linux and macOS** (Unix shell)

```sh
base=https://raw.githubusercontent.com/fyrr-ai/fyrr/main/examples
curl -fsSLO "$base/local-cache/compose.yaml"
mkdir handbook
for note in ticket discussion deploys backup; do
  curl -fsSL "$base/quickstart/handbook/$note.md" -o "handbook/$note.md"
done
notes=$(printf '%s' "$PWD/handbook" | sed "s/'/\\\\'/g")
printf "FYRR_NOTES='%s'\n" "$notes" > .env
```

**Windows with Docker Desktop and WSL2** (PowerShell)

```powershell
$base = 'https://raw.githubusercontent.com/fyrr-ai/fyrr/main/examples'
Invoke-WebRequest "$base/local-cache/compose.yaml" -OutFile compose.yaml
mkdir handbook
foreach ($note in 'ticket','discussion','deploys','backup') {
  Invoke-WebRequest "$base/quickstart/handbook/$note.md" -OutFile "handbook/$note.md"
}
$notes = "$PWD\handbook".Replace("'", "\'")
Set-Content -Encoding utf8 .env "FYRR_NOTES='$notes'"
```

## 2. Start the cache

```sh
docker compose up --wait
```

The first start downloads the images and model. The wait ends as soon as a search
returns a hit. If `check` fails, run `docker compose logs check` for the folder and
the fix. See [permission denied](local-cache.md#permission-denied).

## 3. Search in either shell

```sh
docker compose exec -T fyrr python3 /cache reader search 'Why did checkout releases move to Tuesday?' --limit 3
docker compose exec -T fyrr python3 /cache reader search 'Jak obnovím data ze zálohy?' --limit 1
```

Read `root_id` and the excerpt in each hit. The [ticket](../examples/quickstart/handbook/ticket.md)
describes the failed Friday rollout, the [discussion](../examples/quickstart/handbook/discussion.md)
explains weekend staffing and the [decision](../examples/quickstart/handbook/deploys.md)
requires the payments lead to sign off on the rollback plan.
The Czech question about restoring data finds the English `backup.md`.

## 4. Try your own notes (optional)

Change `FYRR_NOTES` in `.env` to an absolute path and run `docker compose up --wait`
again. Each path gets its own index. The [local cache](local-cache.md) tracks edits
and deletions. Stop it with `docker compose down` when you finish.

## 5. Ask Claude Code

With the sample running, register the reader from the same directory.

```sh
claude mcp add fyrr-notes --scope user -- docker compose --env-file "$PWD/.env" -f "$PWD/compose.yaml" exec -T fyrr python3 /cache reader serve
```

Start Claude Code and ask it to use the notes.

> Use fyrr to explain why checkout releases moved to Tuesday and who approves them.
> Cite the ticket, the discussion and the decision.

A hosted agent can send the results to its model provider.

## Next steps

| You want to | Go to |
| --- | --- |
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
scripts/cargo build --locked -p fyrr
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
claude mcp add fyrr-notes --scope user \
  -- "$PWD/target/debug/fyrr" --config "$FYRR_CONFIG" reader serve
```

Start Claude Code from this shell and ask it to find the backup instructions in fyrr.
The toy service in this build matches words, so ask in English.

## See permissions in action

[`permissions.toml`](../examples/quickstart/permissions.toml) indexes two folders with
different readers. Ada is in `grp:engineering` and finds the handbook, but nothing of the
payroll. Grace is in `grp:finance` and finds the payroll. If Ada asks for the payroll
document by its ID, she gets the same empty answer as for a document that does not exist.

In a checkout that you have built, this command tests the source build with both identities.

```sh
examples/quickstart/run
```

With `--s3`, it uses an S3 server in Docker instead of a local directory.
