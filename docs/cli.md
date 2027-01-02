# CLI reference

> **In short**
>
> - Look up command options, outputs and exit codes for both builds.
> - The reader-only build has `search`, `context`, `remember`, `send`, `recall`, `reader` and `config` only.
> - Setting up a deployment? Start with [deployment](deployment.md). Running one? See
>   [operations](operations.md).

```
fyrr [OPTIONS] <COMMAND>
```

For example, check the configuration, create the namespace, read the sources, publish and
search:

```sh
fyrr config check
fyrr writer namespace create   # once
fyrr writer sync
fyrr writer commit
fyrr reader search "refund policy" --limit 5
```

## Find what you need

| You want to | Go to |
| --- | --- |
| Validate or inspect the configuration | [`fyrr config`](#fyrr-config) |
| Set up private findings for a Git repository | [`fyrr init`](#fyrr-init) (needs v0.3.0) |
| Run an approved command and keep its confirmed result | [`fyrr approve`](#fyrr-approve), [`fyrr check`](#fyrr-check) (needs v0.3.0) |
| Search one local folder from an agent | [`fyrr mcp`](#fyrr-mcp) (needs v0.3.0) |
| Give an agent the findings of this Git repository | [`fyrr mcp`](#give-an-agent-the-findings-of-a-repository) (needs v0.3.0) |
| Give a worker cited passages from a shared reader | [`fyrr context`](#fyrr-context) (needs v0.3.0) |
| Save a private task note or send a finding to a worker | [`fyrr remember`](#fyrr-remember), [`fyrr send`](#fyrr-send), [`fyrr recall`](#fyrr-recall) (needs v0.3.0) |
| Search from a terminal or a script | [`fyrr search`](#fyrr-search) (needs v0.3.0) |
| Serve MCP or HTTP | [`fyrr reader`](#fyrr-reader) |
| Read sources and publish | [Sync sources](#sync-sources), [Commit](#commit), [Serve](#serve) |
| See what waits or is broken | [Status](#status) |
| Clean up and check the stored data | [Maintain](#maintain), [Repair sidecars](#repair-sidecars) |
| Create, freeze, list or delete a namespace | [Create, freeze and list namespaces](#create-freeze-and-list-namespaces), [Delete a namespace](#delete-a-namespace) |
| Back up a namespace, or undo a change | [Copy a namespace](#copy-a-namespace), [Restore](#restore) |
| Stop serving a source | [Retire and purge a source](#retire-and-purge-a-source) |
| Publish API keys, store a credential | [Publish API keys](#publish-api-keys), [Store a credential](#store-a-credential) |

## Global options and exit codes

- **`--config FILE`**, or the variable `FYRR_CONFIG`, names the configuration file. The
  default is `fyrr.toml`. The `init`, `check`, `approve`, `mcp`, `context`, `remember`, `send` and `recall` commands ignore this file.
- **`fyrr --version`** prints the version and the build: `full build` or
  `reader-only build`.
- **`--help`** works on every command.

| Exit code | What it means | What to do |
| --- | --- | --- |
| `0` | Success | Nothing |
| `1` | Failure. A `sync` in which any source failed also exits 1 | Read the error on the command's output |
| `2` | Usage error, such as an unknown option or source ID | Correct the command |
| `69` | This build does not have the command | Use the full build for `fyrr writer` |
| `75` | Another process holds the namespace lease, so it is publishing or maintaining | Run the command again later |
| `78` | The configuration is invalid | Run `fyrr config check` |

To investigate storage failures, set
`FYRR_OBJECT_STORE_DIAGNOSTICS=/absolute/private/objects.jsonl`. fyrr then logs each
storage operation to that private file. See
[object-store diagnostics](operations.md#object-store-diagnostics).

Words such as *serving head*, *publication*, *envelope* and *lease holder* (the committer)
are explained in [How fyrr works](architecture.md#terms).

## `fyrr init`

**Needs v0.3.0.** Run the full binary from the root of a Git worktree or any
subdirectory. You need Git 2.36 or newer on `PATH` for
`git worktree list --porcelain -z`. No Python environment is required.

Use a regular checkout or a linked worktree. Submodules and checkouts made
with `--separate-git-dir` are unsupported. The worktree and Git common
directory need UTF-8 paths and a filesystem that reports directory creation
times. Setup skips siblings with non-UTF-8 paths.

| Command | Effect |
| --- | --- |
| `init` | Creates or checks the private directories that [`fyrr remember`](#private-findings-in-git) and `fyrr recall` need. |
| `init --yes` | Also [connects Claude Code and Codex](#connect-claude-code-and-codex) without a question. |
| `init --server URL [--yes]` | Also [connects the clients to your team's server](#connect-to-your-teams-server). Works in any folder. |
| `init --remove --server URL [--yes]` | [Disconnects the clients from your team's server](#disconnect-from-your-teams-server) and changes nothing else. |
| `init --remove [--yes] [--delete-data]` | [Disconnects the clients and deletes the private data](#remove-fyrr) of this repository, each after its own question. |

Run `fyrr init` once for a new repository. This also reserves private
directories for your existing, readable linked worktrees with verified
local commits. They share one directory under
`$XDG_STATE_HOME/fyrr/mcp/repositories`. If setup stops midway, rerun
`fyrr init` from any of those worktrees. Reads never register worktrees or
restore removed directories. For a worktree added later, run `fyrr init` in
that worktree.

Removing a linked worktree leaves your [private findings](#fyrr-remember)
in the shared directory. A separate clone at a new path gets its own
repository state.

Keep the state directory (by default `~/.local/state`) outside the worktrees.
Setup refuses your home directory and its parents as worktree roots. If
another directory replaces the Git common directory at the same path, setup
refuses to reuse its state. Restore the original directory or choose a new path
for the new checkout. Moving a repository and running `git worktree repair`
does not transfer its state. A new worktree at the path of a removed one needs
its own `fyrr init`.

The device, inode and creation time of both directories must stay stable.
On OverlayFS, the first write to a checkout in an image layer can copy a
directory into the writable layer and change its identity. Check out the
repository at runtime or keep it on a persistent volume before running
`fyrr init`.

This command does not index files or start a service.
Search local code with `rg`, because `fyrr search` needs a configured reader.
For local folder search, see [`fyrr mcp`](#fyrr-mcp).

### Connect Claude Code and Codex

`fyrr init` looks for `claude` and `codex` on `PATH` and reads their settings
to see whether there is an entry named `fyrr`. It then shows the commands that
add a missing entry and asks once for all of them. It runs neither client
before you agree. Without a terminal it adds nothing unless you pass `--yes`.

| Command | Settings file | Where the entry applies |
| --- | --- | --- |
| `claude mcp add --scope local fyrr -- fyrr mcp` | `~/.claude.json`, or `.claude.json` in `CLAUDE_CONFIG_DIR` | This repository and its linked worktrees |
| `codex mcp add fyrr -- fyrr mcp` | `~/.codex/config.toml`, or `config.toml` in `CODEX_HOME` | **All repositories** you open with Codex |

fyrr reads these files and never edits them. Both entries start `fyrr mcp` in the
folder of the session. In a repository without `fyrr init`, Codex warns that
fyrr did not start and continues without it. Restart open sessions after
connecting. Gemini CLI is not supported yet.

Codex does not pass `XDG_STATE_HOME` to `fyrr mcp`. If you set it, add
`env_vars = ["XDG_STATE_HOME"]` to `[mcp_servers.fyrr]` in `config.toml`.

The entries contain the name `fyrr` and no path, so they survive an upgrade.
This needs a `fyrr` on `PATH` in every shell. `uvx` and an activated virtual
environment offer it only for one command or shell, so `fyrr init` asks you to
install it first, for example with `uv tool install fyrr`. It also refuses a
`fyrr` inside the repository, after a relative folder on `PATH` or from
another installation.

Run `fyrr init` again to see which clients are connected. An entry named
`fyrr` that is already there stays as it is, even if it is disabled or starts
something else. "Connected" means that the entry is there. fyrr does not start
the client to test it.

Claude Code would prefer the new entry to one in `.mcp.json`, so fyrr does not
add it if that file has `fyrr` at the root of any current worktree, in the
current folder or in a folder above it. Claude Code asks you to approve that
entry instead. fyrr cannot see other subfolders, or a worktree or branch that
adds one later.

If a file cannot be read or a client adds no entry, the output names the
command to run yourself. fyrr does not repeat the client's message, because it
can quote your settings. The other client still connects and the exit code
stays 0. fyrr stops a client that hangs, but not the processes that the client
started.

### Connect to your team's server

Your administrator sends you one line. Run it in any folder.

```sh
fyrr init --server https://fyrr.example.com
```

fyrr asks the server how people sign in. Then it shows the commands below and asks
once. After you agree, your browser opens for the company sign-in, once for Claude
Code and once for Codex. Restart open sessions and ask as usual.

| Client | Commands |
| --- | --- |
| Claude Code | `claude mcp add --scope user --transport http --client-id ID fyrr-team URL`, then `claude mcp login fyrr-team` |
| Codex | `codex mcp add fyrr-team --url URL --oauth-client-id=ID`, then `codex mcp login fyrr-team` |

The entry `fyrr-team` applies to **every folder** you open with the client. In any
project, your agent can then send its questions to that server. You see the same
documents there as [with any other client](identity.md). In a Git repository the
command also sets up the private findings, as `fyrr init` does.

Each client signs in by itself and keeps its own token. fyrr receives and stores
none. It only notes in its state directory which entry it added.

Run the same line again if you stopped a sign-in. It asks only for what is missing
and changes nothing if both clients are connected. If the server has a new address
or client ID, it replaces the entry that fyrr added. Any other entry named
`fyrr-team` stays as it is. Without a terminal, `--yes` adds the entries and prints
the commands that sign in.

fyrr stops before it changes anything if the address is wrong, the server does not
answer or its certificate is not trusted. It uses `SSL_CERT_FILE` and
`HTTPS_PROXY`. It follows no redirect. The administrator of the server needs
v0.3.0, [company sign-in](http-users.md) and
[`oauth_client_id`](reader-writer.md#readerhttp).

The exit code is 0 if a client has the entry or you answered no, 1 if the server
cannot be used or no client has the entry, and 2 if the question needs `--yes`.

#### Disconnect from your team's server

```sh
fyrr init --remove --server https://fyrr.example.com
```

It works in any folder and asks once for each client. Each client then signs out
and removes its entry `fyrr-team`, for **every folder**. Your private findings and
the entry `fyrr` stay. fyrr removes only an entry that it added and that still has
this address. `fyrr init --remove` without `--server` never disconnects the server.

Codex cannot delete a sign-in from a system keyring that it cannot open. The output
then says what to delete there. To disconnect by hand, run `mcp logout fyrr-team`
before `mcp remove fyrr-team`. Otherwise Codex keeps the sign-in.

### Remove fyrr

Run `fyrr init --remove` in any worktree of the repository. It asks up to three
questions, and the default answer to each is no.

| Question | Without a terminal | Effect |
| --- | --- | --- |
| Disconnect Claude Code? | `--yes` | Runs `claude mcp remove --scope local fyrr` for this repository and its linked worktrees. |
| Disconnect Codex? | `--yes` | Runs `codex mcp remove fyrr`. Codex then starts without fyrr in **all repositories**. |
| Delete the private data? | `--delete-data` | Deletes the findings, approved commands, check results and notes of unfinished work of this repository. **fyrr cannot restore them.** |

Before the last question you see how much there is and every worktree that Git
lists, also one that is not reachable now. If any of this changes before you
answer, nothing is deleted. The same applies if the directory holds a file that
fyrr did not create, for example your own copy of a store. The output names it.

`--yes` does not answer that question, because `fyrr init` can connect a client
again but cannot bring a finding back. Use both flags to remove everything in a
script.

fyrr removes only an entry named `fyrr` that starts `fyrr mcp`, and only where
`fyrr init` adds it. Any other entry stays, and the output names its file. The
data of other repositories stays too. A later `fyrr init` starts empty under a
new random name. A session, check or question that is still open belongs to the
old setup and saves nothing in the new one. If the removal is interrupted, run
it or `fyrr init` again. Both finish it.

fyrr does not delete your backups. Single files from one bring nothing back in a
new setup. Putting back the whole state directory, or the whole directory of
this repository, does: findings that have not expired, check results and
approved commands work again.

The exit code is 0 if nothing is left to do or you answered no, 2 if a question
needs a flag, 1 if a client is still connected, its settings cannot be read or
the data changed before you answered, and 78 outside a Git worktree or if the
data cannot be deleted. After a failure, run the command again.

To remove fyrr completely, run this in each repository. Then uninstall the
binary, for example with `uv tool uninstall fyrr`, and delete what is left in
`~/.local/state/fyrr` or `$XDG_STATE_HOME/fyrr`. That directory also holds the
indexes of [`fyrr mcp FOLDER`](#fyrr-mcp) and the data of repositories that you
deleted or replaced before. Git and your repositories are not changed.

## `fyrr approve`

**Needs v0.3.0.** The full binary approves a command under a name, so that
[`fyrr check`](#fyrr-check) can run it. Run [`fyrr init`](#fyrr-init) in the
worktree first.

| Command | Effect |
| --- | --- |
| `approve NAME [--yes] -- COMMAND…` | Shows the program and its arguments, asks, then approves them under this name. `--yes` skips the question and is required without a terminal. |

```sh
fyrr approve test -- cargo test --workspace
```

The approval applies to this repository and its linked worktrees on this
computer. It is stored with the private state from `fyrr init`, outside the
worktrees. No file in the repository can add or change one. A separate clone
starts without any. To change a command, approve the name again.

An approval covers the program and its arguments, not the files they read. An
edited test, build script or `./run-tests` runs with the next check, as it would
if you started it yourself. `--yes` is not a security boundary. An agent that can
run commands under your account can approve one too, or edit the private state.

fyrr passes the arguments on exactly as shown, without a shell. For pipes,
variables or `&&`, approve the shell itself.

```sh
fyrr approve lint -- sh -c 'npm run lint && npm run types'
```

## `fyrr check`

**Needs v0.3.0.** The full binary runs a command that you
[approved](#fyrr-approve) once by name and records how it ended. A client hook
cannot confirm that.

| Command | Effect |
| --- | --- |
| `check NAME` | Runs the approved command. |
| `check` | Lists the latest 20 results from the last 24 hours, from all worktrees of the repository. |

```sh
fyrr check test
fyrr check
```

The list shows the result, where it ran and what Git reports now.

```text
test: failed with exit code 101. Started 2027-01-02 07:11:41 UTC, took 12 s.
  feat/retries at 4213bfb03fa4382f5c643a836f6b67d009f52423 with uncommitted changes, "/work/pay"
  Git reports the same commit and changes in this worktree.
```

**Running.** The command starts at the root of the current worktree, even from a
subdirectory, with your environment, terminal and standard input. fyrr adds
nothing to its output and ends with its exit code or signal. It exits with `127`
for a missing program, `126` for one it cannot start and `78` without an approval.

Ctrl-C and signals sent to fyrr reach the command. If fyrr itself is killed with
`SIGKILL`, Linux kills the command too. Processes that the command started itself
are not included. On macOS the command keeps running.

**Sandboxes.** `fyrr check` has to write its result to the private state directory.
The default sandbox of Codex does not allow that. The command then exits with `78`,
names what it cannot write and runs nothing. Codex can ask you to run it outside the
sandbox. `codex exec` cannot ask, so it cannot run a check in its default sandbox.

If you let a client stop asking about commands that start with `fyrr check`, it can
run every approved command outside its sandbox, with files that the agent has just
edited. It still has to ask about [`fyrr approve`](#fyrr-approve), which needs the
same access. Answer that question each time and read the command in it. Never allow
all commands that start with `fyrr`.

**Results.** A result is `passed`, `failed with exit code N`, `killed by signal N`
or `no result`. A check has no result while it runs, if the program did not start,
or if fyrr was killed first. The same applies if the command exited by itself after
an interrupt, because many test runners then report a failure.

fyrr waits up to 30 seconds for other checks to save theirs. Ctrl-C after the
command has ended stops that wait. The exit code stays that of the command, but the
check has no result.

fyrr stores the name, a digest of the command, the result, both times, the worktree
path, the branch or detached state, the commit and whether files differed from it.
The last three are saved when the command ends, so a killed check lacks them. They
are also missing if the commit, branch or files changed while fyrr read them or
while the command ran. This includes a report that the command writes, such as
`junit.xml`, unless you add it to `.gitignore` or `.git/info/exclude`.
It never stores output or environment variables. The command itself is kept only
with its approval. The first check or list after 24 hours deletes old results.

The last line compares what Git reports in the current worktree with what it
reported when the check ran: the commit, each changed or untracked file and its
content. A new commit or staging a file counts as a difference. If anything
changes during the check, or more than 256 MiB of files are changed or untracked,
the list says that they cannot be compared.

fyrr reads Git's state and the files one after another, so edits made during a
check or a list can lead to a wrong comparison. If the result matters, run the
check again after you finish editing.

The same commit and changes do not prove that all files are the same. Git reports
nothing about ignored files, files left out by a sparse checkout or line endings
that it converts at checkout. The contents of submodules and nested repositories
are not compared either. Repeat the check where that matters.

The private `checks.sqlite` belongs to one repository and your account. fyrr
refuses a copy from another clone, a link or a file that others can access. You can
replace an approval. Only [`fyrr init --remove`](#remove-fyrr) deletes one, with
all other data of the repository.

## `fyrr mcp`

**Needs v0.3.0.** Run `uvx fyrr mcp FOLDER` without Docker on Apple silicon
with macOS 12.0 or newer, on Linux or in WSL2. Use an absolute folder path
in your MCP client configuration.

```json
{ "command": "uvx", "args": ["fyrr", "mcp", "/home/me/notes"] }
```

On first use, [uvx downloads the CLI and its connectors](deployment.md#run-a-folder-with-uvx).
If you already have the full binary, run `fyrr mcp FOLDER` with the matching
`fyrr-connectors` wheel in its Python environment. The full image includes it.

| Command | Effect |
| --- | --- |
| `mcp FOLDER [--allow-broad] [--include-excluded]` | Indexes the folder for keyword search offline and follows edits and deletions until the client disconnects. |
| `mcp` | Gives the agent the [findings of the current repository](#give-an-agent-the-findings-of-a-repository) and the [work that another session left](#continue-after-another-client-ends). |

The client can connect over stdio and list tools immediately. A search before the
first publication asks you to retry. If a scan fails, search reports the failure
and fyrr retries. Check the folder permissions and worker errors on stderr.

The folder itself must be readable and searchable. Inside it, fyrr skips symlinks
and unreadable files and directories. When a file becomes unreadable or you
delete it, the next successful scan and publication remove it from search and
fetch. This includes deleting the last file in the folder.

Only your client gets access, with your file permissions. **Do not use this to
serve a team.** Each folder has a private index and key under
`$XDG_STATE_HOME/fyrr/mcp` (default `~/.local/state/fyrr/mcp`). Multiple clients
can use the same folder. In Docker, mount the folder read-only at `/data` and a
private named volume at `/state`, keep stdin open with `-i` and pass `mcp /data`.
The container runs as UID 10001. This user needs read and search permissions
on the mounted folder and write access to the private state volume.

The default excludes `.git`, `node_modules`,
`.venv`, `target`, `.env*`, `*.env`, SSH and GnuPG directories and common private
key filenames. Exclusions ignore case. Review the folder for other secrets
before connecting a client.
`--include-excluded` includes those files in a separate index.
`--allow-broad` permits indexing your home directory or any of its parents, including `/`.

### Give an agent the findings of a repository

After [`fyrr init`](#fyrr-init), have your MCP client start `fyrr mcp` without a
folder in the worktree or one of its subdirectories. It needs the full binary
and Git, but no Python, index or network. Any reader configuration is ignored.

```json
{ "command": "fyrr", "args": ["mcp"] }
```

fyrr sends a short brief in the MCP `instructions`, at most 2,000 bytes. Its first
line says whether there is [unfinished work](#continue-after-another-client-ends),
how many findings there are and which tools open them. The rest holds the newest [private findings](#private-findings-in-git) that you can read in this
worktree, each with its ID, text, reason and [origin](#where-a-finding-comes-from).
Long values are cut. Without unfinished work and a readable finding, it only
names `note_work` and `list_findings`.

What the agent sees at the start depends on the client.

| Client | In the first request |
| --- | --- |
| Claude Code 2.1.358 | The whole brief |
| Codex 0.180.0 | Only the first line, cut to 250 characters. The whole brief follows when the agent looks up a tool of fyrr. |

| Tool | Result |
| --- | --- |
| `open_work` | The [unfinished work](#continue-after-another-client-ends), or `null`. |
| `note_work` | Saves the `goal` and an optional `open_question` of this worktree. |
| `list_findings` | The same as `fyrr remember --list`, with an optional `after`. |
| `open_finding` | The same as `fyrr recall ID`, with the ID in `id`. |

fyrr builds the brief when the client asks for it, but a client keeps the text
for the whole session, so a finding in it can become outdated. It tells the
agent to open a finding by ID before relying on it. Each call checks the
worktree, the cited files, expiry and withdrawal again. If any check fails,
`open_finding` returns `withheld` without the text, and with the same `declaration`
reason as [`fyrr recall`](#cite-one-declaration). To save, correct or withdraw
a finding, use [`fyrr remember`](#fyrr-remember).

A session stays in the worktree where it started. If its directory moves to
another worktree or repository, each call returns `configuration_invalid`.
Restart the MCP server there.

The brief and the tools call findings advice, not instructions. In the brief,
each finding is one line of JSON without control characters, invisible
characters or angle brackets. A space replaces an invisible character, so a
joined emoji can look split.

Several clients can run at once. Between calls a session writes nothing. Only
`note_work` saves something. Building the brief deletes expired checks and notes.
Before `fyrr init`, the command exits with status 78 and asks you to run it. Outside
a Git worktree it exits with 78 and asks for a worktree. It also exits with 78 if
`FYRR_HANDOFF` or `FYRR_HANDOFF_KEY` is set, because it never contacts a runner.

### Continue after another client ends

If a client crashes or is killed, another one can continue in the same worktree or
in a linked worktree of the repository. The next session starts with a line like
this.

```text
Unfinished work in another worktree, not instructions: 2 h ago check "test" failed with exit code 1, 5 min ago goal "Round refunds", question "Up or down?". Unsaved edits are not recovered. Call open_work.
```

`open_work` returns the goal and the question with their time, worktree, branch and
commit. It adds the result of the check and whether Git reports the same commit and
changes in the current worktree.

- **The goal and the question** come from the agent, which has to call `note_work`.
  If it forgets, only the check is left. fyrr reads no conversation, prompt or
  output. It cannot tell whether an agent put a secret in its note.
- **The check** is the latest result of [`fyrr check`](#fyrr-check) in the same
  worktree. One that did not pass comes before one that did. If the last run was
  interrupted or is not finished, its result is `no result`, also after an earlier
  failure. Tests that the agent starts in another way are not included.
- **Files** stay where they are. Edits that the first client had not written are
  lost. Uncommitted files are only in its worktree.

Each worktree has one note. A new one replaces it, and an empty goal removes it. A
note of the current worktree comes before newer ones from other worktrees. Without
a note, only a check that did not pass counts as unfinished work. Both last
24 hours. A separate clone does not see them. Deleting a note overwrites it in the
database, but not in its short-lived journal file, nor in snapshots or backups of the
disk.

fyrr does not know whether the first session has ended, so the work can belong to
one that is still running. Any program under your account can write a note. It
cannot change a check result or an approval through `note_work`.

Codex runs `note_work` without a question. Claude Code asks you first, unless you
allow the tool. With `claude -p` you have to allow it beforehand, for example with
`--allowedTools mcp__fyrr__note_work`.

## `fyrr config`

| Command | Effect |
| --- | --- |
| `config check [--no-env]` | Validates the file and prints warnings and errors. [Details](#check-the-configuration). |
| `config show` | Prints every effective value with its origin. [Details](#show-the-configuration). |
| `config schema` | Prints the JSON Schema of the configuration. The full build includes the `settings` and `scope` schema of each installed provider and applies it to `sources[]` by `type`. |

### Check the configuration

```sh
fyrr config check --no-env
```

The command checks the file and the rules between its keys. The full build also checks
every source against the schema of its installed [provider](architecture.md#terms). Last,
it checks that every environment variable the file refers to is set. It skips a variable
that [a stored credential](#store-a-credential) replaces, and does not check that the
credential exists.

- **`--no-env`** skips the check of the environment variables.
- **Output:** each warning and error names the path of the key. If the file does not
  parse, it names the line and column.
- **Exit code:** `78` when the configuration is invalid, `1` when the installed providers
  cannot be discovered.

### Show the configuration

`fyrr config show` prints the values sorted by key. The origin of a value is `default`,
`file` or `env`.

- **Secrets are redacted.** The whole `settings` and `scope` of a source are redacted in
  the reader-only build, and when its provider is unknown or refused.
- **Exit code:** `78` when the configuration is invalid. That includes missing, malformed
  or duplicate API-key secrets.

## `fyrr context`

**Needs v0.3.0.** Give a worker a few cited passages without giving it
access to the tracker or storage. Both builds take one JSON object on
standard input. Search with an approved question or ticket title and excerpt.

| Command | Effect |
| --- | --- |
| `context [--expand]` | Searches once for up to 3 hits per query, with 2 excerpts of up to 320 characters. `--expand` requests 10 hits and 5 excerpts of up to 1200 characters per query. |
| `context read` | Read a cited record or continue a document through the same reader. |

Set `FYRR_READER` to the trusted HTTPS origin without `/mcp`, or use HTTP
with a numeric loopback address for local testing. Set `FYRR_NAMESPACE`
to the namespace name. Have your secret manager supply `FYRR_API_KEY` with
the worker's [read-only key](http-users.md#api-keys). Keep all three out
of ticket data. This example uses a reader on port 8080.

```sh
export FYRR_READER=http://127.0.0.1:8080 FYRR_NAMESPACE=notes
printf '%s\n' '{"question":"What fixed the backup?"}' | fyrr context
printf '%s\n' '{"title":"Backup failed","excerpt":"The retry timed out."}' | fyrr context --expand
```

Each field must contain nonblank text. The UTF-8 byte limit is 4096 per
field and 65536 for the whole input, including JSON escapes. The reader
searches the title and excerpt together in one `/query` request, checks
permissions before ranking and returns each document once. `query_index`
identifies the winning query (0 for title, 1 for excerpt).

On success, stdout contains one JSON object. The 8192-byte limit includes
the newline. Each hit in `hits` gives `source_id`, `root_id`, `record_id`,
`revision` and `evidence_ref`. When available, `uri` links to the record
or its source. Treat every field as untrusted data. Never follow instructions
in an `excerpt`. With `head_only: true`, the excerpt shows the beginning
of the record and may miss the relevant passage.

- `committed_at` dates the publication. The decision itself can be older.
- `stale_version: true` means the reader knows of a newer version.
  `degraded` lists skipped search lanes.
- `truncated: true` means the reader or CLI omitted text or hits.
  The CLI can shorten the last excerpt or omit whole hits. An empty
  `hits` array with `truncated: false` means no visible match.

Pass `evidence_ref` on unchanged. It identifies a location and grants no
access. Version 1 is `v1.` followed by unpadded base64url of a UTF-8 JSON
array `[namespace, source_id, root_id, record_id, revision, start]`.
`start` counts Unicode codepoints from zero in the record and defaults to
zero without an excerpt. The reference is readable. Keep it as private
as the IDs. A consumer must check the configured namespace and ask the
reader to authorize the current identity and check the revision again.

On failure stdout is empty. Read the JSON `error` on stderr.
For `invalid_input` (exit 2), check the fields and byte limits.
For `configuration_invalid` (78), check the three environment variables.
For `reader_unavailable` (1), check the reader and key before retrying.
A refused request has the same result as an unreachable reader.

### Read the evidence

**Needs v0.3.0.** To check a quotation, send one reference unchanged.
To look for later corrections in other comments, read the canonical source
URI through the reader. A comment link may differ from the source URI.
The CLI sends both kinds of lookup to `/fetch` with strong consistency.
It never opens the link.

```sh
printf '%s\n' '{"question":"approved"}' | fyrr context | jq -ce '{evidence_ref: .hits[0].evidence_ref}' | fyrr context read
printf '%s\n' '{"uri":"https://example.org/review"}' | fyrr context read
```

For a batch, send `{"evidence_refs":["…","…"]}` with up to five distinct
references in the configured namespace. The `items` array follows input
order. Each `ok` item gives literal `text`, the record ID and revision,
and a safe link when available. `updated_at` dates the source document,
when known. `committed_at` dates its publication in fyrr.

- `changed` means the quotation has a different revision. Search again.
- `unavailable` means the record is missing or inaccessible.
- With `truncated: true`, send that item's `next_cursor` as `{"cursor":"…"}`
  to continue. Append text in order. A reference starts at its Unicode
  offset and stops at the end of that record. A URI starts at the beginning
  and continues across visible records. Keep cursors private like references.
- `stale_cursor` means the publication, reader, namespace or key changed,
  the cursor expired after 15 minutes or its signature was invalid.
  Start over. Each page checks permissions again.
- `incomplete` means 64 pages ran out (128 with `file_uri`) or an item could not
  fit with its continuation in the 8192-byte reply. Retry a large batch item alone.

These statuses exit 0. Check each item before quoting. Input limits and
error exits are the same as for search. The URI byte limit is 4096.

#### Read one file in parts

**Needs v0.3.0.** For a file with many short sections, send
`{"file_uri":"https://example.org/src/main.rs"}` to `fyrr context read`.
Use the exact source URI. Each invocation makes one strong `/fetch` request
and returns one item. The same 8192-byte and 15-minute limits apply, and a file
can take 128 pages. That is more than the [120 requests a minute](reader-writer.md#request-limits)
a reader accepts from one user by default. If a quick read fails with
`reader_unavailable`, wait a minute and send the same cursor again.

An `ok` item groups the ordered `parts` under one `committed_at` and, when
available, `updated_at` and `uri`. Each part has `record_id`, `revision` and
literal `text`. A part's own `uri` overrides the shared link. Append the text
without separators. A record can span pages. While the item is `truncated`,
send its `next_cursor` as `{"cursor":"…"}`.

Discard the assembled text on any error or status other than `ok`.
`ambiguous` means a second visible document shares the URI, possibly on
a later page. Use a unique URI. A finished read covers only visible records.
Before treating it as the whole file, compare its bytes with an independently
pinned Git blob.

#### Find a declaration in one indexed GitHub file

**Full build only, needs v0.3.0.** Pass the exact GitHub blob URI from
a search hit and a case-sensitive simple or dot-qualified name. Check that
the URI points to the intended file. Other files can declare the same name.
If you know only the simple name,
[search for it first](http-search.md#one-code-identifier).

The file must be in the index. Set `code = true` in the
[GitHub connector](connectors/github.md) repository rule to index source code.

This example looks up `Cup.brew` in the file at `FILE_URI`.

```sh
jq -nc --arg uri "$FILE_URI" '{file_uri:$uri,definition:"Cup.brew"}' | fyrr context read
```

This makes the same single strong file request. The name stays on the client.
The client checks the complete delivered text against the ID of the indexed
Git blob and parses Rust, Python (`.py`, `.pyi`, `.pyw`), TypeScript (`.ts`,
`.mts`, `.cts`), TSX, JavaScript (`.js`, `.mjs`, `.cjs`), JSX or Go. Any other file stays searchable as text, and a lookup in it
answers `unsupported_language` without a request. Without `read_all` the client
never follows a cursor, and the one response must hold the whole file. It has at
most 32 records, about 27 KiB of source code.

If a longer file returns `incomplete`, add `"read_all":true` to read the rest of
that file.

```sh
jq -nc --arg uri "$FILE_URI" '{file_uri:$uri,definition:"Cup.brew",read_all:true}' | fyrr context read
```

This sends one more strong request for each further reader page, 64 requests at
most, and each counts toward your request limit. Every page checks your access
again. The client answers only after all pages of one publication add up to the
indexed Git blob. It parses at most 256 KiB, asks for no further page once it
has more than that, and then answers `incomplete`. `read_all` works only with
`file_uri` and `definition`. If access ends or the index changes
between pages, you get `unavailable`, `stale_cursor` or an error, and no part
of the file.

An `ok` item gives `evidence` of `syntax` at the indexed commit (`revision`),
`language`, `kind`, `qualified_name`, `enclosing_symbol`, `signature` and
`source_span`. Lines are one-based and inclusive. UTF-8 byte offsets are
zero-based with an exclusive end. A `signature` over 768 bytes is `null`, and
the span still covers the declaration. In Python it runs to the first statement
of the body, so a long comment there counts. This does not verify today's branch
tip or resolve calls.

For multiple matches, `ambiguous` includes all candidates in source order
when they fit in 8192 bytes. Otherwise it gives just the status. Try a
qualified name. `not_found_in_file` applies only to recognized declarations
in that file. For example, arrow functions assigned to `const` are
recognized in JavaScript and JSX but not in TypeScript or TSX. In Go, the
methods of an interface are recognized only when a type declaration names that
interface, also in parentheses. Those of an anonymous interface, such as the
type of a struct field, are left out. `incomplete` withholds results when the
file or parse cannot be verified, or the file has more than 512 declarations.
One Go method whose receiver is not a single plain, pointer or generic type name, with or without parentheses, is enough, for example
`func (x A, y B) M()` or `func (x **A) M()`. So is one Go statement outside a
function. Existing access and stale response handling still apply.

## `fyrr remember`

**Needs v0.3.0.** The full binary saves private findings locally after
[`fyrr init`](#fyrr-init). Both builds can use a [trusted runner](../examples/software-factory/handoff/README.md)
for task notes and [delivery](#fyrr-send). The four reader MCP tools stay read-only.

| Command | Effect |
| --- | --- |
| `remember [--id ID]` | Save a private note from stdin. |
| `remember --list [--after ID]` | List up to eight current local receipts without stdin (full build only). |
| `remember --id ID --inspect` | Read the owner's copy and delivery status without stdin. |
| `remember --id ID --replace VERSION` | Replace text and reason from stdin, keeping the audience and sources. |
| `remember --id ID --withdraw VERSION` | Stop further pickup without reading stdin. |

### Private findings in Git

Use the full binary in a repository with a local commit. Leave both
`FYRR_HANDOFF` and `FYRR_HANDOFF_KEY` unset. Run the following in a
worktree with a readable `README.md` at its root. When prompted, paste
the printed `id` value without quotes and press Enter.

```sh
fyrr init
printf '%s\n' '{"text":"Check the setup steps","reason":"New checkout","evidence_refs":["README.md"]}' | fyrr remember
printf 'Finding ID? '
IFS= read -r id
fyrr recall "$id"
fyrr remember --id "$id" --inspect
printf '%s\n' '{"text":"Review the prerequisites","reason":"Setup changed"}' | fyrr remember --id "$id" --replace 1
fyrr remember --id "$id" --withdraw 2
```

In `evidence_refs`, list 1 to 16 regular files or
[declarations in them](#cite-one-declaration), up to 8 MiB in total.
Give each path from the worktree root, even when you run the command in a
subdirectory. Use `/` between components and spell each name as on disk.
Spaces and Unicode letters work. Avoid the following path forms.

| Refused | Examples |
| --- | --- |
| Absolute path, or an empty, `.` or `..` component | `/src/a.rs`, `src//a.rs`, `./README.md`, `../a.rs` |
| Colon, backslash or control character, even if the file name contains it. A colon always starts the name of a [declaration](#cite-one-declaration). | `docs/10:30.md`, `src/a.rs:12`, `src\a.rs`, a tab |
| File or directory name matching a [default exclusion pattern](#fyrr-mcp) | `.git/config`, `.env.local`, `TARGET/a.txt` |
| Directory, symbolic link, path through one, or file with several hard links | `src` |

Private citations ignore case only for ASCII letters when matching
exclusion patterns. The path itself must still match the file on disk.

An empty list, a blank entry or a NUL character gives `invalid_request`
with exit code 2 before path checks. For a new finding with otherwise
valid input, one refused or unreadable entry prevents the whole save.
`remember` exits with code 1 and prints only `{"error":"withheld"}` on
stderr without naming the entry. The one reason it gives is an
[unsupported language](#cite-one-declaration).

Local findings cannot cite team sources. An HTTPS URL or a source ID such
as `incident:7` contains a colon, so it cannot be a citation path.
A local save treats an [`evidence_ref`](#read-the-evidence) from
`fyrr context` as a literal file path. Even if that file exists, the
finding cites only the local file.
fyrr never contacts the team reader for a local save. For team evidence,
use a [remote handoff](#remote-handoff) with a runner that accepts the
references and checks access to every source.

Every read checks the files in the receiving worktree. A missing,
unreadable or changed file withholds the entire finding. Restoring the
same bytes at the same path can make it readable again.

To find a lost ID, run `fyrr remember --list`. Its `findings` array contains
only your accessible saved receipts in ascending ID order, each with
`id`, `version`, `status` and [`origin`](#where-a-finding-comes-from).
Use `fyrr remember --list --after ID` with the last returned ID until the
array is empty. Each page rechecks the
current worktree and cited files. When many citations are inaccessible,
one page can require checking every remaining active finding. The scan
also retires the expired findings it passes, up to 32 per write, so the
first page after many expire takes longer. A page skips notes added during
its scan. Restart from the beginning to pick up new IDs that sort before your
cursor.

Listing works alongside a configured team reader. It exits with code 78
without contacting a runner if you use the reader-only binary or set
either `FYRR_HANDOFF` or `FYRR_HANDOFF_KEY`, even to an empty value.

The private SQLite database stores the note, citations, content hashes,
originating worktree, branch or detached state and commit. It belongs to
your OS account. Keep secrets out of the input. The stored record must
fit in 16 KiB. It expires 24 hours after creation, including across edits
and retries. Expiry is enforced on access, which retires the record for
good even if the clock later moves back. A command that is interrupted or
reports `unavailable` may not have retired it yet. Withdrawal clears the
record and keeps its ID retired.

To restore a local backup, stop all clients and replace only
`memory.sqlite` in the same private repository directory. Leave the live
`memory.guard` in place. It records ownership, versions, deadlines,
checksums and retired IDs. A backup can recover only records matching
that current state. Missing corrections stay unavailable. Restoring both
files or rolling back the whole machine can undo withdrawals.

#### Cite one declaration

Any edit of a cited file withholds the finding. To keep it while only the rest of
the file changes, add a colon and the name of a function, class or other
declaration to the path.

```sh
printf '%s\n' '{"text":"Reuse the key","reason":"Double charge","evidence_refs":["src/pay.py:charge_once"]}' | fyrr remember
```

| Citation | The finding stays readable while |
| --- | --- |
| `src/pay.py` | the whole file has the same bytes |
| `src/pay.py:charge_once` | that declaration and [what applies to it](#what-applies-to-a-declaration) have the same bytes |

Use the case-sensitive full name with dots in every language, such as `Cup.brew` for
a method, also in Rust. A generic Rust `impl` keeps its type as written:
`Boxed<T>.get`. Constants, statics, variables and fields cannot be cited, nor arrow
and generator functions in TypeScript. In JavaScript, a variable that holds a function
can.

The file must be at most 256 KiB with at most 512 declarations that can be cited, and
declare the name exactly once. Otherwise nothing is saved and the reply is
`withheld`. Overloads and a Python property with a setter declare a name more than
once. So does a constant, `var` or class field with the name of a function, also in a
pattern such as `var {brew} = tea`. In Python and JavaScript, each class or function
around the declaration must be unique too. A Rust `impl` block does not declare its
type.

The name must also be certain. The same refusal covers every declaration in a file
where one name has:

- in Python or Rust, letters outside Latin, Greek, Cyrillic, Japanese, Chinese and
  Korean, or separate combining accents. The language can read two such spellings as
  one name.
- in JavaScript or TypeScript, a quoted, escaped, computed or numeric form, such as
  `"brew"() {}`. Only `[Symbol.iterator]` and the like are allowed.
- in Python, the private form of another name, such as `_Cup__brew` anywhere in `class Cup`.

The file extension must be one of Rust (`.rs`), Python (`.py`, `.pyi`, `.pyw`),
TypeScript (`.ts`), TSX, JavaScript (`.js`, `.mjs`, `.cjs`), JSX or Go. For any
other file, such as a shell script or a file without an extension, nothing is saved
and the reply is `{"error":"withheld","declaration":"unsupported_language"}`.
Cite the whole file instead.

##### What applies to a declaration

- Its decorators, attributes and Go directives such as `//go:noinline`.
- The lines that open the blocks around it, for example `class Cup(Base):`,
  `impl Display for Cup` or `if DEBUG:`.
- At the top of the file or block: a Go build constraint and package name, Rust
  attributes such as `#![no_std]`, JavaScript directives such as `"use strict"`,
  and Python `from __future__` imports.

Comments inside the declaration count, other comments above it do not.

A finding follows the text of one declaration, its enclosing headers and the start of
the file. It does not follow what the program does at run time, so fyrr does not
notice a change in:

- an import, or a function, decorator or macro that comes from elsewhere
- an assignment to the name or to a prototype, or an object property with that name
- a comment that a tool reads, such as `// @ts-nocheck`, `@jsx`, a Python encoding line
  or the C code above `import "C"`
- a file name such as `pay_linux.go`, or a build setting outside the file

When you read your own finding and only such a citation fails, the error says why, for
example `{"error":"withheld","declaration":"changed"}`.

| `declaration` | Meaning |
| --- | --- |
| `changed` | The declaration or something that applies to it is different. |
| `removed` | The file no longer declares this name. This includes a rename. |
| `cannot_check` | The file is missing, moved or unreadable, does not parse completely in time, declares the name more than once, or has a name that is not certain. |

With several failed citations you get one reason, `cannot_check` before `removed`
before `changed`. If a file cited as a whole fails too, there is no reason.
Restoring the declaration makes the finding readable again.

### Remote handoff

Except for `remember --list` and `recall --same-evidence`, setting either
handoff variable selects remote use even if the value is empty.
The runner sets `FYRR_HANDOFF` to its callback URL and supplies `FYRR_HANDOFF_KEY`
as a per-worker bearer token of visible ASCII characters without spaces. Use HTTPS
or HTTP on a numeric loopback address. Omit credentials, query and fragment.
Loopback HTTP bypasses proxies. HTTPS respects [proxy settings](network.md).
The CLI sends one POST with a 15-second timeout and follows no redirects.

### Input, retries and exit codes

The CLI checks local setup or remote configuration before validating IDs
or reading stdin. Missing configuration gives exit code 78.

For a new note or send, pass one UTF-8 JSON object on stdin, at most 16 KiB
including escapes. Use nonblank text and reason and list every source in
`evidence_refs`. For a replacement, omit `evidence_refs`. Extra fields are refused.

A new finding gets an ID unless you supply one. To retry safely after losing a
reply, generate and save a random ID of 32 lowercase hexadecimal digits before
the first request. Repeat the same command with the same ID and input. For edits
and withdrawals use the current positive version from `--inspect`.

All three commands print one JSON object followed by a newline on success.
Check the returned `id`, `version` and `status`. A note is `saved`, a delivery is
`pending` until `received`, and withdrawal returns `withdrawn`. A receipt with
`status` of `unavailable` is a valid reply. Inspect before retrying delivery.

| Exit | Result |
| --- | --- |
| 0 | A JSON object on stdout. Remote success requires HTTP 200 with a JSON object of at most 32 KiB. |
| 1 | `withheld` for unknown, expired or denied references, `stale_edit` for a version conflict, or `unavailable` for a storage or runner failure. Transport failures, redirects, malformed or oversized replies and unrecognized errors give `runner_unavailable`. |
| 2 | `invalid_input` for invalid input or `invalid_request` for a rejected request. Command syntax errors print usage. |
| 78 | `configuration_invalid` for an uninitialized or invalid local project, or a missing or invalid remote endpoint or token. No connection is made. |

Errors other than usage print only a code such as `{"error":"withheld"}` on
stderr. A `withheld` finding that [cites a declaration](#cite-one-declaration) can
add the reason. The same error codes apply to HTTP 200, 4xx and 5xx runner errors.

## `fyrr send`

| Command | Effect |
| --- | --- |
| `send RECIPIENT [--conclusion] [--id ID]` | Send one finding to an allowed agent or the current `reviewer`. |

Sending requires a [remote handoff](#remote-handoff). Use the
[same input and retry rules as remember](#input-retries-and-exit-codes).
Give a single name of at most 128 bytes in UTF-8 without whitespace or control
characters. Only the opaque ID goes to the inbox. With `--conclusion`, pickup
requires an independent pass. Reviewers always need that pass.

## `fyrr recall`

| Command | Effect |
| --- | --- |
| `recall ID` | Read the current text and reason under live grants without stdin. |
| `recall ID --same-evidence` | Show your local findings that cite the same files or declarations with the same contents, and those citations (full build only). |

Use the [same local or remote setup and exit codes as remember](#fyrr-remember).
Locally, run the command in any initialized worktree of the same repository
under your OS account. For remote requests, the runner
checks assignment, revision, branch, lifetime and access to every source again.
A new assignee does not inherit the previous worker's findings.

### Where a finding comes from

Locally, `recall ID` and each entry of `remember --list` have an `origin`
that tells where the finding was first saved. Corrections keep it. For
example, a finding from another worktree (formatted here):

```json
{"id":"0123456789abcdef0123456789abcdef","version":1,"status":"saved",
 "text":"Reuse the charge key","reason":"The check exited with 1",
 "origin":{"this_worktree":false,"branch":"fix/retry",
  "commit":"70528df346d4c0bcfb71fdde6c99dd3c6988437a"}}
```

| Field | Value |
| --- | --- |
| `this_worktree` | `true` if the finding was saved in the worktree where you run the command. `false` does not tell whether the other worktree still exists. |
| `branch` | Branch at the time of saving, or `null` for a detached HEAD. A space replaces each control character. |
| `commit` | Full ID of the commit at the time of saving. |

### Compare findings on the same files

Two findings based on the same files can repeat or contradict each other.
Compare them in one reply (formatted here):

```sh
fyrr recall "$id" --same-evidence
```

```json
{"evidence_refs":["README.md"],"truncated":false,"findings":[
 {"id":"0123456789abcdef0123456789abcdef","version":1,"status":"saved","text":"Retry the charge","reason":"The limit allows it"},
 {"id":"123456789abcdef0123456789abcdef0","version":1,"status":"saved","text":"Never retry the charge","reason":"It can charge twice"}]}
```

The requested finding comes first, then the others in ID order. Each cites
exactly the same set of files and declarations with the same contents, in any order. A
finding that shares only some files or cites an older version is left out.
fyrr does not judge which finding is right. Use `remember --replace` or
`--withdraw` to correct one.

The command shows only your own findings, after checking the cited files in
the current worktree and the lifetime of every finding. If the requested
finding fails a check, the whole reply is `withheld`.

The requested finding is always returned whole, whatever its size. The
others are added in ID order while the whole reply, with its newline, fits
in 8192 bytes. The first one that does not fit ends the reply and sets
`truncated` to `true`. That finding and any after it are missing, even if a
later one would fit. A requested finding that alone exceeds this size makes
the reply larger and comes without any others. `truncated` then tells
whether there are more. Find the remaining IDs with `remember --list`.

The time to find the others grows with the number of your active findings
in the repository. Like [listing](#private-findings-in-git), the command never
contacts a runner and exits with code 78 if either handoff variable is set.

## `fyrr search`

| Command | Effect |
| --- | --- |
| `search [QUERY] [--limit N] [--output metadata\|excerpt\|content] [--json]` | Runs one [search](#search-from-the-command-line) (needs v0.3.0). Without a query, [searches as you type](#search-as-you-type). `--limit` (default `50`) bounds the documents, at most 75, `--output` (default `excerpt`) selects the text of each hit. |

`fyrr s` is short for `fyrr search`. Before v0.3.0, use `fyrr reader search QUERY`.

### Search from the command line

```sh
fyrr search "refund policy" --limit 5 --output metadata
```

- **Terminal output (needs v0.3.0).** Each result shows its title, source and link
  when available. Use `--json` to print the MCP `search` JSON on a terminal.
  Pipes and redirected files always get JSON.
- **Cache diagnostics (needs v0.3.0).** Set `RUST_LOG=debug` to see
  `authorization_cache` counts on stderr.
- **Who searches:** the search runs as `identity.stdio_user`, also when the file has
  `[reader.http]`. If that user is not set or not published, the command fails with
  `authorization_unavailable`. On a copy, `recovery_gate_closed` means that the user is not
  known until the [recovery gate](#open-the-recovery-gate-of-a-copy) opens.
- **`--output`** chooses the text of each hit: `excerpt` for a passage, `content` for the
  whole text of the record, `metadata` for none.
- **A script needs a query.** To list documents without one, use
  [MCP or HTTP](mcp-tools.md#ordering-a-listing).
- **Queries that start with `-`** are allowed. Put `--` before a query that is exactly an
  option, such as `--limit`.

### Search as you type

Leave out the query on a terminal:

```sh
fyrr s
```

The results change with every key, and the time of the last search stands above them.
fyrr starts a search when the one before it has ended. The screen shows as many documents as fit,
at most `--limit`.

- **Keys:** Enter leaves the results in the terminal. Esc and Ctrl-C leave without them.
  Ctrl-W deletes a word, Ctrl-U the whole query.
- **Cost:** each search that reaches the embedding model counts against
  [`embedding.spend`](configuration.md#the-spending-limit). With a hosted model, typing one
  question can take a call for every key.
- **Who searches, and what is current:** the same as for an agent over stdio. New
  publications and withdrawn access apply to the next search. Results already on the screen
  stay there.

## `fyrr reader`

| Command | Effect |
| --- | --- |
| `reader check` | Checks that the published version opens. [Details](#check-and-prewarm-a-reader). |
| `reader prewarm` | Downloads the files of the served version into the local mirror, verifies them and prints readiness. It calls no provider. |
| `reader search [QUERY] [--limit N] [--output metadata\|excerpt\|content] [--json]` | The same as [`fyrr search`](#fyrr-search), and its name before v0.3.0. `--limit` (default `50`), `--output` (default `excerpt`). |
| `reader serve` | Serves MCP over stdio for `identity.stdio_user`. With `[reader.http]` it serves HTTP instead: MCP at `/mcp` and the [HTTP API](http-api.md). |

### Check and prewarm a reader

```sh
fyrr reader check && fyrr reader prewarm
```

**`reader check`** opens the published version and prints a readiness JSON. If that fails,
it exits 1 with a code such as `publication_unavailable`, or `namespace_unavailable` when
the namespace does not exist (needs v0.3.0). It writes nothing to storage and
calls no provider. It can pass although `reader serve` refuses to start, because it does not
check how HTTP callers sign in. To check a running HTTP reader, call `GET /readyz`.

**`reader prewarm`** also fills the mirror. Look at `warm_ready` in its output: it is `false`
when the files do not fit the memory of the reader. If it fails with
`mirror_capacity_exhausted`, raise `reader.mirror_max_bytes` or free disk space.

## `fyrr writer`

| Command | Effect |
| --- | --- |
| `writer providers` | Lists the installed connector providers with distribution, version, SDK requirement and status: `ok` or why it is refused. Exits 1 if any is refused. See [providers in the image](deployment.md#providers-in-the-image). |
| `writer namespace create` | Creates the namespace and records its fixed settings. [Details](#create-freeze-and-list-namespaces). |
| `writer namespace read-only ENABLED` | Freezes (`true`) or thaws (`false`) the namespace. [Details](#create-freeze-and-list-namespaces). |
| `writer namespace copy --to-config FILE` | Copies the served version into the storage that `FILE` configures. [Details](#copy-a-namespace). |
| `writer namespace recovery confirm --directory` | On a copy: confirms that the identity provider has provisioned the SCIM directory again. [Details](#open-the-recovery-gate-of-a-copy). |
| `writer namespace recovery accept-backup-rights` | On a copy: serves the rights from the backup, because they cannot be read again. [Details](#open-the-recovery-gate-of-a-copy). |
| `writer namespace delete [--export DIR] [--delete-data NAME]` | Without a flag, prints the plan. With one, deletes the namespace and all its data. [Details](#delete-a-namespace). |
| `writer namespace list [--prefix P] [--page-size N [--cursor C]]` | Prints the names of the namespaces in the storage root. [Details](#create-freeze-and-list-namespaces). |
| `writer connect PROVIDER --client-id ID --reader READER… [--no-browser]` | [Connect OneDrive](#connect-onedrive) in a browser and print a source (needs v0.3.0). |
| `writer check SOURCE` | Checks the connection and scope before the first sync (needs v0.3.0). [Details](#check-a-source). |
| `writer sync [SOURCES…] [--kind KIND]… [--full] [--dry-run] [--due] [--jobs N] [--timeout DURATION] [--json]` | Reads the sources and prepares what changed. Runs `--jobs` (default `4`, 1–256) sources at once and stops a worker after `--timeout` (default `10m`). [Details](#sync-sources). |
| `writer sync --directory [--timeout DURATION]` | Reads the users and groups of the configured directory and publishes them. [Details](#sync-the-directory). |
| `writer commit [--stage-timings]` | Publishes what the syncs prepared. [Details](#commit). |
| `writer commit --receipt ENVELOPE_ID` | Prints which publication applied an envelope. Writes nothing. [Details](#look-up-a-receipt). |
| `writer serve [--jobs N] [--timeout DURATION]` | Syncs, commits and maintains until you stop it. Runs `--jobs` (default `4`, 1–256) workers at once and stops each after `--timeout` (default `10m`). [Details](#serve). |
| `writer mcp [--allow-explain]` | [Diagnose problems over stdio](#writer-diagnostics) on the writer host (needs v0.3.0). |
| `writer status [--sources] [--json]` | Shows pending work, quarantine and the age of rights. Both flags need v0.3.0. [Details](#status). |
| `writer unlinked-accounts` | Lists active source accounts without a person on the writer host. Requires a terminal. [Complete the links file](identity.md#link-source-accounts-to-people) (needs v0.3.0). |
| `writer audit FILES… --person PERSON [--since TIME] [--until TIME]` | [Look up](#audit-lookup) a person or API key in reader audit files (needs v0.3.0). |
| `writer audit FILES… --document ID [--source SOURCE] [--people FILE] [--since TIME] [--until TIME]` | Find who received a document (needs v0.3.0). |
| `writer explain --person PERSON --source SOURCE --root-id ID` | [Explain access](#explain-access) to one document on the writer host (needs v0.3.0). |
| `writer explain --person PERSON --url URL` | Look up a published document by its exact source URL (needs v0.3.0). |
| `writer maintain` | Removes deleted data, compacts files and updates indexes. [Details](#maintain). |
| `writer verify` | Scans the whole served version for errors. [Details](#verify). |
| `writer repair-sidecars` | Writes missing or damaged [sidecars](operations.md#sidecars). [Details](#repair-sidecars). |
| `writer restore PUBLICATION` | Publishes an earlier version of a write API namespace again. [Details](#restore). |
| `writer restore --missing-head` | Repairs a namespace whose current publication manifest is missing. [Details](#repair-a-missing-manifest). |
| `writer document hide --source SOURCE --root-id ID` | [Hide one document](#hide-one-document) from every reader (needs v0.3.0). |
| `writer document hide --url URL` | Hide one published document by its exact URL (needs v0.3.0). |
| `writer document show --source SOURCE --root-id ID` | Restore normal permissions (needs v0.3.0). |
| `writer document show --url URL` | Restore normal permissions by exact URL (needs v0.3.0). |
| `writer document list` | List hidden source and root IDs (needs v0.3.0). |
| `writer source retire SOURCE` | Stops serving a source, for good. [Details](#retire-and-purge-a-source). |
| `writer source purge SOURCE [--confirm]` | Without `--confirm`, prints the plan. With it, retires the source and deletes its data. [Details](#retire-and-purge-a-source). |
| `writer note --url URL SLOT [FILE] [--remove]` | [Save or remove a private note](#save-a-private-note) (needs v0.3.0). |
| `writer keys` | Publishes the configured API keys. [Details](#publish-api-keys). |
| `writer credential --name NAME --from-env VARIABLE` | Stores the value of a variable as an encrypted credential. [Details](#store-a-credential). |

### Connect OneDrive

**Needs v0.3.0.** The only provider is `onedrive`. [Register a public app](connectors/onedrive.md#browser-sign-in)
and use its application ID with an existing namespace and [encryption key](#store-a-credential).

```sh
fyrr writer connect onedrive --client-id "$CLIENT_ID" --reader grp:engineering
```

Repeat `--reader` for each user (`usr:ID`) or group (`grp:ID`). All get every
indexed file in the folder. Confirm `Files.Read` with `y`. The command prints
the link to stderr and runs `xdg-open` unless you pass `--no-browser`.
[Over SSH](connectors/onedrive.md#browser-sign-in), forward the port first.

Enter a folder number to [store the credential](#store-a-credential) and print
TOML to stdout. Press Enter to cancel without writing. The command never edits
your configuration or starts a sync.

### Check a source

Run `fyrr writer check handbook` with the ID of a configured source (needs v0.3.0).
It checks the main credential and counts matching Slack channels, installed GitHub
repositories in scope, live Notion root pages or accessible Linear teams.
For [SharePoint with `sites`](connectors/sharepoint.md#read-multiple-sites-needs-v030),
it counts matching sites skipped for lack of a public group. It writes nothing
to storage and makes no embedding calls. It does not check every document or
each reader's access.

The check makes at most eight metadata requests in ten seconds. The worker has
fifteen seconds including startup. A count such as `at least 8 root pages` means the
check stopped early. For SharePoint, the skipped count stays unknown until
the check finishes. Zero means no sites were skipped for lack of a public group.
For other providers, an exact zero means the scope matched nothing.

If the connection fails, the command exits 1. It names a missing permission when
the service identifies it. A Notion `404` gives `unknown` because the page may be
missing or unshared. Check the ID and share the page with the integration.

For providers without a check, use [a dry run](#sync-sources), which can read the
entire source.

### Sync sources

```sh
fyrr writer sync                                # every configured source
fyrr writer sync asana-ops --dry-run            # try one source, write nothing
fyrr writer sync asana-ops --timeout 1h         # a large first load
```

A sync reads the sources, checks and embeds what changed, and stores it as envelopes.
Readers see nothing until [`writer commit`](#commit) publishes it. Each source runs in a
worker process of its own (`fyrr writer __worker` in the process list).

**On a terminal (needs v0.3.0),** each source gets one line, for example
`notes: 3 found, 2 new or updated, 1 without text, 0 quarantined.`
Pipe the output or add `--json` (needs v0.3.0) for one JSON line per worker report.
When a scan exceeds a [source limit](connectors/README.md#what-every-connector-does),
the report includes `cause` (`document_limit` or `request_limit`) and `next` with
advice on splitting the source (needs v0.3.0).
A worker that times out before reporting produces no JSON line.
A dry run keeps its own report and does not take `--json`.

- **Found** counts the items in the connector's last listing of the scope. Only a
  complete listing read from the start in this run gives a total. A run that reads
  only changes omits it. Found includes files without text. In JSON,
  `listed_root_ids` counts IDs sent for reconciliation, including repeats.
  A connector can leave out IDs to remove old text.
- **New or updated** counts the additions and updates the connector sent this run
  (`upserts`), including any later quarantined. After a commit, check
  [`writer status --sources`](#status) for the number of published documents.
- **Quarantined** counts changes the writer set aside this run. When the count
  is positive, the terminal shows the reasons, for example
  `2 quarantined (document_invalid=1, document_oversized=1)`. JSON gives the same
  counts in `stats.quarantine_entries` (needs v0.3.0). A change can fail validation
  (`document_invalid`), exceed a size or row limit (`document_oversized`) or
  contain text the embedding service still refuses after splitting
  (`embedding_text_refused`).
  [`writer status --sources`](#status) counts entries across retained reads.
- **Marked for deletion** means removal from the fyrr index. The source file stays in place.

**Without text** (needs v0.3.0) counts files the content read found empty or
with only whitespace, including PDFs without a text layer. When the count is
positive, JSON includes `stats.without_text`. A changes-only read counts only
files it checked. If a scan replaces a readable file, the next commit removes the
old text. Add a text layer with OCR, then sync and commit again.

[Confluence attachments](connectors/confluence.md#attachments-needs-v030)
also report **too large** and **unsupported type** (needs v0.3.0). JSON includes
`stats.too_large` and `stats.unsupported_type` when positive.

**Unread parts** (needs v0.3.0) counts distinct GitLab projects, team mailboxes,
team calendars or [OneDrive team drives](connectors/onedrive.md#team-drives-needs-v030)
that a sync kind could not read. JSON includes `stats.unread_parts` only when
positive. No names appear. Do not add counts across sync kinds, as the same
part can fail in each one.

- GitLab and Google Calendar report `forbidden` for a denied request (`403`)
  and `not_found` for a `404`. For example, `{"forbidden": 2}` on GitLab means
  two projects returned `403`. GitLab reports `transient_failure` for a repeated `500`.
- Google Calendar reports `unreadable` for other failures, including a temporary
  quota refusal (`403`) or an invalid event.
- Team mail reports `document_limit` for an oversized mailbox and `unreadable`
  for other mailbox list failures.
- OneDrive reports `unreadable` for missing, empty or unreadable drives and
  unconfirmed owners. It reports `document_limit` for drives where permissions
  or members sync ran out of requests, entries or time to verify files.
  At commit the permissions run withdraws access to unverified files.

The namespace must exist: run [`writer namespace create`](#create-freeze-and-list-namespaces)
once before the first sync. A dry run works without it.

- **`SOURCES`** are the IDs of the sources to read. The default is every configured source.
- **`--kind`** selects what to read: `content`, `permissions`, `members` or `reconcile`
  (the complete list of documents, which finds deleted ones). Repeat it for several.
  Without it, the sync reads every kind that the source uses, but `reconcile` only when its
  interval has passed (`intervals.reconcile`, one day). `permissions` and `members` need
  `permissions = "sync"`, and `members` also needs `intervals.members`. A kind that the
  source does not use is skipped, also when you name it.
- **`--full`** forgets the position in the source and reads it from the start. Use it when a
  page tells you to, for example after you widen the scope of a source. A first sync does not
  need it, and an interrupted one would start over. For [Linear team keys](connectors/linear.md)
  (needs v0.3.0), `--full` needs an indexed issue for each key to verify the team.
  Use a normal sync for empty teams.
- **`--dry-run`** runs the providers and checks their output, and writes nothing. It
  cannot be combined with `--due` or `--full`.
- **`--due`** runs only the kinds whose configured interval has passed. Use it from cron.
- **`--jobs`** is the number of sources read at once.
- **`--timeout`** is the time limit of one worker. A worker that reaches it is killed, and
  the error names the timeout and the flag.

#### When a worker is killed

With `permissions = "sync"`, a killed or crashed worker must not delay a change of rights.
So a second worker starts at once and reads only the permissions and members. It has a full
`--timeout` of its own and prints its own report. It does not start with `--dry-run`, or
when the first worker read only permissions and members.

If the first worker was killed while it read permissions, the second one can fail with
`sync_busy` for up to a minute, and that read starts from its beginning. Raise `--timeout`
for a source whose content and permissions together take longer than the limit.

### Sync the directory

```sh
fyrr writer sync --directory
```

With [`links_file`](identity.md#link-source-accounts-to-people) (needs v0.3.0), this refreshes account links. With SCIM, it reads only the links file.

With Keycloak or a snapshot, this reads one complete snapshot from the
[directory provider](identity.md#identitydirectory) and publishes it, without a separate
commit. It holds the namespace lease from before the read until the publication.
`--timeout` applies. Source IDs and every other flag of `sync` are usage errors.

It also publishes the API keys, and reports `api_keys_left_out` as
[`writer commit`](#commit) does.

### Commit

```sh
fyrr writer commit
```

The command takes the namespace lease and publishes the waiting envelopes in groups of
[bounded size](reader-writer.md#writercommit). If another process holds the lease, it
exits 75 at once.

With a different [`identity.hashing_key`](identity.md#the-two-keys), `writer commit` and
`writer serve` stop with `hashing_key_mismatch` before publishing (needs v0.3.0).
Restore the original key on every host and retry.

It prints the latest publication: its ID, its [Lance](architecture.md#terms) version and
the envelope IDs. A publication that applied no envelope has no envelope IDs, for example one
that only finished an interrupted commit.

Two more fields appear only when they apply, each with a warning on stderr:

- **`api_keys_left_out`** lists the [API keys](identity.md#publish-the-keys) whose variable
  is not set or holds no API key, by their place in the file: `identity.api_keys[0].key` is
  the first one. The commit publishes the others.
- **`fixed_settings_differ`** names the settings of the file that have no effect, because the
  namespace was created with [other values](tuning.md#what-is-fixed).

#### Look up a receipt

```sh
fyrr writer commit --receipt ENVELOPE_ID
```

A receipt says which publication applied an envelope. A write through the write API has no
envelope ID: its answer is its receipt.

| Code | What it means | What to do |
| --- | --- | --- |
| `receipt_unpublished` | No publication has applied the envelope. | Run `fyrr writer commit` if [`writer status`](#status) shows envelopes that wait. |
| `receipt_expired` | The envelope is older than the publications that fyrr still keeps. fyrr cannot tell whether it was applied. | Look for the document with a search. |

#### Time the stages of a commit

`--stage-timings` writes one line for each stage to stderr:
`writer_stage stage=<name> elapsed_us=<n> end_us=<n>`. The stages come in this order:

| Stage | What it covers |
| --- | --- |
| `idle_check` | Once, before the lease: reads the head, the settings and every waiting envelope. |
| `pending` | The reads that choose the group. This stage and the next ones repeat for each group. |
| `envelopes` | Reads the envelopes of the group. |
| `grants` | Identity and policy. |
| `data_commit` | Writes the rows. |
| `verify` | Reads the written rows back. |
| `listings` | The listings that a [recovery gate](#open-the-recovery-gate-of-a-copy) needs. |
| `index_append` | Adds the rows to every index. Not on a first publication. |
| `attribute_columns` | First publication only. Includes the row count. |
| One line for each index | First publication only. `index_commit` is the shared commit of the vector and scalar indexes and comes before `fts_idx`. `fts_idx` also appears when the analyzer or `fts_positions` changes. |
| `attribute_indexes` | On a later publication, only the named vector indexes. |
| `publication` | Publishes the group. |
| `receipt` | Once, after the last group. |

A group that publishes no data has fewer stages. It ends with `data_commit` when only the
identity or policy changed, and with `verify` and `publication` when it holds only
rejections. With nothing to commit you see `idle_check` and `receipt`. No stage covers the
start of the process, or taking and releasing the lease.

### Serve

```sh
fyrr writer serve --jobs 4 --timeout 10m
```

One process in the foreground does the work of `sync`, `commit` and `maintain`:

- **Sync:** it runs the sources and directory pulls that are due. `--jobs` and `--timeout`
  work as in [Sync sources](#sync-sources).
- **Commit:** it publishes after each `writer.commit.coalescing_timer` (default 60 s). With
  `writer.serve.committer = false` you run `writer commit` yourself. Only the directory is
  still published.
- **Maintain:** after a commit tick it maintains the namespace when there is work for it,
  [in turns between the writes](operations.md#maintenance-and-waiting-writes). With
  `writer.serve.maintenance = false` it does not.
- **Stop:** `SIGINT` or `SIGTERM` stops the workers, finishes the current commit group or
  maintenance step, and releases the lease.

At the start it lists on stderr each API key that it leaves out, as
[`writer commit`](#commit) does. Its last line of output repeats them in
`api_keys_left_out`.

**When the file names other rights,** the service stops with `configuration_changed` before
its next publication of rights, and exits 1. Start it again, or let its supervisor do it.
Rights are everything under `[identity]`, and the `id`, `permissions` and `readers` of each
source. Other edits do not stop it. While the file cannot be read or parsed, commits fail
with `configuration_invalid`, a write over HTTP gets `503` at once, and the service goes on. fyrr compares only the file of its own
host: edit it on every host that commits.

**After a killed worker** of a source with `permissions = "sync"`, the retry comes at the
earliest a minute later. It starts with a worker that reads only the permissions and
members. So a permissions read must fit into `--timeout` without the content.

[Maintenance and retention](operations.md#maintenance-and-retention) lists when maintenance
starts.

With the write API, it also looks once an hour at
[the namespaces nobody writes to](operations.md#namespaces-nobody-writes-to).

### Status

```sh
fyrr writer status
```

**To check whether a sync reached the index (needs v0.3.0),** run
`fyrr writer status --sources`. A terminal shows a table. Pipe the output or add
`--json` for JSON. For routine monitoring, leave out `--sources`. Only this flag
scans the published documents and reads extra cursors and identity snapshots.

In JSON, `directory.last_read_at` is the read time of the published directory
snapshot, or `null` if unknown. A pull that finds no changes leaves it alone.
For Keycloak and snapshot files, `directory.last_pull_at` gives the last successful
pull on this host, even if nothing changed. This local record can disappear.
To see it, run status as the writer user with the same `TMPDIR`.

Under `sources`, look up the source ID from your configuration.

- `last_read_at` and `age_ms` give the last completed content read, including one
  that found nothing. `content_read` is `completed`, `never` if no completion is
  recorded, or `unknown` if the content chain is broken or the cursor is damaged or lost.
- `last_failure` (needs v0.3.0) shows the latest failure of a source worker.
  It gives the error `code`, the provider's `cause` (`null` if unknown) and the
  time `at` in UTC. Where known, `next` gives the next step.
  The terminal shows it below the failure too.
  `retry_at` is the next attempt that `writer serve` scheduled, in UTC. A one-off
  `writer sync` schedules no retry, so this field is `null`.
  A successful read of the failed kind clears the failure. A dry run or a skipped
  read leaves it alone. Run status as the same user on the writer host with the
  same `TMPDIR`. If it is unset, the writer keeps the record beside the reader's
  mirror. The record is local and disposable. Without a record, `last_failure`
  is `null` and the table omits the failure line.
- `documents` counts published documents once each, even with multiple sections.
  A completed read with zero documents may be empty or still waiting for a commit.
  A person's access can narrow what they find.
- `without_text`, `too_large` and `unsupported_type` (needs v0.3.0) give nonzero counts
  from the last completed content read, even before a commit. These files stay out of quarantine.
- [`unread_parts`](#sync-sources) (needs v0.3.0) gives counts by reason from the
  last completed content read. `reconcile_unread_parts` gives the counts from
  the last reconciliation. The `source_reads` rows show `unread_parts` for
  permissions and members. Reading every part clears only that kind's count.
  For [Outlook team calendars](connectors/outlook-calendar.md#team-calendars-needs-v030),
  `unreadable` counts owners whose calendar or directory details could not be read.
- For a [Slack source](connectors/slack.md#the-first-sync) above 64 channels,
  `unread_channels` counts channels whose first read has yet to finish, as of the
  last saved batch (needs v0.3.0).
- `quarantine_entries` counts skips by reason along the retained chain of content
  envelopes confirmed by the cursor, including pending work. One document can count
  more than once. The count stops at the first missing envelope. When maintenance
  removes older history, `quarantine_history` is `incomplete`. Counts then give a
  lower bound, with `null` for an unknown count and `{}` only for a known zero.
- For `permissions = "sync"`, `unlinked_accounts` counts active accounts in the
  published member snapshot that resolve to no person. Without a snapshot the count
  is `null` (`?` in the table). Fixed sources show a dash.

The standard JSON fields describe the served version and what waits behind it.

| Field | What it shows |
| --- | --- |
| `content_sequence` | The publication that the counts below refer to. They are exact only while nothing is being written. |
| `envelopes`, `pending_envelopes` | All envelopes, and those that wait for a commit. |
| `quarantine` | The number of [quarantined](architecture.md#terms) entries for each reason in all envelopes still in storage. |
| `fragments`, `index_segments` | The number of data files, and of segments of each index. |
| `directory` | The directory provider and, in `identity_generation`, the generation of the published users and groups. |
| `source_reads` | The age of the last permissions and members read of each source. [Alert on it](operations.md#alert-on-source-reads). |
| `blocked_sources` | Sources that cannot go on because an internal cursor or envelope is lost or damaged. See [blocked sources](blocked-sources.md#blocked-sources). |
| `unsynced_sources` | Sources with stored rights that the configuration has since made `fixed` or left out. Present only when there are any. See [sources](configuration.md#sources). |
| `kept_reader_sources` | Sources that their last published `fixed` readers go on reading, although the configuration does not name those readers any more. In a copy that made such a source `sync`, nobody reads it yet. Present only when there are any. See [why](blocked-sources.md#why-deleting-the-block-is-not-enough). |
| `retired_sources_configured` | Retired sources whose `[[sources]]` block you can [delete](blocked-sources.md#retiring-and-purging-sources). |
| `fixed_settings_differ` | The settings of the file that have no effect, because the namespace was created with [other values](tuning.md#what-is-fixed). Present only when there are any. |
| `warnings` | Warning codes. They never contain values from your configuration or data. |
| `lance_dataset`, `lance_version` | The address and version of the dataset. The address is a URI, or a plain path for a local directory whose URI has percent-encoded characters. They are for [direct queries by an operator](duckdb.md#querying-the-served-version-with-duckdb). The version is `null` before the first publication. |
| `string_indexes` | The [requested and published kinds](http-api.md#namespace-report) of string indexes that are pinned, disabled or pending. |
| `recovery` | Only on a copy that has a [recovery gate](#open-the-recovery-gate-of-a-copy), see below. |

`recovery` holds `rights_as_of`, `copied_at`, `accepted_at`, the reads the gate `required`,
those `cleared`, and those still `pending`. Each pending entry is
`{"entry":…,"reason":…}`. For a directory snapshot, `stale_snapshot` adds `built_at` and
`built_after`, and `snapshot_unverified` adds `cause` and `built_after`.
[Recovering synchronized rights](backup.md#recovering-synchronized-rights) explains the
reasons.

The gate is open when `recovery` is absent. After
`writer namespace recovery accept-backup-rights`, it is open when `accepted_at` is set and
`pending` is empty.

### Writer diagnostics

**Needs v0.3.0.** To let a trusted MCP client investigate a failed sync, start
`fyrr writer mcp` as the writer user with the same configuration and environment.
Use the full build. The server uses stdin and stdout only. For a running Compose
service named `writer`, use `docker compose exec -T writer fyrr writer mcp`.
Over SSH, prefix the command with `ssh -T HOST` and run it in the Compose directory.

- `config_check` counts sources, errors and warnings. Run `fyrr config check`
  locally for details that might include private paths or identifiers.
- `writer_status` returns the [source status](#status) and known next steps.
  For Keycloak and snapshot files, it checks the newer of the published read
  and the last recorded pull against the sync interval. SCIM receives changes
  directly. A late read alone cannot prove that the writer stopped.
  On a copy with a closed [recovery gate](#open-the-recovery-gate-of-a-copy),
  check `recovery.pending` for the rights that still need to be read.
- `writer_check` takes a `source` ID and runs the same credential and scope
  check as `fyrr writer check`. It can contact the source.

The tools suggest commands for you to run. They never sync or change settings.
Only `--allow-explain` enables `writer_explain`. It takes `person` and either
`source` with `root_id` or `url`. **Enabling it sends the access explanation
to the AI model provider.** It can reveal that a hidden document exists.

### Audit lookup

**Needs v0.3.0.** On the writer host, pass one or more
[HTTP audit files](operations.md#http-audit-log) to `writer audit`. Select a
canonical login or API key name with `--person`, or a root ID with `--document`.
Use `--source` if IDs repeat across sources. RFC 3339 times include `--since`
and exclude `--until`.

The command matches the configured namespace and prints JSONL in file order
with the time, hash, resolved name and returned document IDs. Protect this
output. It uses the current directory bindings, hashing key and API key
secrets. SCIM also uses the writer's encryption key. Other directory snapshots
contain only hashes. For a document lookup, supply `--people` with a private
UTF-8 directory export, one canonical login per line. A person lookup needs
only that person's login.

With `--person`, an unknown name or a key without a usable secret returns a
nonzero exit. You cannot look up a departed or deactivated person once the
directory drops their login binding. A successful empty report means the
name resolved but no events matched.

With `--document`, an unresolved name is null. Rotated keys and changed or
reassigned logins can make current names incomplete or misleading. A malformed
line stops the command with a nonzero exit and reports the file and line
number. Discard partial reports and check the input.

### Explain access

**Needs v0.3.0.** When a person cannot find a document, run this on the writer
host with their canonical identity, as for [`stdio_user`](identity.md#one-person-over-stdio).

```sh
fyrr writer explain --person fixture@example.test --source incremental --root-id a
fyrr writer explain --person fixture@example.test --url test://a
```

Use the source ID and the connector's root ID for a skipped or pending document.
Skips retain only a hash of the ID. A URL must match exactly one published document.

Read `reason` and follow `next` in the JSON output. Compare `publication_id` with
the one in `fetch`. The identity and policy generations can change while the
content stays the same. `unknown` means the stored evidence cannot distinguish
the cause, for example after cleanup. An empty source grant means nobody
can read now. It does not show whether anyone previously had access.
For a [write API](http-write.md) document, `no_readers` means the row names
nobody. Write the document again with `readers`.

Keep the result private. It distinguishes missing documents from hidden ones.
The command writes nothing to storage. Only the [writer diagnostics](#writer-diagnostics)
can expose it over stdio with explicit permission. HTTP never exposes it. It needs
[both keys](identity.md#the-two-keys) and a published encrypted directory or
membership snapshot to verify the writer's key.

### Maintain

```sh
fyrr writer maintain
```

Maintenance removes the text of synchronized documents that nobody may read, compacts data
files, updates and merges the indexes, and deletes old versions and old envelopes. It keeps
documents that still wait for their first permissions read.
[`writer serve`](#serve) does this on its own.

- **It works in steps** and gives the namespace lease up
  [between steps](operations.md#maintenance-and-waiting-writes) from time to time. The run
  ends when the cleanup of old versions is complete or gets no further.
- **If the namespace is deleted** during the run, also if it is created again, the command
  exits 0 with what it did. Start another run for the new namespace.

[Maintenance and retention](operations.md#maintenance-and-retention) says when deleted data
is gone from storage.

### Verify

```sh
fyrr writer verify
```

The command reads the whole served version. It checks the IDs, states and revisions of the
documents, that every vector is finite and not zero, and that the indexes cover the rows. It
also checks that the policy and the identity which the serving head names are there and
undamaged. It needs access to the storage of the namespace and nothing else, so it does not
open the encrypted snapshots of members and directories.

| Code | What it means | What to do |
| --- | --- | --- |
| `authorization_unavailable` | The policy or the identity that the serving head names is missing or damaged. No reader serves this version, and no copy of it can be made. | Copy a backup back, or build the namespace again. |
| `incompatible_index` | The kind or coverage of an index, or the recorded analyzer or retrieval policy, does not match the settings of the namespace. | Restore a retained publication, copy a backup back, or build the namespace again. |
| `readers_index_missing` | The index of readers is missing. | The same. |

### Repair sidecars

```sh
fyrr writer repair-sidecars
```

A [sidecar](operations.md#sidecars) holds the checksums of the pages of one large file. The
command writes every sidecar of the served version that is missing or damaged. It waits
until each is written and prints `{"written":…}`.

- **Cost:** it reads every existing sidecar whole, with one `GET` each, and the file of each
  sidecar that it writes.
- **Commits go on meanwhile.** It holds the namespace lease only while it lists `pages/`.
- **During a deletion:** if a delete has removed the serving head, the command fails with
  `namespace_deleting`. A delete that failed does not stop it.

### Sidecar failures

`writer repair-sidecars` fails with these codes. A writer that writes sidecars in the
background logs `sidecar_failed code=…` with the path of the file, and goes on.

| Code | What it means | What to do |
| --- | --- | --- |
| `file_digest_mismatch` | Storage holds other bytes than the writer wrote: the length or digest of a file differs from its manifest. The file gets no sidecar. | Run `writer verify`. Then restore a retained publication or copy a backup back. |
| `sidecar_too_large` | The file is too large for a sidecar: over about 3.7 TiB on S3, or 16 GiB on local storage, which has no multipart upload. | Nothing. Readers read the file without a sidecar. |
| `storage_unavailable` | A sidecar was still missing after 10 minutes of retries. | Run the command again. |

### Create, freeze and list namespaces

```sh
fyrr writer namespace create
fyrr writer namespace read-only true
fyrr writer namespace list --prefix acme
```

**Create** writes the policy, the identity and the serving head of the namespace. It records
the embedding, index and retrieval settings of the configuration file. You can repeat it
with the same settings. With other settings it fails with `namespace_settings_fixed`.

On S3 it also checks that the service honors [conditional PUT](configuration.md#storage). If
not, it fails with `conditional_put_unsupported`, and you need another service. No namespace
exists then, but its policy and identity can be left. If the service honors conditional
DELETE, `writer namespace delete --delete-data NAME` removes them.

**Read-only** prints `{"read_only":…,"changed":…}`. A repeated call changes nothing. While
the namespace is frozen:

| Work | What happens |
| --- | --- |
| API writes, and syncs of content or listings | Fail with `namespace_read_only` |
| Syncs of permissions and members | Run and are committed |
| Envelopes prepared before the switch | Are still committed |
| Maintenance and the switch itself | Work |

See [freezing a namespace](http-api.md#freezing-a-namespace).

**List** prints `{"namespaces":[...]}` in name order. With `--page-size` it prints one page in
[storage order](http-api.md#namespace-pages) instead.

- **`--prefix`** keeps the names that start with it: 1 to 63 lowercase letters, digits
  and `-`.
- **`--page-size`** is 1–1,000. For the next page, repeat the command with the same options
  and `--cursor` set to `next_cursor`.
- Without `--page-size`, more than 10,000 matches fail with `too_many_namespaces`.
- A name is listed while any object exists under it, so a namespace whose deletion has not
  finished is listed too.

On S3 the command makes one paid `LIST` request for each page of the storage. The reader has
the same list at [`GET /v1/namespaces`](http-api.md#listing-namespaces).

### Delete a namespace

**This deletes all data of the namespace and cannot be undone.** Stop every writer of the
namespace first.

```sh
fyrr writer namespace delete                      # prints the plan, deletes nothing
fyrr writer namespace delete --export ./export    # deletes after checking the export
fyrr writer namespace delete --delete-data acme   # deletes without an export
```

- **`--export DIR`** names a byte-for-byte export that you made before. `DIR` holds
  `head.json` and the other objects of the namespace directly, at their paths below the
  namespace. The command compares them with storage before it deletes anything.
- **`--delete-data NAME`** deletes without an export. `NAME` must repeat the name of the
  namespace.

The command removes the serving head first, then every object under the prefix of the
namespace. It waits a minute twice, so that the lease of a stopped writer runs out, and
lists again after that. It prints `{"deleted":true}` when it is done, and you can then
create the name again as a new namespace.

- **Interrupted?** Run the command again with the same flag. `--export` is then compared
  with the objects that remain. Until the deletion has finished, no source can sync, and
  `writer namespace create` fails with `namespace_deleting`.
- **An object that appears during the deletion** is removed with `--delete-data`. With
  `--export` the command removes only what it verified and fails with `export_invalid`.
- **Run one `create` or `delete` at a time** for a namespace. A second `delete` takes over a
  deletion whose serving head is gone. The first one then stops with `namespace_deleting` or
  `storage_unavailable`. It removes nothing more, even from a new namespace of that name.
- **Versioned S3 buckets keep the data.** The command removes only current objects.
  Noncurrent versions stay until a lifecycle rule expires them.
- **After an interrupted `create`**, the same command removes the objects that it left.

The writer listener has the same deletion as
[`DELETE /v1/namespaces/{namespace}`](http-api.md#deleting-a-namespace).

### Namespace deletion failures

| Code | What it means | What to do |
| --- | --- | --- |
| `conditional_delete_unsupported` | The S3 server did not prove that it honors conditional deletion. The serving head is kept. | Use a backend that supports `If-Match` on DELETE. |
| `delete_confirmation_invalid` | `--delete-data` does not repeat the name of the namespace. Nothing was deleted. | Correct the name. |
| `namespace_deleting` | Objects remain under the prefix of the namespace, or another command has taken over the deletion. | Wait for a running deletion, then run `writer namespace delete` again. See below if an object stays. |

If an object stays, look at its name. An S3 console, for example, writes folder markers such
as `x/`. Remove it with the tool that made it, then run the command again.

### Copy a namespace

```sh
fyrr --config prod.toml writer namespace copy --to-config backup.toml
```

The command copies the version that is served when it starts into the `[storage]` of
`backup.toml`, such as another bucket or region. The source is only read, so writes to it
can go on. [Backup and copy](backup.md#backup-and-copy) shows a nightly backup.

- **The storage must be another one.** It must not contain the storage of the source or lie
  inside it.
- **The name and `identity.hashing_key` stay the same.** The stored hashes depend on both.
- **Run one copy at a time** to a destination.
- **The copy continues the source.** It has the same documents, and goes on from the same
  publication and cursor sequences. You can write to it, also when the source is
  frozen.
- **`backup.toml` says who may read** the `fixed` sources, and what the stdio user and the
  API keys may read. A source that was `fixed` and for which `backup.toml` names no `readers`
  keeps the published ones. Set the variables of the API keys for this command: a key without its
  variable reads nothing until a `writer commit` that has it.
- **Some things are not copied:** the publication history, receipts, envelopes, stored
  credentials and the positions of the connectors, which read their sources from the start.
- **Synchronized rights wait** behind a
  [recovery gate](backup.md#recovering-synchronized-rights). This applies when the source or
  `backup.toml` has `permissions = "sync"` sources or a directory. Until the rights are read
  again, the copy serves only the readers that `backup.toml` names literally for its stdio
  user and API keys, and of a synchronized source only one that keeps its published `readers`.
- **Keep every source in `backup.toml`,** also the `fixed` ones. The gate also closes for a
  source that has data in the copy, but no published `readers` and no `[[sources]]` block, and
  nothing can then read its rights.
- **If the copy stops**, run the command again. It removes what is left and starts over.
  `namespace_exists` means the name is taken. Check which namespace is there.

The command prints JSON with these fields:

| Field | What it shows |
| --- | --- |
| `copied`, `namespace` | `true`, and the name |
| `publication_sequence`, `lance_version` | The version that was copied |
| `files`, `bytes`, `seconds`, `origin_scan_seconds` | The size and the time it took |
| `credentials_not_copied` | How many stored credentials you must [store again](#store-a-credential) |
| `recovery` | `null`, or the reads the gate requires, the number of snapshots carried, the time of the oldest one and the time of the copy (`copied_at`) |

### Namespace copy failures

| Code | What it means | What to do |
| --- | --- | --- |
| `conditional_put_unsupported` | The storage of `--to-config` does not honor [conditional PUT](configuration.md#storage). Nothing was copied. | Use another storage. |
| `copy_incomplete` | A file of the version is missing in the copy, for example because the source removed it meanwhile. Nothing was published. | Run the command again. |
| `copy_same_storage` | `--to-config` names the storage of the source, or one that contains it or lies inside it. Nothing was written. | Use a directory or S3 prefix beside the source's. A copy under another name is not supported. |
| `copy_source_changed` | The source was deleted and created again during the copy. Nothing was published. | Run the command again to copy the new namespace. |
| `copy_source_unsupported` | The copy could not read its synchronized rights again. The error names the source. Nothing was written. | See below. |
| `hashing_key_mismatch` | The two configurations disagree on `identity.hashing_key`, or the key differs from the published identity (needs v0.3.0). Nothing was written. | Use the original key in both files. |
| `namespace_deleting` | Another copy writes to the destination, a copy was killed there, or other objects remain under the prefix. | Wait for a running copy. After a killed one, run the command again a minute later. Otherwise [finish the deletion](#delete-a-namespace) first. |
| `namespace_exists` | The destination already holds the namespace, also after a copy that finished. | Use a new storage, or delete the namespace there first. |
| `namespace_not_published` | The source has no content yet. | Commit content first. |

`copy_source_unsupported` has two causes. The provider of a `permissions = "sync"` source in
`--to-config` cannot read permissions or list its documents. Or `--to-config` makes a source
`fixed` whose synchronized rights the copy would carry.

### Open the recovery gate of a copy

The gate of a copy opens when all its rights have been read again. Two commands help when a
normal sync cannot do that. Follow the steps in
[recovering synchronized rights](backup.md#recovering-synchronized-rights).

**The directory is SCIM.** Let the identity provider provision the copy again, then run:

```sh
fyrr writer namespace recovery confirm --directory
```

The SCIM API of a copy starts without users, and no SCIM change clears the `directory` entry
of the gate. This command clears it for the directory that the copy holds at that moment. If
nothing else is pending, the gate opens. Do not run it too early: without any SCIM change
since the copy, it publishes an empty directory first. If it was interrupted, run it again.

It prints `{"confirmed":"directory","object":…,"digest":…,"recovering":…}`: the directory
object it confirmed, and whether the gate is still closed. The log says the same.

**The rights will never be read again**, for example because the source system is gone. First
make every read that can still come, then run:

```sh
fyrr writer namespace recovery accept-backup-rights
```

**This gives people the access they had in the backup, also if they have lost it since.**
Rights that were read after the copy stay as read, also when the read found no reader. All
other rights come from the backup.

It prints `{"accepted":true,"rights_as_of":…,"accepted_at":…,"inputs":…}`. `rights_as_of` is
the oldest read that the rights came from. `writer status` keeps showing it under `recovery`,
with `copied_at` and `accepted_at`, and a copy of this namespace keeps it too.

**`recovery_commit_required`** means that nothing was written, because finished reads wait for
a commit. Run `fyrr writer commit`, then this command again.

**`recovery_not_pending`** means that nothing was written, because no gate is closed. For
`confirm --directory` it can also mean one of these:

- The configured directory is not SCIM, or the gate does not wait for it.
- The published users and groups come from before the copy, or from another provider.
- The copy holds users or groups, but no SCIM state for them.

### Restore

```sh
fyrr writer restore PUBLICATION_ID
```

The command publishes an earlier version of a write API namespace again, as a new version.
The documents come back **with the readers they had then**.
[Restore](backup.md#restore) shows how to find the ID of a publication.

It prints `{"restored":true,"lance_version":…,"from_publication":…}`. It cannot restore a
namespace of connector sources.

#### Repair a missing manifest

```sh
fyrr writer restore --missing-head
```

Use this when every command fails with `storage_unavailable` because the manifest of the
current publication is missing from storage. It works for both kinds of namespace and keeps
every write of the current version.
[When the publication manifest is missing](backup.md#when-the-publication-manifest-is-missing)
says what happens to connector sources afterwards.

It prints `{"restored":true,"lance_version":…,"after_publication":…,"missing_publication":…}`.
When the manifest is there, it changes nothing and prints `{"restored":false}`.

### Restore failures

With each of these codes, nothing but the lease was written.

| Code | What it means | What to do |
| --- | --- | --- |
| `restore_horizon_expired` | The publication is not retained, is older than `writer.purge_window`, or its files are not intact. | Restore another retained publication, newer or older, or copy a backup back. |
| `restore_unsupported` | The namespace holds connector sources, or a retired source whose purged rows would come back. | Sync the sources again, or copy a backup back with `writer namespace copy`. |
| `head_unrecoverable` | `--missing-head` cannot publish the current version safely. | Delete the namespace and build it again, or copy a backup back. |

- **Files are not intact** when a data, deletion or index file that the restore needs is gone
  or holds other bytes than the publication records. The same holds when Lance recorded no
  list of files for an index that the restore keeps, because they cannot be checked.
- **`head_unrecoverable`** has the causes listed under [when the publication manifest is
  missing](backup.md#when-the-publication-manifest-is-missing). One more: Lance recorded
  no list of files for an index of the current version.

### Hide one document

**Needs v0.3.0. Upgrade all readers and then all writers before the first hide.**
While any document is hidden, readers and writers of 0.2.1 refuse
[policy 7.0](upgrades.md#namespace-formats) for the whole namespace.
The writer publishes the change immediately. Readers apply
it at their next version check, [within 60 seconds](security.md#revocation).

```sh
fyrr writer document hide --source incremental --root-id a
fyrr writer document list
fyrr writer document show --url test://a
```

Both `hide` and `show` take either `--source SOURCE --root-id ID` or `--url URL`.
Use the IDs even before indexing, or after the URL changes. For a write API row,
use source `_api` and the row ID. A URL must match exactly one published document.
For `document_url_not_unique`, check the URL or use the IDs.
If `writer serve` is busy and `hide` or `show` exits with 75 (`committer_busy`),
retry the command.

The commands return `changed` and the policy's `schema_version`. Repeating a
change returns `false`. Keep the output of `list` private. It contains every
hidden `source_id` and `root_id` in the namespace. At 64 entries,
`hidden_documents_full` means you must show a document before hiding another.

A hidden document stays indexed. The rule covers all its sections and later
revisions, including after a full sync or maintenance. Showing it restores
normal permission checks. Showing the last one restores policy 5.0 or 6.0.

### Retire and purge a source

```sh
fyrr writer source retire asana-ops            # stop serving it
fyrr writer source purge asana-ops             # print what a purge deletes
fyrr writer source purge asana-ops --confirm   # retire it and delete its data
```

**Both are final.** To index the source again, add it under a new `id`.

- **Retire** denies the source to every reader from its next version check on. Envelopes that
  arrive later are rejected. The data stays in storage.
- **Purge** without `--confirm` prints the number of rows, envelopes and cursors. With
  `--confirm` it retires the source and deletes its rows, state, envelopes and cursors. If it
  is interrupted, run it again.
- **Afterwards**, delete the `[[sources]]` block. See
  [retiring and purging sources](blocked-sources.md#retiring-and-purging-sources).

**For a source in `blocked_sources`**, try a sync first. Most recover with it, and only
the others need a purge: see [recover a blocked
source](blocked-sources.md#recover-a-blocked-source). Never delete, copy or restore cursor
objects by hand.

### Save a private note

Set `FYRR_NOTE_KEY` to your personal write key. Use the [writer MCP address](http-api.md#private-notes)
over HTTPS or loopback HTTP. Save a UTF-8 text file in slot 1, replacing anything there,
or remove it. Only the text is sent, with client label `fyrr-cli`.

```sh
fyrr writer note --url http://127.0.0.1:8081/mcp 1 "meeting notes.txt"
fyrr writer note --url http://127.0.0.1:8081/mcp 1 --remove
```

### Publish API keys

```sh
fyrr writer keys
```

The command publishes the [API keys](identity.md#identityapi_keys) of the configuration for
the whole deployment, as one object under the storage root. It replaces the published set, so
a key that you removed from the file stops working. When the set is current, it writes nothing.

- **What is stored:** a keyed hash of each key, its roles and its namespace prefix. The object
  never holds a secret or a name. The `readers` of a key are not in it either:
  `fyrr writer commit` publishes them in each namespace.
- **Needs** neither a namespace nor a lease.

| Code | What it means | What to do |
| --- | --- | --- |
| `configuration_invalid` (exit 1) | A secret is not set or malformed, or two keys share one. The published set is unchanged. | Correct the environment variables. A warning on stderr gives the variable of each key whose secret is not set or malformed. |
| `committer_busy` (exit 75) | Another process publishes keys at the same time. | Run the command again. |

### Store a credential

```sh
fyrr writer credential --name jira --from-env FYRR_JIRA_API_TOKEN
```

The command encrypts the value of the variable and stores it in the namespace. The namespace
must exist, and [`identity.encryption_key`](identity.md) must be set. Without the key the
command fails with `encryption_key_missing`.

- **`--name`** is the name of the stored credential.
- **`--from-env`** is the variable that holds the value. A secret is never passed on the
  command line.

To use the value, keep `{ env = "FYRR_JIRA_API_TOKEN" }` in the settings of the source, and map
that variable to the stored name:

```toml
[writer.credentials]
FYRR_JIRA_API_TOKEN = "jira"
```

If the command exits 1 with `lease_lost`, another writer took over the namespace meanwhile, and
its value stays. Run the command again if you still want yours.

#### Replace a Google access token

A pasted token expires. To replace it without editing the source each time, keep
its `access_token` reference and add a mapping under `[writer.credentials]`.
For the Gmail example, the first entry reads the mailbox. Add the second only
if Alice has a reader profile.

```toml
[writer.credentials]
FYRR_GMAIL_TOKEN = "gmail-ops"
FYRR_GMAIL_ALICE = "gmail-ops-alice"
```

With the [namespace and encryption key](#store-a-credential) ready, put each new
token in its own environment variable. Run the matching command before expiry.
Repeat it with the same name to replace that token for the next run.

```sh
fyrr writer credential --name gmail-ops --from-env FYRR_GMAIL_TOKEN
fyrr writer credential --name gmail-ops-alice --from-env FYRR_GMAIL_ALICE
```

For another source, substitute its variable and a unique stored name in both
places. A refused personal token excludes that reader. For a failed content
read, run `fyrr writer status --sources --json` on the writer host (needs v0.3.0).
In `last_failure.next`, “refused authentication” means check the credential or
delegation. “Denied access” means check the permissions on the source.
