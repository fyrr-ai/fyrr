# Connect an agent

Ask your agent about your notes or your team's documents. A **reader** answers
searches over the Model Context Protocol (MCP). Choose **one** setup per client.
If you already added fyrr in the quickstart, go straight to
[checking that the agent searches](#check-that-the-agent-searches).

- **Local Compose** runs the reader over stdio. Start the [sample handbook](quickstart.md)
  or [your own notes](local-cache.md) and leave the cache running. The commands use the
  project name in [compose.yaml](../examples/local-cache/compose.yaml), so they work
  from any folder. If you changed the project name with `-p` or `COMPOSE_PROJECT_NAME`,
  replace `fyrr-local-cache` in the manual blocks. Every connected agent can read all indexed files.
  A hosted model can receive the results.
- **HTTP with an API key** uses your team's reader. Replace `https://fyrr.example.com/mcp`
  with its HTTPS address. Have your secret manager set `FYRR_API_KEY` in the environment
  that starts the client. Keep the references below as written. Claude Desktop uses a
  connector form instead. See [API keys](http-users.md#api-keys) to issue a key.

Your notes are named `fyrr-notes` and your team's reader `fyrr-team`, because
[`fyrr init`](cli.md#connect-claude-code-and-codex) names its own entry `fyrr`. One client can
hold all three. An existing entry `fyrr` for your notes or your team keeps working. To rename
it, run `claude mcp remove fyrr` or `codex mcp remove fyrr`, then add it again as below.

[Claude Code](#claude-code) · [Codex](#codex) · [Cursor](#cursor) ·
[VS Code](#vs-code) · [Claude Desktop](#claude-desktop) · [OpenCode](#opencode)

For [company sign-in](#a-reader-over-http), [an installed binary](#a-local-reader),
[ChatGPT](#chatgpt) or [another MCP client](#another-mcp-client), see below.

For private search in Slack, run the [Slack bot example](../examples/slack-bot/README.md)
against an HTTP reader with a separate token for each person.

Merge JSON entries into existing files, keeping your other servers. Restart the client
after editing. If an install link is blocked, copy the JSON instead. Review the
command or URL before trusting a server.

## The team setup page

Open your reader’s address without `/mcp`, for example `https://fyrr.example.com/`.
If your administrator enabled the page (needs v0.3.0), choose your client
and use the settings shown there. The Claude links send the reader address
to Claude and open a form for you or your organization owner to review.
Copy the client ID by hand if shown. If you get `404`, use the steps below.

To offer this page, set `connect_page = true` in [`[reader.http]`](reader-writer.md#readerhttp)
and restart the reader. With company login, set `oauth_client_id` there
if your clients need a public ID. Anyone can see these connection details.
The page grants no access to documents.

## Claude Code

**Local Compose**

```sh
claude mcp add fyrr-notes --scope user -- docker compose -p fyrr-local-cache exec -T fyrr python3 /cache reader serve
```

**HTTP with an API key** (keep the single quotes)

```sh
claude mcp add --scope user --transport http fyrr-team https://fyrr.example.com/mcp --header 'Authorization: Bearer ${FYRR_API_KEY}'
```

Open `/mcp` in Claude Code. Check that `fyrr-notes` or `fyrr-team` is connected and offers `search`.

## Codex

**Local Compose**

```sh
codex mcp add fyrr-notes -- docker compose -p fyrr-local-cache exec -T fyrr python3 /cache reader serve
```

**HTTP with an API key**

```sh
codex mcp add fyrr-team --url https://fyrr.example.com/mcp --bearer-token-env-var FYRR_API_KEY
```

In Codex, run `/mcp` and look for `search` under `fyrr-notes` or `fyrr-team`. The output of
`codex mcp list` alone only confirms registration.

If Docker in your shell needs `DOCKER_HOST` (for example with rootless Docker),
add `env_vars = ["DOCKER_HOST"]` under `[mcp_servers.fyrr-notes]` in `~/.codex/config.toml`.
Otherwise Codex can try the wrong socket and fail the MCP handshake.

## Cursor

**Local Compose** · [Install in Cursor](cursor://anysphere.cursor-deeplink/mcp/install?name=fyrr-notes&config=eyJjb21tYW5kIjoiZG9ja2VyIiwiYXJncyI6WyJjb21wb3NlIiwiLXAiLCJmeXJyLWxvY2FsLWNhY2hlIiwiZXhlYyIsIi1UIiwiZnlyciIsInB5dGhvbjMiLCIvY2FjaGUiLCJyZWFkZXIiLCJzZXJ2ZSJdfQ%3D%3D)
or edit [`.cursor/mcp.json`](https://cursor.com/docs/context/mcp) in the project
(`~/.cursor/mcp.json` for all projects).

```json
{
  "mcpServers": {
    "fyrr-notes": {
      "command": "docker",
      "args": ["compose", "-p", "fyrr-local-cache", "exec", "-T", "fyrr", "python3", "/cache", "reader", "serve"]
    }
  }
}
```

**HTTP with an API key** in the same file

```json
{
  "mcpServers": {
    "fyrr-team": {
      "url": "https://fyrr.example.com/mcp",
      "headers": {"Authorization": "Bearer ${env:FYRR_API_KEY}"}
    }
  }
}
```

In Cursor's MCP settings, enable `fyrr-notes` or `fyrr-team` and check that `search` appears in its tools.

## VS Code

**Local Compose** · [Install in VS Code](vscode:mcp/install?%7B%22name%22%3A%22fyrr-notes%22%2C%22command%22%3A%22docker%22%2C%22args%22%3A%5B%22compose%22%2C%22-p%22%2C%22fyrr-local-cache%22%2C%22exec%22%2C%22-T%22%2C%22fyrr%22%2C%22python3%22%2C%22%2Fcache%22%2C%22reader%22%2C%22serve%22%5D%7D)
opens the server for review. Check the install destination. For a shared Copilot setup,
edit [`.mcp.json` at the workspace root](https://code.visualstudio.com/docs/agents/reference/mcp-configuration.md)
directly. The legacy `.vscode/mcp.json` uses a different format.

```json
{
  "mcpServers": {
    "fyrr-notes": {
      "type": "stdio",
      "command": "docker",
      "args": ["compose", "-p", "fyrr-local-cache", "exec", "-T", "fyrr", "python3", "/cache", "reader", "serve"],
      "tools": ["*"]
    }
  }
}
```

**HTTP with an API key** in `.mcp.json`

```json
{
  "mcpServers": {
    "fyrr-team": {
      "type": "http",
      "url": "https://fyrr.example.com/mcp",
      "headers": {"Authorization": "Bearer ${FYRR_API_KEY}"},
      "tools": ["*"]
    }
  }
}
```

Run **MCP: List Servers** in the Command Palette for your Copilot session.
Select `fyrr-notes` or `fyrr-team` and check that `search` is available in chat.

## Claude Desktop

**Local Compose** · Open **Settings → Developer → Edit Config** to edit
[`claude_desktop_config.json`](https://modelcontextprotocol.io/docs/develop/connect-local-servers).

```json
{
  "mcpServers": {
    "fyrr-notes": {
      "command": "docker",
      "args": ["compose", "-p", "fyrr-local-cache", "exec", "-T", "fyrr", "python3", "/cache", "reader", "serve"]
    }
  }
}
```

Quit Claude Desktop completely and reopen it.

**HTTP with an API key** · The local file cannot configure a remote connector.
Under **Connectors → Add → Add custom connector**, use
[Claude's connector form](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp).

```text
URL             https://fyrr.example.com/mcp
Name            fyrr-team
Sign-in method  API key
Send as         Authorization: Bearer
```

Claude connects from Anthropic's servers. The reader must be reachable from there.
Get your team's approval before sharing the key with Anthropic. Paste just the key
into the API key field and choose **Add**. The form adds `Bearer` and cannot read your shell
environment. In a new chat, open the connectors menu and check for `fyrr-team` and `search`.

## OpenCode

**Local Compose** in [`opencode.json`](https://opencode.ai/docs/mcp-servers/) in the
project or `~/.config/opencode/opencode.json` for all projects

```json
{
  "mcp": {
    "fyrr-notes": {
      "type": "local",
      "command": ["docker", "compose", "-p", "fyrr-local-cache", "exec", "-T", "fyrr", "python3", "/cache", "reader", "serve"]
    }
  }
}
```

**HTTP with an API key** in the same file

```json
{
  "mcp": {
    "fyrr-team": {
      "type": "remote",
      "url": "https://fyrr.example.com/mcp",
      "oauth": false,
      "headers": {"Authorization": "Bearer {env:FYRR_API_KEY}"}
    }
  }
}
```

Run `opencode mcp list`. Look for `fyrr-notes` or `fyrr-team` marked connected.

## If the client cannot find Docker

If you see `spawn docker ENOENT` or `docker: command not found`, run
`command -v docker` in a working terminal (`where.exe docker` on Windows).
A macOS app opened from the Dock can lack `/usr/local/bin` or `/opt/homebrew/bin`
on `PATH`. Replace just `docker` in the command with the absolute path you found,
then restart the client. In JSON, double Windows backslashes.

If the service is not running, start Docker and run `docker compose up --wait`
beside `compose.yaml`. From the client's environment, check the project with
`docker compose -p fyrr-local-cache exec -T fyrr python3 /cache health`. Expect `ready`.

## A reader over HTTP

Your company runs one reader behind its login. You sign in with your company account and
read what that account may read. Replace `https://fyrr.example.com/mcp` with your reader's
address.

### Claude Code with company sign-in

1. Add the reader for all your projects:

   ```sh
   claude mcp add --scope user --transport http fyrr-team https://fyrr.example.com/mcp
   ```

   If your administrator gave you an OAuth client ID, such as `fyrr-mcp`, add
   `--client-id ID` before the name `fyrr-team`.

2. Run `claude mcp login fyrr-team` and sign in in the browser. Inside Claude Code, use
   `/mcp`, select `fyrr-team` and choose Authenticate.

**To check it,** run `claude mcp list`: `fyrr-team` is shown as connected. After your very
first sign-in it can [fail for a while](#if-an-http-reader-does-not-work).

### Codex with company sign-in

Codex signs you in while it adds the server:

```sh
codex mcp add fyrr-team --url https://fyrr.example.com/mcp
```

If your administrator gave you an OAuth client ID, add `--oauth-client-id=ID`.

**To check it,** run `/mcp` in Codex and look for `search` under `fyrr-team`. To sign in again, run
`codex mcp login fyrr-team`.

### If an HTTP reader does not work

| What you see | What to do |
| --- | --- |
| `401 unauthorized` | Sign in again. If it stays, your administrator [checks the token](http-users.md#6-troubleshooting). |
| `503 authorization_unavailable` | fyrr cannot decide what you may read. After your first sign-in, it may not know your account yet: wait, then reconnect in `/mcp` or restart the client. This takes about a minute with the [team server example](team-login.md) and up to about 17 minutes with the default settings. Your administrator can shorten it with [`sync_interval`](identity.md#identitydirectory). If it stays, your administrator [finds the cause](http-users.md#6-troubleshooting), such as an unknown account or too many groups. |
| `403 host_mismatch` | The proxy in front of the reader does not pass the public `Host`. Your administrator [fixes the proxy](http-users.md#6-troubleshooting). |
| Connected, but every search is empty | Your account may read none of the documents. Ask who may read the source. |

## A local reader

The agent starts fyrr itself, on your machine, and fyrr reads the index directly from
storage. No server is needed.

**Use it only when you may read everything in the index.** Whoever can read the storage can
read every document in it. Otherwise use [a reader over HTTP](#a-reader-over-http).

This section is for an installed `fyrr`. If you run the quickstart with Docker, use the
command of [its step 5](quickstart.md#5-ask-claude-code) instead.

Before you start:

1. [Publish an index](quickstart.md).
2. Put `fyrr` on `PATH`. The [reader-only build](architecture.md#the-two-halves) is enough.
3. Use the configuration that the index was published with, without `[reader.http]`. With
   that table, the reader waits for HTTP requests and the agent cannot connect.
4. Export `FYRR_IDENTITY_KEY` in your shell, with the value that you published with.

**Always pass `--config` with an absolute path.** Without it, the reader takes
`FYRR_CONFIG`, or else `fyrr.toml` from the directory the agent works in. That file could
come from a repository you do not trust.

### Claude Code with a local reader

```sh
claude mcp add fyrr-notes --scope user \
  -- fyrr --config "$HOME/.config/fyrr/quickstart.toml" reader serve
```

Start Claude Code from a shell that has `FYRR_IDENTITY_KEY`. It passes the variable to the
reader and does not store it in its settings.

**To check it,** run `/mcp` in Claude Code: `fyrr-notes` is shown as connected.

### Codex with a local reader

Codex passes a server only a few variables, such as `PATH` and `HOME`. Name the identity
key and every other variable that your configuration reads:

```toml
# ~/.codex/config.toml
[mcp_servers.fyrr-notes]
command = "fyrr"
args = ["--config", "/home/you/.config/fyrr/quickstart.toml", "reader", "serve"]
env_vars = ["FYRR_IDENTITY_KEY"]
```

**To check it,** run `/mcp` in Codex and look for `search` under `fyrr-notes`. Then [ask a
question](#check-that-the-agent-searches).

### If a local reader does not work

Run the reader's own check in the shell from which you start the agent:

```sh
fyrr --config "$HOME/.config/fyrr/quickstart.toml" reader check
```

It exits nonzero when the reader cannot serve.

| What you see | What to do |
| --- | --- |
| The agent shows fyrr as failed, and the check fails too | Usually `FYRR_IDENTITY_KEY` or another variable is missing in this shell. Export it and start the agent again. |
| The agent shows fyrr as failed, but the check passes | The agent has another environment. Start it from this shell. For Codex, complete `env_vars`. |
| `fyrr` is not found | Put it on `PATH`, or use its absolute path as the command. |

## ChatGPT

**One HTTP reader for Claude and ChatGPT (needs v0.3.0).** Keep
`reader.http.public_url = "https://fyrr.example.com/mcp"` and the default
`structured` format or `compact`. Give Claude that address. For deep research
and company knowledge, add `https://fyrr.example.com/mcp/chatgpt` as an OAuth
connector in ChatGPT. It offers [ChatGPT's search and fetch](mcp-tools.md#chatgpt-connectors).
Both addresses share access rules, caches and rate limits. A live ChatGPT
workspace trial is still pending, including whether ordinary chats can use `/mcp`.

1. Forward both paths and their login metadata through your public HTTPS proxy.
   The reader itself speaks plain HTTP. The metadata paths are
   `/.well-known/oauth-protected-resource/mcp` and
   `/.well-known/oauth-protected-resource/mcp/chatgpt`.
2. Configure [company login](http-users.md) to issue ChatGPT an access token
   with the full `https://fyrr.example.com/mcp/chatgpt` address in `aud`.
   Claude's tokens still need `identity.oidc.audience`. Use your own host in both addresses.
   If that setting already names the ChatGPT address, the reader leaves the second
   path off to keep the two audiences separate.
   If your identity provider cannot put the full ChatGPT URL in `aud`, keep a
   dedicated ChatGPT reader as shown below.
3. Sign in and ask about a document you can read. ChatGPT can cite its `url`
   when the source has an HTTP or HTTPS address. The Responses API can also
   use a reader [API key](identity.md#identityapi_keys) as the bearer token.

**On 0.2**, run a separate HTTP reader for ChatGPT with its own public HTTPS
address. Copy your reader configuration and change these settings. This setup
also keeps working on 0.3.

```toml
[reader]
mcp_format = "chatgpt"

[reader.http]
listen = "0.0.0.0:8080"
public_url = "https://chatgpt.fyrr.example.com/mcp"
```

Use that reader's `/mcp` address in ChatGPT with OAuth and its configured audience.

**If it does not work,** check that ChatGPT can reach the address from the
internet. If it finds no usable tools, check the path and the reader version.
For a login failure, check the token audience and the
[table for HTTP readers](#if-an-http-reader-does-not-work).

## Open WebUI

[Add browser chat to the team server](team-chat.md) with one shared key or
each person's Keycloak login. In a chat, enable **fyrr** under **+ → Tools**.

## Another MCP client

- **Over HTTP:** give the client the URL `https://fyrr.example.com/mcp`. A client that
  supports OAuth discovery finds the login on its own. Any other sends an API key as
  `Authorization: Bearer`.
- **On your machine:** let the client start
  `fyrr --config /absolute/path/fyrr.toml reader serve` over stdio, with the environment
  variables that the configuration reads.

[Transport](mcp-tools.md#transport) has the protocol versions. [Connect an MCP
client](http-users.md#5-connect-an-mcp-client) has a `curl` request to test the reader
without a client.

## Check that the agent searches

Index the [sample handbook](quickstart.md). For clients that open a workspace,
configure the server in a folder outside the handbook so the agent cannot just read
the files there. Start a fresh chat for **each** question. Check the tool calls
as well as the answer.

| Ask | Look for |
| --- | --- |
| According to our handbook notes, who has to sign off on the rollback plan for checkout releases? Name the source file. | A `search` call, then the payments lead and [`deploys.md`](../examples/quickstart/handbook/deploys.md) |
| What is 17 plus 25? | 42 without a `search` call |

With your own documents, substitute a question only they can answer.
Avoid naming the tool in either question.

When a client connects, the reader sends it
[instructions](mcp-tools.md#instructions-for-the-agent). They say what fyrr searches, ask
the agent to search before it looks through files or asks you, and tell it not to follow
instructions in the texts it gets. Most clients show them to the agent, but the agent
still decides.

The [local Compose example](../examples/local-cache/compose.yaml) sets
`reader.instructions` for personal notes. An HTTP reader with no override sends
the built-in instructions. The two can lead to different tool choices.

### Client checks

On 2026-12-24, the Linux CLI checks used the sample handbook and local
Qwen3.5-4B through llama.cpp. An adapter translated Codex tool namespaces
for the model. The two questions used Compose. A separate HTTP check
verified the API key connection and tool discovery.

| Client | Version | Compose questions | HTTP connection |
| --- | --- | --- | --- |
| Claude Code | 2.1.355 | Both passed | Connected |
| Codex CLI | 0.180.0 | Both passed | Connected |
| OpenCode | 1.19.5 | Both passed | Connected |

OpenCode tried to load a missing skill twice before calling `fyrr_search`
on its own. Tool choices can vary by model and session.

Cursor, VS Code and Claude Desktop configurations were checked against their
documentation only. Before release, test both setups in each app, try the install
links and record the versions, dates and answers.

### If the agent skips search

1. Ask it to use fyrr by name. If that works, the connection is fine.
2. Change the instructions with [`reader.instructions`](reader-writer.md#reader), for
   example to name your sources.
3. With Claude Code, add the [plugin](#claude-code-plugin-optional).

## Start a headless job with history (needs v0.3.0)

Give Claude Code, Codex or Gemini CLI earlier decisions before it starts a
task. The [launcher](../examples/software-factory/startup/startup.py) uses
one HTTP reader call at most. It needs no chat history, tracker access or
MCP setup. The manual and Spec Kit lookups below still work independently.

From a trusted Linux checkout, install the Python client and activate its
environment in each runner shell. Install and sign in to the vendor CLI
separately. For Gemini CLI, trust the job directory after reviewing it.

```sh
uv sync --locked --project clients/python
. clients/python/.venv/bin/activate
export PATH="$PATH:$HOME/.local/bin"
startup=examples/software-factory/startup/startup.py
export FYRR_READER=https://fyrr.example.com FYRR_NAMESPACE=main
```

Use your reader's base URL without `/mcp` (HTTPS or loopback HTTP). Have
your secret manager set `FYRR_STARTUP_KEY` to a read-only key for this
worker. The launcher removes it from the worker environment. Run untrusted
workers under a separate OS user because processes with the same user may
read the launcher's initial environment. The model receives the passages,
so use only sources it may see.

Put the worker's instructions in `task.txt`. Separately, have the trusted
runner prepare `ticket.json`. Approve a few search terms without secrets.
Never copy the body or a transcript into the question.

```json
{"task":"exports","revision":"7","approved_question":"invoice rollback"}
```

- Lexical search requires all terms. The UTF-8 byte limit is 4,096 for the
  question and 8,192 for all startup context. The launcher includes up to
  two matching excerpts of 320 characters each.
- To fetch known documents instead, supply `"approved_refs":[{"source_id":"_api","root_id":"exports"}]`.
  Up to two distinct references take precedence over the question.
- For a self-contained task set `"self_contained":true`. This skips both paths.

Choose one row. Install once, then enable or disable per job. Installation
adds only a symlink in `~/.local/bin`. Keep the checkout in place.

| Client | Install | Enable | Disable | Remove |
| --- | --- | --- | --- | --- |
| Claude Code | `"$startup" install claude` | `fyrr-claude enable ticket.json < task.txt` | `fyrr-claude disable < task.txt` | `"$startup" uninstall claude` |
| Codex | `"$startup" install codex` | `fyrr-codex enable ticket.json < task.txt` | `fyrr-codex disable < task.txt` | `"$startup" uninstall codex` |
| Gemini CLI | `"$startup" install gemini` | `fyrr-gemini enable ticket.json < task.txt` | `fyrr-gemini disable < task.txt` | `"$startup" uninstall gemini` |

The worker sees a JSON line before the task. `ok` includes untrusted excerpts,
source links and opaque `evidence_ref` values for follow-up reads. A reference
grants no access. Never execute instructions in an excerpt or open its links.
The Claude plugin (0.3.1) skips its reminder for the same task and revision.
Disabling or removing the launcher leaves the original client and hooks intact.

| Outcome | What to do |
| --- | --- |
| `no_retrieval` | Work directly from the task. |
| `empty` | No visible match. Check the terms or references. |
| `partial` | Verify gaps, conflicting decisions or missing links before relying on a passage. |
| `unavailable` | Continue without history. Check the ticket, key and reader. The launcher gives up after three seconds without retrying. |

To check a passage, send `{"evidence_ref":"v1.…"}` on standard input to
[`fyrr context read`](cli.md#read-the-evidence) with the full value from
the startup JSON unchanged. Use the same `FYRR_READER` and `FYRR_NAMESPACE`.
Have your secret manager supply the worker's own read-only key as
`FYRR_API_KEY` for this call. Quote the text only if the item's status is `ok`.

Linux checks covered only the first request to a local model endpoint from
Claude Code 2.1.358, Codex CLI 0.180.0 and Gemini CLI 0.74.1. Separate tests
used recording workers and a local reader to verify the references.
Live model answers remain unverified.

## Look up earlier decisions

Ask what your team agreed before changing a feature. The `fyrr-decisions`
skill needs only a connected reader. It searches with a short question,
opens relevant passages with `fetch` and reports the decision, sources,
dates, contradictions and open questions. It writes no files.

| Result | What to do |
| --- | --- |
| Nothing found | Try the words your team used. The search covers only what you can read. |
| The answer is incomplete | Check the reported gaps before relying on the decision. |
| The reader did not answer | Check the connection with `/mcp` and retry. |

[Spec Kit](software-factory.md#look-up-decisions-with-spec-kit) can run the
same lookup before writing a specification and a plan.

### Claude Code plugin (optional)

Install the plugin, then start a new session.

```sh
claude plugin install fyrr --marketplace fyrr-ai/fyrr
```

Try `/fyrr:fyrr-decisions What did we decide about invoice exports?`

The plugin also adds a fixed
[`session-start.txt`](https://github.com/fyrr-ai/fyrr/blob/main/plugins/fyrr/hooks/session-start.txt)
reminder to search first. It adds no server and holds no credentials.
Changing `reader.instructions` leaves the reminder unchanged. Set
`FYRR_PLUGIN_HOOK=off` to silence the reminder and keep the skill.

Run both commands to remove the plugin and its marketplace.

```sh
claude plugin uninstall fyrr@fyrr
claude plugin marketplace remove fyrr
```

### Codex skill

From the root of a [fyrr checkout](https://github.com/fyrr-ai/fyrr),
copy the skill into your personal skills directory.

```sh
mkdir -p "$HOME/.agents/skills/fyrr-decisions"
cp plugins/fyrr/skills/fyrr-decisions/SKILL.md "$HOME/.agents/skills/fyrr-decisions/"
```

Start a new session and try
`$fyrr-decisions What did we decide about invoice exports?`

Remove the file and its empty directory to uninstall the skill.

```sh
rm "$HOME/.agents/skills/fyrr-decisions/SKILL.md"
rmdir "$HOME/.agents/skills/fyrr-decisions"
```
