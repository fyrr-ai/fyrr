# Connect an agent

> **In short**
>
> - One command adds fyrr to Claude Code, Codex or another MCP client. ChatGPT needs a
>   reader that is set up for it.
> - The reader tells the agent what fyrr searches and asks it to search first. You do not
>   have to install anything else.
> - The agent finds only what you may read.

| You have | Go to |
| --- | --- |
| The address of your company's reader, such as `https://fyrr.example.com/mcp` | [A reader over HTTP](#a-reader-over-http) |
| fyrr and its configuration file on your own machine | [A local reader](#a-local-reader) |
| ChatGPT, or the Responses API | [ChatGPT](#chatgpt) |
| A client that is not on this page | [Another MCP client](#another-mcp-client) |
| A connected agent that does not search | [Check that the agent searches](#check-that-the-agent-searches) |

A **reader** is the fyrr process that answers searches. If nobody runs one yet, start with
the [quickstart](quickstart.md) for yourself or with [HTTP login and users](http-users.md)
for a team.

## A reader over HTTP

Your company runs one reader behind its login. You sign in with your company account and
read what that account may read. Replace `https://fyrr.example.com/mcp` with your reader's
address.

### Claude Code

1. Add the reader for all your projects:

   ```sh
   claude mcp add --scope user --transport http fyrr https://fyrr.example.com/mcp
   ```

   If your administrator gave you an OAuth client ID, such as `fyrr-mcp`, add
   `--client-id ID` before the name `fyrr`.

2. Start Claude Code, run `/mcp`, select fyrr and choose Authenticate. You do this once.

**To check it,** run `/mcp` again: fyrr is shown as connected.

### Codex

Codex signs you in while it adds the server:

```sh
codex mcp add fyrr --url https://fyrr.example.com/mcp
```

If your administrator gave you an OAuth client ID, add `--oauth-client-id ID`.

**To check it,** run `codex mcp list`: fyrr is in the list. To sign in again, run
`codex mcp login fyrr`.

### An agent without a person

An agent that runs on its own cannot sign in. It uses an API key instead. [API
keys](http-users.md#api-keys) shows how to create one and has the commands for Claude Code
and Codex. Keep the key in an environment variable, not in the command.

### If an HTTP reader does not work

| What you see | What to do |
| --- | --- |
| `401 unauthorized` | Sign in again. If it stays, your administrator [checks the token](http-users.md#6-troubleshooting). |
| `503 authorization_unavailable` | Usually you are signed in, but fyrr does not know your account yet. Ask your administrator to check the user directory. |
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
claude mcp add fyrr --scope user \
  -- fyrr --config "$HOME/.config/fyrr/quickstart.toml" reader serve
```

Start Claude Code from a shell that has `FYRR_IDENTITY_KEY`. It passes the variable to the
reader and does not store it in its settings.

**To check it,** run `/mcp` in Claude Code: fyrr is shown as connected.

### Codex with a local reader

Codex passes a server only a few variables, such as `PATH` and `HOME`. Name the identity
key and every other variable that your configuration reads:

```toml
# ~/.codex/config.toml
[mcp_servers.fyrr]
command = "fyrr"
args = ["--config", "/home/you/.config/fyrr/quickstart.toml", "reader", "serve"]
env_vars = ["FYRR_IDENTITY_KEY"]
```

**To check it,** run `codex mcp list`: fyrr is in the list. Then [ask a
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

ChatGPT's connectors (deep research, company knowledge and the Responses API) call only a
`search` and a `fetch` of [their own shape](mcp-tools.md#chatgpt-connectors). Run a
separate reader for them, beside the one that your other agents use.

1. Copy the configuration of your HTTP reader and change these keys. ChatGPT reaches the
   reader over the internet, so `public_url` must be a public HTTPS address of its own:

   ```toml
   [reader]
   mcp_format = "chatgpt"

   [reader.http]
   listen = "0.0.0.0:8080"
   public_url = "https://chatgpt.fyrr.example.com/mcp"
   ```

   The listener speaks plain HTTP. Put a proxy with TLS in front of it, as for [any reader
   over HTTP](http-users.md#3-start-the-writer-and-the-reader).

2. In ChatGPT, add a connector with that URL as its MCP server and OAuth as its
   authentication. The reader points ChatGPT to the company login at
   `/.well-known/oauth-protected-resource` ([HTTP login and users](http-users.md)).
3. Sign in. Each user reads only what their own account may read.

The Responses API can pass an [API key](identity.md#identityapi_keys) of the reader as the
bearer token instead.

**To check it,** ask a question whose answer is in your documents. ChatGPT cites a result
by its `url`, which is present when the source of the document is an `http` or `https`
address.

**If it does not work,** check that the address is reachable from the internet, then use
the [table for HTTP readers](#if-an-http-reader-does-not-work). If ChatGPT finds no usable
tools, check that this reader has `mcp_format = "chatgpt"`.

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

Ask a question whose answer is in your documents, without naming fyrr. Look for a `search`
call in what the agent does.

When a client connects, the reader sends it
[instructions](mcp-tools.md#instructions-for-the-agent). They say what fyrr searches, ask
the agent to search before it looks through files or asks you, and tell it not to follow
instructions in the texts it gets. Most clients show them to the agent, but the agent
still decides.

If the agent does not search:

1. Ask it to use fyrr by name. If that works, the connection is fine.
2. Change the instructions with [`reader.instructions`](reader-writer.md#reader), for
   example to name your sources.
3. With Claude Code, add the plugin.

### Claude Code plugin (optional)

An agent with many tools sometimes looks through files first. The plugin adds a reminder
at the start of every Claude Code session:

```sh
claude plugin install fyrr --marketplace fyrr-ai/fyrr
```

- It adds no server and holds no credentials. Connect the reader as above.
- Its text is fixed
  ([`session-start.txt`](https://github.com/fyrr-ai/fyrr/blob/main/plugins/fyrr/hooks/session-start.txt))
  and does not follow `reader.instructions`.
- Set `FYRR_PLUGIN_HOOK=off` in the environment to silence it.
- It is made for Claude Code only.
