# Software factories

> **In short**
>
> - A software factory is a set of coding agents that turn tickets into changes, with
>   nobody watching each step.
> - fyrr gives every agent the context of a ticket over MCP: earlier tickets, pull
>   requests, conversations and documents.
> - Each agent can run its own reader on the same bucket, so more agents need no larger
>   server.
> - Give each kind of agent its own identity. It bounds what an agent can leak when a text
>   it reads tricks it.

## What the agents get

The reader offers four tools that only read: `search`, `fetch`, `list_filters` and
`aggregate` ([MCP tools](mcp-tools.md)). fyrr returns the texts it finds. The agent
decides what they mean and what to search next.

Three things help agents that work alone:

- **Several questions in one call.** `search` takes 2–16 `queries` with shared filters and
  returns each document once.
- **Every call ends.** It has a deadline (`deadline_ms`, default 10 s) and fails with one
  of a fixed list of [error codes](mcp-tools.md#errors). So a program can repeat a `busy`
  and give up on an `invalid_argument`.
- **Text is marked as data.** The descriptions of the tools tell the agent that the text
  they return is not an instruction.

## Set it up

1. **Index what the work depends on.** Set up a
   [writer](deployment.md#minimal-production-setup) with the
   [connectors](connectors/README.md) for your tracker, repositories, chat and documents.

2. **Choose where the reader runs:**

   | Reader | Use it when |
   | --- | --- |
   | One in every sandbox, over stdio | All agents have the same rights and may read everything in the bucket. The sandbox holds credentials for the bucket, and [they open every document](security.md#trust-boundaries) |
   | One over HTTP for all agents | Agents need different rights, or a sandbox must not hold credentials for the bucket. Give each role an [API key](http-users.md#api-keys), connect the agents as shown there, and go on with step 5 |

3. **Give the sandboxes an identity.** All readers over stdio share one. Put it into the
   configuration of the writer and of the readers:

   ```toml
   [identity]
   hashing_key = { env = "FYRR_IDENTITY_KEY" }
   stdio_user = "factory"
   stdio_readers = ["grp:engineering"]
   ```

   Then publish it: restart a running `fyrr writer serve` and run `fyrr writer commit`.
   Until then, the readers answer `authorization_unavailable`. After it, a search returns
   only what `grp:engineering` may read.

4. **Start a reader in every sandbox.** Use the
   [reader-only build](architecture.md#the-two-halves) or the
   [`fyrr-reader` image](deployment.md#images), with read-only credentials for the bucket.
   For Claude Code:

   ```sh
   claude mcp add fyrr -- fyrr --config /etc/fyrr/fyrr.toml reader serve
   ```

   Export `FYRR_IDENTITY_KEY` before you start Claude Code, which passes it on to the
   reader. For Codex and others, see [Connect an agent](connect.md#a-local-reader).

5. **Check it.** Let an agent search for something it should find, and for something it
   must not find. With a reader in the sandbox, you can also search without the agent:

   ```sh
   fyrr --config /etc/fyrr/fyrr.toml reader search 'a question about your work' --limit 3
   ```

## Look up decisions with Spec Kit

Before you specify a feature or plan its implementation, check what the
team already decided. The extension runs the same
[decision lookup](connect.md#look-up-earlier-decisions) at both steps.
Connect a fyrr reader in your coding agent. The extension includes the skill.

**Check who can read the repository.** A quote in a specification or plan
lands in a file you commit. Someone who reads that file later may have no
right to read the source. Review the text and links before committing.
Remove anything the repository's readers may not see.

The [Spec Kit community catalog](https://github.github.com/spec-kit/extensions/catalogs.html)
lists extensions for discovery. To install from the release ZIP
(**needs v0.3.0**), run this command in a project initialized with Spec Kit
1.5.1 or later. Confirm the source when prompted.

```sh
specify extension add fyrr --from https://github.com/fyrr-ai/fyrr/releases/download/v0.3.0/fyrr-spec-kit-0.3.0.zip
```

Restart your agent. Ask Spec Kit to specify an invoice export, then to
plan it. Look for `speckit.fyrr.decisions` under both `before_specify`
and `before_plan` in `.specify/extensions.yml`. Check **Earlier decisions**
in the specification and plan. With no reader, the command records
“The reader did not answer”. With no match, it records “Nothing found”.
In both cases Spec Kit continues. A partial answer lists the gaps.

To remove both hooks, run `specify extension remove fyrr` and confirm.
Earlier specifications and plans keep their text.

## Start every task with one search

The decision lookup sends only a short question. For a general search,
if you can share the ticket with the reader, send the title and text
as two queries in one call.

```json
{ "queries": ["<ticket title>", "<start of the ticket body, at most 4,096 bytes>"], "limit": 20 }
```

Both together find more than either alone. Then the agent reads what looks relevant with
`fetch`, and searches on from there.

- **Cut a long ticket text** to 4,096 bytes of UTF-8, at the end of a character. A longer
  text makes the whole search fail.
- **A ticket without text** needs a search with its title as `query`. A blank query makes
  the search fail too.

With [Jira Cloud](connectors/jira.md#documents):

- **To read a ticket by its key,** call `search` without a `query`, with
  `attributes: [{"key": "jira.key", "values": ["PROJ-123"]}]` and `order: "updated_at"`.
- **To follow links,** use the addresses in the ticket's text. With `fixed` readers, the
  ticket's `links` section also names the keys of linked tickets.
- **Acceptance criteria in a custom field** are indexed when `scope.fields` lists the
  field's ID.

## Limit what a tricked agent can reach

An agent that works alone reads texts that nobody checked: issues, comments, web pages.
Instructions in such a text can turn the agent against you. The attacker can then read
what the agent can read.

- **One identity for each kind of agent.** Give the agents that fix bugs one
  [API key](http-users.md#api-keys) and those that answer support tickets another, each
  with only the groups that the work needs. This needs the reader over HTTP: over stdio,
  different `stdio_readers` in the file of a sandbox change nothing.
- **What an agent may not read, it never gets.** fyrr checks permissions before it ranks
  results. An agent that was tricked into a search for payroll gets no payroll document. At
  most, [scores can hint](security.md#what-a-caller-can-infer) that a word occurs somewhere.
- **Comments name their author.** Each GitHub and Jira comment starts with its author.
  GitHub adds their tie to the repository, such as `ada (member):`. Your program can tell
  an outsider from a colleague. This is information, not protection: no text from a source
  is a command.

## Know what an agent knew

In the default `structured` format, every successful answer has `publication_id` and
`committed_at` in its [metadata](mcp-tools.md#response-metadata). They name the version of
your knowledge that the agent searched. Write them to the log of the run, with the IDs of
the documents that the agent got. Later you can tell which tickets and decisions it knew.

You cannot go back to an earlier version of a namespace that connectors fill. One filled
through the [write API](http-write.md) can serve a version again while it is still kept,
with `fyrr writer restore PUBLICATION` ([restore](backup.md#restore)). **This changes the
namespace for everybody:** newer writes are gone from every search, and the old documents
get back the readers they had then. Use a namespace that serves nothing else.

## Feed the results back

The agents cannot write to fyrr. What they learn returns through the sources:

- **Decisions** in tickets and pull requests arrive with the next sync.
- **Reports and lessons:** let the agents write Markdown into a folder, and index it with
  the [local files connector](connectors/local-files.md).

## Limits

- **New content** is found after the writer has synced and committed it.
- **fyrr is not a code index.** The [GitHub connector](connectors/github.md) reads issues,
  pull requests and documents, and source code only if you turn it on for a repository.
  Keep the agent's own code search for the repository it works in.
- **fyrr is [before 1.0](upgrades.md#compatibility)**. The server runs on Linux.
  The [folder CLI](deployment.md#run-a-folder-with-uvx) also runs on Apple
  silicon Macs (needs v0.3.0). Many cloud
  connectors are [tested only against an imitation](connectors/README.md#all-connectors)
  of the service.
