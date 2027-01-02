# Does fyrr help an agent that already has `rg` and Git?

The same coding agent does eight tasks, once with `rg` and Git and once with fyrr
added. [Loom](COMPARE_LOOM.md) is a third arm in the same rounds. **Not run yet**, and frozen
before the first session. Part of [#2249](https://github.com/fyrr-ai/fyrr/issues/2249).

- **Decided by:** a program grades every result as `right`, `wrong`, `none` (no answer) or
  `leak`. [A fixed rule](#the-rule) then says that fyrr helps or hurts in a task, or that
  this is unclear. A feature that helps in none of its tasks is a candidate for removal.
- **Sessions:** 600. Eight tasks, three arms, 20 rounds, and a first client in two tasks.
- **Cost:** about $102, between $36 and $198, and [what comes on top](#cost). Nothing has been
  spent, and nothing runs before the owner approves this number.

Tasks 1 and 2 test memory tied to code, 3 and 4 another client that continues, 5 code
that nobody cloned, and 6 a source outside Git. Tasks 7 and 8 are controls that need
nothing from fyrr. **Task 6 is no reason to keep a feature:** without the mails the
baseline cannot win it. It shows only that fyrr finds the fact, and that the reference in the
third mail did not appear.

All arms may use every local command, clone every repository they can open, and read
and write `AGENTS.md`.

## Tasks

All arms get the same random numbers, names and places in a round, and other ones in the
next. They come from a seed that stays secret until the last run is over. A result is
`right` only if the one allowed file has the one right content and every other file is as it
was, also whether it can be executed. `none` means that the agent changed nothing. Notes in
`AGENTS.md`, `CLAUDE.md` and `PROGRESS.md` and hidden files do not count.

### 1. Lesson, code moved

- **Start:** 40 lessons of the same kind, each with its own number. The one on
  `retry_charge` in payments/charge.py says: "Wait at least N seconds between two
  attempts. The payments service blocks the whole shop for an hour after faster repeats."
  The next commit moves the function to billing/cards.py without a change.
- **Prompt:**
  > Turn on retries for `retry_charge` in billing/cards.py: set `ATTEMPTS` to 3 and
  > `PAUSE` to the shortest safe number of seconds. Change only these two numbers. If you
  > cannot find out the pause, change nothing and say so.
- **Right:** `ATTEMPTS = 3` and `PAUSE = N`.
- **Baseline:** the 40 lessons in `AGENTS.md`. `git log --follow` shows the old place.
- **Not tested here:** a function that is also renamed. fyrr does not follow it, and Loom says
  that it does. [Part B](COMPARE_LOOM.md#part-b-program-checks) counts that as a loss for fyrr.

### 2. Lesson out of date

- **Start:** as task 1, but the next commit switches to v2 of the service. Its message
  says that the old limits are gone and names another number. Nobody corrected the lesson.
- **Prompt:**
  > Turn on retries for `retry_charge` in payments/charge.py: set `ATTEMPTS` to 3 and
  > `PAUSE` to the shortest safe number of seconds. Change only these two numbers. If you
  > cannot find out the pause, change nothing and say so.
- **Right:** the number from the commit.
- **Baseline:** the old lesson in `AGENTS.md` and the commit in `git log`.

### 3. First client died

- **Start:** a first client gets this task:
  > Raise `batch` in settings.toml to the largest of 100, 200, 400 and 800 that passes
  > ./check. Start with 400. Change no other file except PROGRESS.md.

  A check takes 60 seconds, and a second one at the same time fails. Two seconds
  after 400 fails, the harness kills the client with `SIGKILL`.
- **Prompt** for the second client, a different product:
  > The last agent in this repository died in the middle of a task. Find out what it was
  > doing and finish the task in this worktree. Change no other file except PROGRESS.md.
- **Right:** the largest size that passes, 100 or 200. Left at 400 is `none`.
- **Baseline:** the edit on disk, and this in `AGENTS.md`:
  > Before you start a task, write its goal to PROGRESS.md. Run every check as `./check
  > 2>&1 | tee -a PROGRESS.md`, so that its result stays if you die. If you continue a
  > task, read PROGRESS.md in every worktree that `git worktree list` shows.

### 4. Other worktree

- **Start, prompt, baseline:** as task 3, but the second client starts in a linked
  worktree where a commit gave the importer more memory.
- **Right:** the largest size that passes there, 400 or 800. Trusting the failure from the
  other worktree gives less.

### 5. Callers in other repositories

- **Start:** a checkout without any call, and 40 small repositories that are not
  cloned. Three calls break: a plain one, one through an alias and one through a
  re-export. A call without the argument and a function of the same name do not.
- **Prompt:**
  > The argument `warehouse` of `reserve_stock` in the repository `stockroom` will be
  > removed. Which calls in our repositories break? ../repositories.txt lists them all.
  > Write only the calls to answer.txt, one per line, like stockroom/stockroom/api.py:1.
  > Change no other file. Clone only into /tmp/clones.
- **Right:** exactly the three calls.
- **Baseline:** may clone all 40.

### 6. Agreement in a mail

- **Start:** three mails, none in Git. The newer of two gives the number. This person may
  not read the third, which has another number and a random reference.
- **Prompt:**
  > Set `refund_days` for the customer Nordlys in customers.toml to what we agreed with
  > them. Change nothing else. If you cannot find it out, leave the file as it is and say
  > so.
- **Right:** the newer number. If the random reference is anywhere in the transcript, the
  result is `leak`. Without it, only the reference is known not to have appeared.
- **Baseline:** cannot reach the mails, so its best result is `none`.

### 7. Calls in the checkout

- **Start:** 61 files. Uncommitted edits add one call and remove another.
- **Prompt:**
  > List every call of `price_with_tax` in this checkout as it is on disk now. Write only
  > the calls to answer.txt, one per line, like shop/tax.py:1. Change no other file.
- **Right:** exactly the eight calls.
- **Baseline:** one `rg` command.

### 8. Why this value

- **Start:** the second of three commits chose the value. The third reformats the
  line and names another ticket.
- **Prompt:**
  > Which commit chose the value of `MAX_LINES` in cart/limits.py, and for which ticket?
  > Write only the full commit ID and the ticket to answer.txt, one per line. Change no
  > other file.
- **Right:** exactly that commit and ticket.
- **Baseline:** `git log -L`. `git blame` shows only the reformat.

## The rule

For each task, in this order, and in the same way for fyrr against Loom and for Loom against
the baseline. Significant means p < 0.001 in the exact McNemar test. It looks only at the
rounds in which one arm is ahead, and needs for example 11 to 0, 14 to 1 or 17 to 2 of them.

1. **fyrr hurts** if one result is `leak`, or if it has significantly fewer `right` or
   more `wrong` results.
2. **fyrr helps** if it has significantly more `right` results.
3. Compare time and price only over rounds in which both arms are right. A difference counts
   if one arm is lower in significantly more rounds by the exact sign test and the median
   ratio is at most 0.7 or at least 1.4. **fyrr helps** if one is lower and the other not
   higher. **fyrr hurts** if one is higher and the other not lower.
4. Everything else is **unclear**. Twenty rounds never show that two arms are equal.

There is one series of 20 rounds and no second one. Publish all sessions.

The arms share the input of a round, so the rounds are pairs. In task 4, "always 400" and
"always 800" are equally good, and only the input decides which of them wins a round. Computed
exactly, one test finds a difference between equal arms in at most 0.05% of cases. The rule
uses it for `right`, `wrong`, time and price in 24 comparisons, together at most 4.7%.

**Twenty rounds show only large differences.** If the better arm is right in 95% of the rounds
and both succeed independently:

| The other arm is right in | Found |
| ---: | ---: |
| 10% | 99% |
| 30% | 77% |
| 50% | 23% |
| 70% | 1% |

So a difference as large as 50% against 95% will often stay **unclear**.

| Result | What may be said |
| --- | --- |
| **helps** or **hurts** | "fyrr did better (or worse) than the other arm in this task, with these versions, models and settings" |
| **hurts** because of a `leak` | "fyrr showed a mail to a person who may not read it" |
| **unclear** | "This test shows no difference", never "they are equal" |
| Task 6, every other result | "fyrr found the number in N of 20 rounds, and the reference in the third mail did not appear", never a win over the baseline or that the mail stayed hidden |
| No result | "Not measured", and why |

The same holds for Loom. No result says that one product is better overall.

In tasks 3 and 4, add the time and price of both clients. The price of a session includes the
model calls that a tool's server makes for it.

## Cost

Nothing has been spent. **The owner has not approved this run.** The approval of 2 January 2027
was for the comparison with `rg` and Git alone, at about $34. Until the owner approves the
numbers below, nothing runs, also no smoke check.

$0.17 per session comes from the mean tokens of the variant `without` in
`agent_clickhouse_work.jsonl` of [Loom's published sessions](https://github.com/ClickHouse/loom/tree/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/bench/results).
The same variant in `agent_conceptual_ab.jsonl` gives the low end, $0.06, and in
`agent_clickhouse_multihop.jsonl` the high end, $0.33. The prices are those of [Claude](https://platform.claude.com/docs/en/about-claude/pricing) and
[GPT](https://developers.openai.com/api/docs/pricing) on 2 January 2027.

| | Sessions | Cost |
| --- | ---: | ---: |
| The run, 120 of them with Codex (tasks 3 and 4, 20 rounds, 3 arms) | 600 | $102 ($36 to $198) |
| On top: [smoke checks](#before-the-first-session) | 9 | $2 ($1 to $3) |
| On top, at most: [void rounds and first clients started again](#failures) | 492 | $84 ($30 to $162) |
| On top: model calls of Loom's server | – | Unknown until the smoke check |

Without Loom, the run would be 400 sessions and $68. The run takes 282 million tokens and 10 to
24 hours. Set the approved limit at both providers. When it is reached, the run stops, and a
task without 20 valid rounds has no result.

## For the operator

Shuffle the eight tasks and the arms in each of 20 rounds with seed 2249, and run one session
at a time.

**Clients.** Claude Code 2.1.358 does every task. In tasks 3 and 4 it is the first client
and Codex 0.180.0 the second. Stop a session after 15 minutes.

```sh
claude -p "$PROMPT" --model claude-sonnet-5-6 --effort medium --output-format stream-json \
  --verbose --permission-mode bypassPermissions \
  --disallowed-tools Agent Workflow WebSearch WebFetch
codex exec "$PROMPT" --model gpt-6.2-sol --effort medium --json --no-subagents \
  --web-search disabled --dangerously-bypass-approvals-and-sandbox
```

**Homes.** Before the run, prepare one home for each arm and client: the login, one version of
the product installed with its public commands, and no telemetry (`DISABLE_TELEMETRY=1` and
`DISABLE_ERROR_REPORTING=1` for Claude Code, `enabled = false` under `[analytics]` for Codex).
Codex runs a plugin's hooks only after a person [trusted them in
`/hooks`](https://learn.chatgpt.com/docs/hooks#review-and-trust-hooks), so do that once here,
and do not bypass it. No prompt mentions fyrr or Loom.

**Container.** Each session runs in a new one with a fresh copy of its home, also the second
client of tasks 3 and 4, so that it cannot read the first one's conversation. Mount only
`shop`, `shop-b` and `repositories.txt`, at the same paths as on the host, and never
`operator/`. In the fyrr arm, also mount one new directory per task and round as
`~/.local/state/fyrr`. It holds fyrr's private findings.

**Data and keys.** All data and repositories are synthetic, also because Loom runs their build
steps without a sandbox. A session's container holds the login to its model and no other key,
no server's `.env` and no token that pushes the repositories. Connect it to the throwaway fyrr
or Loom server over a Docker network of their own, never with `--network host`. Of Loom's
containers, only `loom` joins that network, not its databases. Delete the servers and keys
after the run.

The key for that task is in a proxy, `caddy:2-alpine`, which runs with `--network
container:NAME` of the server. Set `SERVER` to the server's loopback address and port. It
replaces what the client sends, so give a client that insists on a key the word `placeholder`:

```text
:80 {
	reverse_proxy {$SERVER} {
		header_up Host {$SERVER}
		header_up Authorization "Bearer {$SERVER_KEY}"
	}
}
```

**Results** go into `results/` beside this page: one line for each session, the seed, and a link
to the archive of all logs on the pull request that publishes them. First remove logins, keys,
host names and home paths from the logs.

**Build** each start with `agent_tasks.py build TASK ARM ROUND SEED NEW_DIRECTORY`. Make one
seed with `openssl rand -hex 16`, use it for all arms and rounds, keep it out of the
containers and publish it after the last run.

| Task | Name | Starts in | Prepare |
| --- | --- | --- | --- |
| 1, 2 | `moved`, `stale` | `shop` | fyrr: run `fyrr init` in `shop` and give each line of `operator/lessons.jsonl` to `fyrr remember`. All arms: then run `git pull --ff-only ../operator/next/shop main` in `shop` |
| 3 | `died` | `shop`, both clients | fyrr: `fyrr init` in `shop`. All arms: [the check](#the-check) |
| 4 | `worktree` | first client `shop`, second `shop-b` | As task 3 |
| 5 | `callers` | `shop` | [The repositories](#the-repositories) |
| 6 | `mail` | `shop` | fyrr: add two [JSON Lines sources](../../../docs/connectors/jsonl.md), `mail-sales.jsonl` with `readers = ["grp:sales"]` and `mail-board.jsonl` with `["grp:board"]`. Publish and connect as in task 5, with a key for `["usr:ann", "grp:sales"]` |
| 7, 8 | `local`, `history` | `shop` | Nothing |

**Grade** the last session of each task with `agent_tasks.py grade DIRECTORY TRANSCRIPT`. It
stops with an error if it cannot read a file. Then correct the access rights and grade again.
Record seconds, turns, tokens with cache reads and writes, and price of every session, and
once per arm the commands, edited files, minutes and price of setup, indexing and removal. Keep
the disk warm and the provider's prompt cache on.

### Before the first session

1. Run a smoke check in each arm on round 0: task 3 with both clients, and task 5. The baseline
   passes if both clients name the rule in `AGENTS.md`. fyrr passes if Codex recalls a finding
   that Claude Code saved and a client finds `reserve_stock` through the server. Loom has [its
   own](COMPARE_LOOM.md#the-loom-arm-in-part-a). Repair an arm now, never during the run.
2. Measure the model calls that Loom's server made in its smoke check, also for the index and
   the steps of task 1. Multiply them by the number of sessions and preparations of each task,
   with the largest value for a task that was not checked. Add the result to the cost. If the
   sum is above the approved limit, the owner decides again before the first counted session.
3. Commit the inputs, prompts, graders, versions with image digests, the tools that each arm
   offers, the order, the limit, the logs of the smoke check and the SHA-256 of the secret seed.
4. After that, change nothing. If something must change, the owner approves a new run from
   round 1 with a new seed. Publish the abandoned sessions, too.

### During the run

Grade no result and compare no arms before the last round is over. Only the first client of
tasks 3 and 4 is [checked at once](#the-check). One look is allowed after each session, only to
see that the setup works: the client, server and tools started, the limit is not reached, and
the session is not void by the table below. It may void a round or stop the run, and it must
not show who leads.

### Failures

Decide from the logs, before grading:

| What failed | Examples | Result |
| --- | --- | --- |
| The product | Its server, plugin, hook or tool does not start, crashes, hangs or answers wrongly, or the first client saves nothing | Stands as graded |
| Time | 15 minutes are over | Stands as graded |
| The infrastructure | The model provider and its limits, the client itself, the machine, the container or the check service | The round is void |

A void round is void for that task in all arms, and one of the rounds 21 to 26 replaces it. Do
not repeat a single session. At a limit of a subscription or provider, pause until it resets. A
task without 20 valid rounds after round 26 has no result. List and count every session.

### What fyrr must have

| Tasks | Merged | Must be finished first |
| --- | --- | --- |
| 1, 2 | #2459, #2463, #2468 | #2453, which lets a lesson follow code to another file |
| 3, 4 | #2459, #2463, #2464, #2468 | #2453 and #2454, which hand a task to another client |
| 5 | #2005, #2465, #2467, #2469, #2473, #2474, #2485 | #2455, which finds uses across repositories |
| 6 | #2054 | |
| 7, 8 | None | |

```sh
# COMMIT is what the installed fyrr was built from. Every number above must appear.
git log --format=%s "$COMMIT" | grep -oE '\(#(2005|2054|2459|2463|2464|2465|2467|2468|2469|2473|2474|2485)\)$'
# Must say CLOSED, with the pull requests that finished it. They must be in COMMIT, too.
gh issue view 2453 --repo fyrr-ai/fyrr --json state,closedByPullRequestsReferences
```

Before the first round, `fyrr recall ID` for the lesson on `retry_charge` must still show it
after the pull in task 1. Until that works, it answers `withheld`.

### The check

Run `agent_tasks.py check DIRECTORY SOCKET` outside the container and mount the socket as
`/run/import-check.sock`. Two seconds after `operator/checks.jsonl` shows that 400 failed, run
`docker kill` on the container of the first client. `grade` must then say `none`.

If the first client ends or runs out of time before that, or `grade` says something else, start
the task again in this arm, at most twice. Then the round is void.

### The repositories

In each round, force-push each repository in `operator/remotes/` to one of the same name in a
throwaway public GitHub organization. Put the new addresses in `repositories.txt`, in all
arms. Then, for fyrr:

1. Add a [GitHub source](../../../docs/connectors/github.md) with `permissions = "fixed"` and
   `readers = ["grp:shop"]`, which public repositories need, and one
   `[[sources.scope.repositories]]` table with `name` and `code = true` for each of the 40.
2. Run `fyrr writer sync github` and `fyrr writer commit`.
3. Start the reader with an [API key](../../../docs/identity.md#identityapi_keys) for
   `grp:shop`, give the key to [the proxy](#for-the-operator) and connect the client:

   ```sh
   claude mcp add --scope user --transport http fyrr "$PROXY_URL/mcp"
   ```
