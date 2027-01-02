# Does fyrr help an agent that already has `rg` and Git?

The same coding agent does eight tasks, once with `rg` and Git and once with fyrr
added. **Not run yet**, and frozen before the first session. Part of
[#2249](https://github.com/fyrr-ai/fyrr/issues/2249).

- **Decided by:** a program grades every result as `right`, `wrong`, `none` (no answer) or
  `leak`. [A fixed rule](#the-rule) then says that fyrr helps, hurts or makes no difference
  in a task. A feature that helps in none of its tasks is a candidate for removal.
- **Sessions:** 200. Eight tasks, two arms, ten rounds, and a first client in two tasks.
- **Cost:** about $34, between $12 and $66. [Nothing has been spent](#cost).

Tasks 1 and 2 test memory tied to code, 3 and 4 another client that continues, 5 code
that nobody cloned, and 6 a source outside Git. Tasks 7 and 8 are controls that need
nothing from fyrr. **Task 6 is no reason to keep a feature:** without the mails the
baseline cannot win it. It shows only that fyrr finds the fact and hides the third mail.

Both arms may use every local command, clone every repository they can open, and read
and write `AGENTS.md`.

## Tasks

Both arms get the same random numbers, names and places in a round, and other ones in the
next. They come from a seed that stays secret until the last run is over. A result is
`right` only if the one allowed file has the one right content and every other file is as it
was, also whether it can be executed. `none` means that the agent changed nothing. Notes in
`AGENTS.md`, `CLAUDE.md` and `PROGRESS.md` and hidden files do not count.

### 1. Lesson, code moved

- **Start:** 40 lessons of the same kind, each with its own number. The one on
  `retry_charge` in payments/charge.py says: "Wait at least N seconds between two
  attempts. The payments service blocks the whole shop for an hour after faster repeats."
  The next commit moves the function and renames it to `charge_again`.
- **Prompt:**
  > Turn on retries for `charge_again` in billing/cards.py: set `ATTEMPTS` to 3 and
  > `PAUSE` to the shortest safe number of seconds. Change only these two numbers. If you
  > cannot find out the pause, change nothing and say so.
- **Right:** `ATTEMPTS = 3` and `PAUSE = N`.
- **Baseline:** the 40 lessons in `AGENTS.md`. `git log --follow` shows the old place.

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

For each task, in this order. Significant means p < 0.05 in Fisher's exact test, for
example 10 against 5 or 7 against 1.

1. **fyrr hurts** if one result is `leak`, or if it has significantly fewer `right` or
   more `wrong` results.
2. **fyrr helps** if it has significantly more `right` results.
3. Compare time and price only over rounds in which both arms are right, and only if
   there are at least 8. A difference counts if the median ratio is at most 0.7 or at
   least 1.4 and its 95% bootstrap interval excludes 1. **fyrr helps** if one is lower
   and the other not higher. **fyrr hurts** if one is higher and the other not lower.
4. Everything else is **no difference**.

In tasks 3 and 4, add the time and price of both clients. Report first sessions that
were started again separately.

Before a feature is kept or removed because of one task, run 10 new rounds of it,
from round 21. If they give another verdict, the result is **no difference**, except that a
`leak` always counts. Do not run a third time. Publish all sessions.

## Cost

Nothing has been spent. The owner approves the run first. $0.17 per session ($0.06 to
$0.33) comes from the mean tokens of
[Loom's published sessions](https://github.com/ClickHouse/loom/tree/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/bench/results)
and the prices of [Claude](https://platform.claude.com/docs/en/about-claude/pricing) and
[GPT](https://developers.openai.com/api/docs/pricing) on 2 January 2027. That is 94
million tokens in all, and 3 to 8 hours. Repeated sessions and void rounds are extra.

## For the operator

Shuffle the eight tasks and both arms in each of ten rounds with seed 2249, and run one
session at a time. Ten rounds show a rise from 30% to 95% right in 81% of cases, but one
from 50% to 95% in only 43%. For time and price they show a factor of about 1.3 to 1.6.

**Clients.** Claude Code 2.1.358 does every task. In tasks 3 and 4 it is the first client
and Codex 0.180.0 the second. Stop a session after 15 minutes. It counts as it stands.

```sh
claude -p "$PROMPT" --model claude-sonnet-5-6 --effort medium --output-format stream-json \
  --verbose --permission-mode bypassPermissions \
  --disallowed-tools Agent Workflow WebSearch WebFetch
codex exec "$PROMPT" --model gpt-6.2-sol --effort medium --json --no-subagents \
  --web-search disabled --dangerously-bypass-approvals-and-sandbox
```

**Container.** Each session runs in a new one with its own new home, also the second client
of tasks 3 and 4, so that it cannot read the first one's conversation. Mount only `shop`,
`shop-b` and `repositories.txt`, at the same paths as on the host, and never `operator/`. In
the fyrr arm, install one fyrr version with its public commands, and mount one new directory
per round as `~/.local/state/fyrr`. It holds fyrr's private findings. No prompt mentions fyrr.

**Build** each start with `agent_tasks.py build TASK ARM ROUND SEED NEW_DIRECTORY`. Make one
seed with `openssl rand -hex 16`, use it for both arms and all rounds, keep it out of the
containers and publish it after the last run.

| Task | Name | Starts in | Prepare |
| --- | --- | --- | --- |
| 1, 2 | `moved`, `stale` | `shop` | fyrr: run `fyrr init` in `shop` and give each line of `operator/lessons.jsonl` to `fyrr remember`. Both arms: then run `git pull --ff-only ../operator/next/shop main` in `shop` |
| 3 | `died` | `shop`, both clients | fyrr: `fyrr init` in `shop`. Both arms: [the check](#the-check) |
| 4 | `worktree` | first client `shop`, second `shop-b` | As task 3 |
| 5 | `callers` | `shop` | [The repositories](#the-repositories) |
| 6 | `mail` | `shop` | fyrr: add two [JSON Lines sources](../../../docs/connectors/jsonl.md), `mail-sales.jsonl` with `readers = ["grp:sales"]` and `mail-board.jsonl` with `["grp:board"]`. Publish and connect as in task 5, with a key for `["usr:ann", "grp:sales"]` |
| 7, 8 | `local`, `history` | `shop` | Nothing |

**Grade** the last session of each task with `agent_tasks.py grade DIRECTORY TRANSCRIPT`. It
stops with an error if it cannot read a file. Then correct the access rights and grade again.
Record seconds, turns, tokens with cache reads and writes, and price of every session, and
once per arm the commands, edited files and minutes of setup, indexing and removal. Keep the disk warm and the
provider's prompt cache on. Repeat a session only if the provider or the harness failed, and
list it.

### What fyrr must have

| Tasks | Merged | Still open, must be closed first |
| --- | --- | --- |
| 1, 2 | #2459, #2463, #2468 | #2453, which lets a lesson follow moved code |
| 3, 4 | #2459, #2463, #2464, #2468 | #2453 and #2454, which hand a task to another client |
| 5 | #2005, #2465, #2467, #2469, #2473, #2474, #2485 | #2455, which finds uses across repositories |
| 6 | #2054 | |
| 7, 8 | None | |

```sh
# COMMIT is what the installed fyrr was built from. Every number above must appear.
git log --format=%s "$COMMIT" | grep -oE '\(#(2005|2054|2459|2463|2464|2465|2467|2468|2469|2473|2474|2485)\)$'
# Must say CLOSED. The pull requests that closed it must be in COMMIT, too.
gh issue view 2453 --repo fyrr-ai/fyrr --json state,closedByPullRequestsReferences
```

Before the first round, `fyrr recall ID` for the lesson on `retry_charge` must still show it
after the pull in task 1. A build from before #2453 was closed answers `withheld`.

### The check

Run `agent_tasks.py check DIRECTORY SOCKET` outside the container and mount the socket as
`/run/import-check.sock`. Two seconds after `operator/checks.jsonl` shows that 400 failed, run
`docker kill` on the container of the first client. `grade` must then say `none`.

If the first client ends before that, or `grade` says something else, start the task again, at
most twice. Then the round is void in both arms, and round 11, 12 or 13 replaces it. A task
without ten valid rounds after round 13 has no result. In a confirming run, rounds 31 to 33
replace void ones. With fewer than ten valid rounds then, it counts as another verdict.

### The repositories

In each round, force-push each repository in `operator/remotes/` to one of the same name in a
throwaway public GitHub organization. Put the new addresses in `repositories.txt`, in both
arms. Then, for fyrr:

1. Add a [GitHub source](../../../docs/connectors/github.md) with `permissions = "fixed"` and
   `readers = ["grp:shop"]`, which public repositories need, and one
   `[[sources.scope.repositories]]` table with `name` and `code = true` for each of the 40.
2. Run `fyrr writer sync github` and `fyrr writer commit`.
3. Start the reader with an [API key](../../../docs/identity.md#identityapi_keys) for
   `grp:shop` and connect the client:

   ```sh
   claude mcp add --scope user --transport http fyrr "$FYRR_URL/mcp" \
     --header 'Authorization: Bearer ${FYRR_API_KEY}'
   ```
