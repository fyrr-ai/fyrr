# Loom and fyrr on Loom's own use cases

[Loom v1.5.0][loom] (`ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d`) next to fyrr and to `rg` with
Git. **Not run yet.** Part of [#2249](https://github.com/fyrr-ai/fyrr/issues/2249).

- **Loom documents 35 use cases.** fyrr has or plans 5, has 17 partly and lacks 11. Two are
  out of its scope on purpose.
- **18 are compared.** In the other 17, Loom is ahead without a test in 13, three repeat
  other rows and one is no task.
- **Part A, frozen:** Loom is a third arm in the eight agent tasks of the
  [first comparison](COMPARE_GIT.md). They were chosen to test fyrr, before this list existed,
  and cover 6 rows.
- **Part B:** nine checks by a program, without an agent or a language model, cover 14 rows.
  [Five of them](#the-first-five-checks) have their inputs and graders, four do not yet.
- **Cost:** part A is 200 of 600 sessions, about $34 of [$102](COMPARE_GIT.md#cost), and Loom's
  own model calls. Part B calls no paid model, so it costs $0 and time on one machine.

## Use cases

Rows 1 to 36 are Loom's [index][index] in its order and words. Rows 37 and 38 appear only in
its [README][readme], whose other entries repeat a row. [14][14], [23][23] and [35][35] compare
products or prices and are not use cases. **In fyrr** follows fyrr's documentation, or names
the open issue that adds the feature.

A row that no task of part A decides gets a check in part B if all of this is true:

1. fyrr has or plans at least a part of it. Otherwise **Loom is ahead**, by its documentation.
2. A program can tell a right answer from a wrong one.
3. Every arm can get the same input.
4. No other row already checks the same.

Where fyrr has a feature **partly**, the check covers only that part, and Loom is ahead in the
rest. Rows 17 and 21 are in both parts, because part A leaves out renames and only shows that
access control is available.

| # | Use case | In fyrr | Compared |
| ---: | --- | --- | --- |
| 1 | [Memory across sessions and tools for coding agents and other AI agents][1] | #2453 | [A3](COMPARE_GIT.md#3-first-client-died) |
| 2 | [Add persistent memory to an agent application][2] | Partly, no SDK for memory | B find |
| 3 | [Share memory with namespace grants and separately scoped credentials][3] | Partly, sources but no agent memory | B access |
| 4 | [Set retention rules and verify an agent-memory erasure][4] | Partly, no receipt | B erase |
| 5 | [Prove what an agent was served, and that a user's data was erased][5] | Partly, writes are not logged and edits to the log go unseen | B served |
| 6 | [Internal docs search linked to code][6] | Partly, no link to code | B find |
| 7 | [Turn sources and agent lessons into reusable knowledge][7] | No | No: Loom is ahead |
| 8 | [Give an analytics agent metric names and the tables behind them][8] | No | No: Loom is ahead |
| 9 | [Share, review and version agent skills across a team][9] | No | No: Loom is ahead |
| 10 | [Reuse procedures and review their outcomes][10] | No | No: Loom is ahead |
| 11 | [Remember past incidents and runbooks for an on-call agent][11] | Partly, finds cases in sources, saves none for others | B find |
| 12 | [Move shared agent memory as Markdown][12] | No | No: Loom is ahead |
| 13 | [A code index and code intelligence for coding agents][13] | #2455, uses by name and not by compiler | [A5](COMPARE_GIT.md#5-callers-in-other-repositories) |
| 15 | [Answer repository questions from a bot without a local checkout][15] | #2455 | B code |
| 16 | [What the code index gives per language (C++, Python, TypeScript, Go, Rust, Java, C#, PHP, Kotlin, Swift, Scala)][16] | Partly, on purpose | B code |
| 17 | [Detecting stale memories after code changes][17] | Partly, #2453 without renames | [A1](COMPARE_GIT.md#1-lesson-code-moved), [A2](COMPARE_GIT.md#2-lesson-out-of-date), B lesson |
| 18 | [Recording engineering decisions for coding agents][18] | Partly, finds them in sources, records none | B find |
| 19 | [Tribal knowledge for a new engineer and their coding agent][19] | Partly, callers with #2455 | No: the same as 6, 13, 17 and 18 |
| 20 | [Linked requirements, hypotheses, experiments and decisions, and what rests on an assumption a test refuted][20] | No | No: Loom is ahead |
| 21 | [Several people and their agents, each with a token][21] | Yes, for sources | [A6](COMPARE_GIT.md#6-agreement-in-a-mail), B access |
| 22 | [A local memory server with no Docker][22] | #2453 | B local |
| 24 | [Is this test flaky or did my change break it?][24] | No | No: Loom is ahead |
| 25 | [Self-hosted context for coding agents that passes a security review][25] | Partly, as 5, and no legal hold | No: the same as 4, 5 and 21, the rest is a person's judgement |
| 26 | [Software-factory memory and handoffs between implementation and review agents][26] | Partly, #2453 and #2454 for one person | [A3](COMPARE_GIT.md#3-first-client-died) |
| 27 | [See and coordinate parallel coding agents on one repository][27] | Out of scope | No: Loom is ahead |
| 28 | [Hand work to another agent through a durable task inbox (experimental API)][28] | Out of scope | No: Loom is ahead |
| 29 | [Memory, recall, audit and erasure for autonomous agents][29] | Partly, as 2, 4 and 5 | No: the same as 2, 4 and 5 |
| 30 | [Inspect agent runs, memory provenance, request latency and model costs][30] | No | No: Loom is ahead |
| 31 | [Agent session and run history linked to pull requests][31] | No | No: Loom is ahead |
| 32 | [Past review comments and conventions for a code review agent][32] | Partly, no list of conventions | B reviews |
| 33 | [Self-hosted agent memory on ClickHouse, with Docker or Kubernetes][33] | Partly, sources on object storage, memory with #2453 | No: a choice of database, not a task |
| 34 | [Coding agent memory and a code index with no outbound network][34] | Partly, code only from GitHub | B offline |
| 36 | [Memory for several coding agents on one codebase][36] | Partly, #2453 for one person | [A4](COMPARE_GIT.md#4-other-worktree) |
| 37 | [Rules in `AGENTS.md` and `CLAUDE.md`][37] | No | No: Loom is ahead |
| 38 | [Team vocabulary (ontology)][38] | No | No: Loom is ahead |

## Part B: program checks

| Check | Input | Right |
| --- | --- | --- |
| **find** | 200 short facts, documents, incidents and decisions, written over the API. 40 questions from a new process after a restart, half of them without a word of four or more letters from the answer | The one right record is among the first five |
| **access** | Two people with a key each, and 10 records for each. Then one loses the access | Each finds their own records, one that both may read and no other. Ann then finds only the shared one, after the delay that the product documents |
| **erase** | One of 100 records is erased | Search, read, history and the files on disk no longer hold its text, and the files no longer hold its ID, also after a restart |
| **served** | 20 reads by two people | The product's log names exactly the records that each was given |
| **code** | One small public repository for each of the 11 languages in row 16. Five functions in each, asked over the API without a checkout | The exact file and line of the definition and of each call |
| **lesson** | Five lessons each on a function that then stays, moves, moves with a new name, is edited or is deleted | The first three come back and name the function's place now. The last two come back with a warning or not at all |
| **local** | A clean machine without Docker, and only the documented commands. Loom runs as Loom Lite | A fact is saved, survives a restart, and nothing is left after the removal |
| **reviews** | 10 merged pull requests with 30 review comments | All comments on one file, asked for by its path |
| **offline** | 10 questions each of **find** and **code**, after everything is indexed and the network is cut. Loom is ahead in indexing code without a network | The same answers as before |

- **Baseline:** a short script with `rg`, Git, `gh` and file permissions for each check. Where it
  has no way to do it, its result is `none`, and that is no win for the others.
- **Setup:** each product as it documents it, with a local embedding model. For Loom and Loom
  Lite, set `LOOM_LLM_PROVIDER=none` and `LOOM_ADOPTION_TELEMETRY_ENABLED=false` before the first
  start. All data is synthetic, except the public repositories of **code**. Keys follow the
  same rules as in part A.
- **Result:** N of M right for each arm and check, from two runs on empty servers. Publish both.
  There is no total, and it says nothing about what an agent does with the answers.
- **Freeze:** the pull request that brings the inputs, graders and baseline scripts freezes them
  before any session of part A. Each grader must refuse an empty and a wrong answer. A check
  that is dropped or changed there stays in this table with the reason.

### The first five checks

[`program_checks.py`](program_checks.py) holds the inputs, graders and arms of **find**,
**access**, **erase**, **code** and **lesson**. It prints N of M and every question:

```sh
python3 examples/software-factory/parity/program_checks.py base lesson /tmp/lesson
```

The arm is `base`, `fyrr` or `loom`, and the directory must not exist yet. `base access` needs
Docker, and `code` clones from GitHub. fyrr needs:

- Python from `cd connectors && uv sync --locked`, then `connectors/.venv/bin/python`.
- `FYRR_BINARY`, the path of a full binary.
- `EMBEDDING`, a file with the `[embedding]` table for **find**. Without it, fyrr searches by
  keywords only.

Loom needs `LOOM_URL`, `LOOM_ORG` and four tokens: `LOOM_KEY` to write, `LOOM_ANN`, `LOOM_BEN`
and `LOOM_ADMIN`, an admin of the organization. **erase** also needs `LOOM_DATA`, a copy of its
volumes, and `CLICKHOUSE` if `clickhouse` is not on the path. The arm stops and says what the
operator does next.

**No call of the Loom arm has been tried.** They follow the [reference][operations] of the
commit above, and a script compared every field with it. Each call must run once on a real Loom
before this page is frozen.

Trial runs on 2 January 2027 tested the arms. They are not the result of the comparison. fyrr
is `main` at `3578ac94d` with local storage. Only **erase** ran on `d1fcbd488`, three commits
earlier, and its files were read again with the check as it is now:

| Check | `rg` and Git | fyrr | What fyrr lost |
| --- | ---: | ---: | --- |
| **find** | 21 of 40 | 21 of 40 | 19 questions without a word of the answer. It ran without an embedding model, which the run needs |
| **access** | 20 of 20 | 20 of 20 | |
| **erase** | 10 of 10 | 6 of 8 | The ID of the erased record [stays on disk](#what-fyrr-loses) |
| **code** | 106 of 110 | 50 of 110 | [See below](#what-fyrr-loses) |
| **lesson** | 25 of 25 | 15 of 25 | [See below](#what-fyrr-loses) |

Silence wins nothing. **erase** counts a place only if the same look found all 100 records
there before. **lesson** counts a lesson only if it came back before the change. **access**
counts nothing unless both people find the shared record in each look. An error ends the run.

What the checks fix beyond the table above:

- **find:** each of the 20 questions without a common word of four or more letters has a second
  record on its subject that does not answer it. The other 160 records differ only in service,
  setting and kind. `rg` counts the question's words in each record and returns the best five.
- **access:** every record that comes back counts, not only the one asked for. In fyrr, a change
  of the documents' `readers` takes the access. In Loom, it is the grant on a namespace.
- **erase:** the places are search, read, history, disk and the ID on disk, each after the
  documented delay and after a restart. The ID counts on its own, because it can name a person.
  fyrr serves no earlier version, so it has no history to read and 8 places.
  Its `purge_window` is 61 minutes, because the shortest is just over an hour. For Loom, set
  `LOOM_ERASURE_COMPACTION_INTERVAL_HOURS=1`, its shortest. Each record there has its own
  `user_id`, because the erasure of a [session][session] keeps stored memories.
- **erase, disk:** each store is read with its own means: every object of Git, also the
  unreachable ones, every Lance file with `pylance` (through `uv`), and every file of
  ClickHouse with `clickhouse compressor`. Any other compressed file ends the run.
- **code:** a definition and the calls count as one answer each, so 110 for 55 functions. In the
  order of the SHA-256 of their names, these are the first five functions of each repository
  outside its tests with one definition, 3 to 12 mentions in its language and a call. One
  definition makes them easy for `rg`. The check asks if a product can do it without a checkout.
  Constructors, overrides, names without a parameter list and uses in Markdown are left out.
  An agent read each line in [`code.tsv`](code.tsv), and none comes from a product. A
  declaration or call over several lines may be reported at any of them up to the name.
- **code, calls:** `rg` and fyrr return lines of text, so the same regular expression tells
  calls from comments for both. Loom names calls itself. The `candidate_sites` that it could not
  bind count too, except events. An arm may not search a file's text on its own. The answer also
  records `code.coverage`, which names the tier of each language: `compiler`, `fast` or
  `text_search_only`.
- **lesson:** two of the five functions that stay get a new line elsewhere in their file. A
  warning about a function that stays or moves is wrong. For an edited or deleted function, only
  a warning or a proven `withheld` counts. Loom gets the lessons in the code namespace of the
  repository, where it also follows a new name.

#### What fyrr loses

- **The ID of a deleted document stays on disk.** Its text is gone from every file. The version
  that maintenance writes after the purge window still has a marker row with the ID, and so has
  an index. [A page on DuckDB](../../../docs/duckdb.md) names the row, but the [section on
  deletes](../../../docs/operations.md#what-a-delete-leaves-and-until-when) speaks only of the
  text. To repeat it, run `fyrr erase`, which takes 62 minutes.
- **A lesson is withheld when its function moves to another file**, with or without a new name.
  That loses all ten that move. #2453 covers the move. The owner dropped the rename. To repeat
  it, run `fyrr lesson`, or `fyrr remember` with `shop/pay.py:charge` in `evidence_refs`, move
  `charge` to another file and run `fyrr recall`. The arm cites the function. If it cites the
  whole file, two of the five functions that stay are lost too.
- **Definitions in seven languages:** `fyrr context read` answers `unsupported_language` for
  C++, Java, C#, PHP, Kotlin, Swift and Scala. That is 35 of the 37 lost definitions.
- **One long signature hides a whole file.** The other two are in `serializer.py` of
  `itsdangerous`. If one Python function has more than 768 bytes between `def` and its first
  statement, comments included, every name in the file answers `incomplete`. To repeat it,
  index a file with a comment of 800 characters below a `def`. With 700 it works.
- **The identifier search shows one line for each record.** A second call in the same function
  is missing, and so is a call below a comment or an import with the name. This costs 21 of 55
  answers about calls. Two more hold calls of other functions with the same name.

## The Loom arm in part A

[What may be said](COMPARE_GIT.md#the-rule) and everything in
[For the operator](COMPARE_GIT.md#for-the-operator) apply. Loom starts from the state that
`agent_tasks.py build` makes for the arm `fyrr`, and gets a new server with empty volumes for
each task and round.

- **Server:** the Docker installation, with `LOOM_VERSION=1.5.0`, `LOOM_CONNECT=none` and
  `LOOM_ADOPTION_TELEMETRY_ENABLED=false` set before the installer first runs. Keep its local
  embedding model (`local`).
- **Model:** the installer selects a fake one. Set `LOOM_LLM_PROVIDER=anthropic`,
  `LOOM_LLM_MODEL=claude-sonnet-5-6` and the [settings for each job][jobs], because some jobs
  otherwise ask for other models. Set `LOOM_MEMORY_CONFLICT_RESOLVER_ENABLED=false`: it needs an
  OpenAI model, and no task has a conflict. Loom has no price for this model, so compute the cost
  from its tokens.
- **Plugins:** both at 1.2.858, added with `plugin marketplace add PATH` from a checkout of
  the commit above. The installer would take the newest ones. Turn on
  [conversation recording][connect]. The plugins expect `http://localhost:7777`. Give them
  the address of [the proxy](COMPARE_GIT.md#for-the-operator), without its `Authorization` line in
  the tasks without a login, because Loom must not get an empty header: `LOOM_BASE_URL` for Claude Code,
  the [entry in `config.toml`][codex] for Codex, and `~/.loom/config.json` for the hooks of both.
- **Code:** the Docker installation refuses to add a repository from a client. List them in
  [`LOOM_CODE_REPOS_JSON`][repos], and run `loom code init` and then `loom code backfill
  --embed` for each. `shop` has no remote: mount it read-only into the server as its
  `git_remote`, name it `test/shop`, and set that as `code_repo` in `~/.loom/config.json` of
  the client.
- **Tasks 1 and 2:** index `shop` first. Then send each line of `operator/lessons.jsonl` to
  `/v1/memory.set` in the code namespace of `shop`, because Loom has no command that reads the
  file. Wait until the lesson on `retry_charge` is linked and `fresh`. Pull, run the backfill
  again, and wait until that lesson reads `changed` in task 2. In task 1 the same lesson must
  name billing/cards.py: as `moved`, or as `fresh` if Loom updated its path by itself. Each
  wait can take two minutes.
- **Tasks 3, 4, 7 and 8:** index `shop`.
- **Task 5:** index the 40 repositories. A search takes 8 of them, or a
  [repository group][groups] of at most 16, so make three groups, each with `stockroom`.
- **Task 6:** turn on sign-in with `LOOM_AUTH_REQUIRED=true` and
  `LOOM_IDENTITY_PROVIDER=trust-network`. Store the sales mails and the board mail as documents in
  two namespaces. The token in the proxy is a viewer of the first only.

Its [smoke check](COMPARE_GIT.md#before-the-first-session) passes if `/v1/health` names no fake
model and no job without a key, the `loom-status` skill reports running hooks in both clients,
Codex finds a lesson that Claude Code saved, and `code.callers` with a group finds a call in
another repository. Also run the steps of task 1 once without a session: the lesson must
follow to billing/cards.py.

[jobs]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/getting-started/models-and-keys.md#keep-every-llm-job-on-your-chosen-provider
[connect]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/getting-started/connect-a-coding-agent.md
[codex]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/features/integrations/codex.md#the-server
[repos]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/operations/code-index-operations.md#configure-the-entry
[groups]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/features/code-index/repository-groups.md
[operations]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/reference/operations.md
[session]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/features/memory/retention-and-erasure.md#one-session
[loom]: https://github.com/ClickHouse/loom/tree/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d
[readme]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/README.md#what-loom-is-for
[index]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/index.md
[1]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/agent-memory.md
[2]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/getting-started/first-agent.md
[3]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/features/namespaces-and-sharing.md#membership-and-grants
[4]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/features/memory/retention-and-erasure.md
[5]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/audit-and-erasure.md
[6]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/document-search.md
[7]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/knowledge-factory.md
[8]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/analytics-agents.md
[9]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/team-skills.md
[10]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/features/memory/procedures-and-learnings.md
[11]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/incident-memory.md
[12]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/features/integrations/okf.md#test-agent-memory-portability
[13]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/code-intelligence.md
[14]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/guides/best-code-index-for-coding-agents.md
[15]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/guides/repository-questions.md
[16]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/code-intelligence-by-language.md
[17]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/memory-linked-to-code.md
[18]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/decisions.md
[19]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/onboarding.md
[20]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/development-knowledge.md
[21]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/team-namespaces.md
[22]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/loom-lite.md
[23]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/coding-agent-cost.md
[24]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/flaky-tests-and-regressions.md
[25]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/security-review-for-regulated-teams.md
[26]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/multi-agent.md
[27]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/parallel-coding-agents.md
[28]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/features/tasks-and-decisions.md#task-inbox
[29]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/autonomous-agents.md
[30]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/runs-and-pr-history.md#observe-an-ai-agent-run
[31]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/runs-and-pr-history.md
[32]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/code-review-agents.md
[33]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/self-hosted-clickhouse.md
[34]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/use-cases/air-gapped.md
[35]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/guides/compare-coding-agent-memory.md
[36]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/guides/best-memory-for-multiple-agents.md
[37]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/features/memory/repo-instructions.md
[38]: https://github.com/ClickHouse/loom/blob/ddbf5ea07c52112a881a91b9ba1dbaa56be15b6d/docs/features/team-vocabulary.md
