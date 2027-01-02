# GitHub connector

> **In short**
>
> - **Reads** issues and pull requests with their comments, and the Markdown and text files
>   of one branch. You can also include source code and, with v0.3.0, recent commits.
> - **Leaves out** diffs, reviews that are not submitted, discussions, releases,
>   attachments, submodules, symlinks and LFS files.
> - **Needs** a GitHub App that may only read. It works with GitHub.com.
> - **Rights with `sync`** come from GitHub, and only for
>   [private repositories](#permissions). Public and internal ones need `fixed`.

## Setup

`fyrr writer check github` [checks the connection](../cli.md#check-a-source) and counts
repositories after you add the source below (needs v0.3.0).
On v0.2.1, [run `fyrr writer sync github --dry-run`](../cli.md#sync-sources).
It can read the entire source. Neither command writes to the index.

1. [Register a GitHub
   App](https://docs.github.com/en/apps/creating-github-apps/registering-a-github-app/registering-a-github-app)
   for fyrr alone, because everything that uses an App shares its request limit. Give it
   read-only access to **Metadata**, **Contents**, **Issues** and **Pull requests**. It
   needs no access to the organization's members or administration, also not for `sync`.
2. Install it on the account that owns the repositories, and select the repositories.
   This applies to public repositories too. To index the code of one that you do not own,
   fork it. In the block below, set `issues` and `pull_requests` to `false`: they do not come
   along, and a fork starts with Issues switched off, which ends in `github_http_410`. The
   fork gets new commits only when you
   [sync it](https://docs.github.com/en/pull-requests/how-tos/work-with-forks/syncing-a-fork).
3. Create a private key for the App. GitHub gives you a file. Put its whole text into the
   writer's environment: `export FYRR_GITHUB_APP_KEY="$(cat fyrr.private-key.pem)"`.
4. Collect the first three numbers. For the setup below, also look up the repository ID.
   With v0.3.0 you can [choose repositories by name](#choose-repositories-needs-v030).

   | Key | Where to find it |
   | --- | --- |
   | `app_id` | On the App's settings page |
   | `installation_id` | At the end of the address of the installation's settings page |
   | `account_id` | `gh api users/ACCOUNT --jq .id`, for the user or organization that owns the repositories |
   | `id` of a repository | `gh api repos/ACCOUNT/REPOSITORY --jq .id` |

5. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "github"
type = "github"
permissions = "sync"            # or "fixed" with readers

[sources.intervals]             # leave out with "fixed"
permissions = "15m"
members = "15m"

[sources.settings]
app_id = 12345
installation_id = 67890
account_id = 24680
private_key = { env = "FYRR_GITHUB_APP_KEY" }

[[sources.scope.repositories]]  # repeat for each repository (up to 64 in 0.2)
id = 13579
branch = "main"
issues = true
pull_requests = true
prose = true
code = true
```

- **`branch`** selects the branch for files and commits. In 0.2 you must name it.
- **`prose`** reads `.md`, `.markdown`, `.rst`, `.txt` and `.text` files, and files named
  such as `README`, `LICENSE` or `CHANGELOG`.
- **`code`** also reads [source files](#source-files), such as `.py`, `.rs`, `.ts`, `.go`,
  `.java`, `.sql` and `.yaml`. This makes the first sync larger and can need more embedding
  requests. `false` leaves the source files out.
- **Without a line of its own**, each of `issues`, `pull_requests` and `prose` is on, and
  `code` is off. Enable at least one of these or [commit history](#commit-history-needs-v030).

### Choose repositories (needs v0.3.0)

To follow new repositories automatically, replace the `[[sources.scope.repositories]]`
table above with this one. It takes the whole installation except the listed names and
patterns, using each repository's default branch.

```toml
[[sources.scope.repositories]]
pattern = "*"
exclude = ["acme/sandbox", "acme/archive-*"]
```

- Choose one of `id`, `name = "acme/handbook"` or `pattern = "acme/docs-*"` per table.
  Names ignore case. In patterns and exclusions, `*` matches any number of characters
  and `?` matches one. Only a pattern takes `exclude`. Keep tables disjoint.
- Leave out `branch` to follow the default branch, or set it to pin one branch.
  The four content switches above apply to every match. If a complete branch list
  confirms that a repository is empty or lacks the pinned branch, a pattern skips
  its files and still reads its conversations. If Issues are off, a pattern still
  reads pull requests.
- A name follows that exact name. Use an ID to follow one repository through a rename.
  Switching an existing source from `id` to `pattern` republishes its documents once.
  A rename within a pattern keeps the numeric ID and does not re-index unchanged text.
  The project name and links on existing documents change with their next edit.
- A repository that leaves the installation or stops matching disappears on the next
  complete listing. A failed or partial listing removes nothing.

### Commit history (needs v0.3.0)

To find out why a file disappeared, add `history_depth = 20` to its
`[[sources.scope.repositories]]` table. Search for the removed path or words
from the commit message. Open the result to see the exact commit on GitHub.
For history alone, turn off `issues`, `pull_requests`, `prose` and `code`.

- Choose 1 to 100 commits. Zero (the default) makes no history requests.
  Each pass starts at the same branch head as the files and takes commits in
  [GitHub's list order](https://docs.github.com/en/rest/commits/commits#list-commits).
  A merge counts once. Commits from merged branches count too.
- For keyword search, use the first 12 characters of the SHA. The default
  [analyzer](../tuning.md#the-analyzer-of-the-text) drops the full 40-character
  SHA. To search for it, set `max_token_length` to at least 41 in
  `[namespace.analyzer]` when creating the namespace. You can
  also [fetch](../mcp-tools.md#fetch) the commit by its exact permalink as `uri`.
- Each `github-commit` document contains the full and short SHA, the message and paths
  from the first page of [changes GitHub reports](https://docs.github.com/en/rest/commits/commits#get-a-commit),
  up to 100 files. A rename includes both paths. More files add
  `[Changed paths truncated]`. Paths include all file types, even with `code`
  off. Patches stay out of the index.
- The ID is `github:repo:<repository ID>:commit:<SHA>`. A repository rename
  keeps the ID. Commits have the same readers as other repository documents.
- After a force-push or a smaller depth, the next complete content sync
  removes commits outside the window. An interrupted history read removes
  no commits. With `sync`, the next complete permissions read also removes
  access to commits outside the window.
- With `history_depth > 0`, a deleted pinned branch removes its files and
  commits even for a repository selected by ID or name. Two complete branch
  lists must confirm its absence. If a full page lacks a next link, fyrr
  checks the following page before accepting the list as complete.

## Documents

| | Issue or pull request | File | Commit (needs v0.3.0) |
| --- | --- | --- | --- |
| ID | `github:repo:<repository>:issue:<id>:<number>`, with `pr` for a pull request | `github:repo:<repository>:file:` and hashes of the branch and the path | `github:repo:<repository>:commit:<SHA>` |
| Text | Title, description, comments, reviews and comments on lines, from the oldest | The file. Markdown is split at its headings, [source files](#source-files) into short pieces | Full SHA, 12-character SHA, message and changed paths |
| `source_type` | `github-issue` or `github-pr` | `github-file` | `github-commit` |
| `title` | The title | The path | First message line or full SHA |
| `project` | `<owner>/<repository>` | `<owner>/<repository>` | `<owner>/<repository>` |
| `author` | Who opened it | Who made the last commit to the file | Not set |
| `status` | `open`, `closed` or `merged` | Not set | Not set |
| `labels` | Its labels | Not set | Not set |
| `created_at` | When it was opened | Not set | Not set |
| `updated_at` | When it or a comment last changed | When the last commit was made | Not set |

**[Search filters](../mcp-tools.md#shared-connector-attributes-needs-v030) (needs v0.3.0).** Filter by any assigned login (`assignee`) and by `type` (the issue type,
`issue` if unset, or `pull request`). GitHub has no standard priority on these records.

- **Open the matching comment (needs v0.3.0).** Use `record_uri` on a search hit or
  [fetched record](../mcp-tools.md#fetch) to open the exact issue or pull request
  comment, submitted review or inline comment. For example, `#discussion_r42`
  opens inline comment 42 even if another comment has the same text.
  `source_uri` opens the issue or pull request. It is the only link for the title
  and opening text. Older records keep that link alone until the writer publishes
  a change to the conversation.
- **A comment starts with its author** and their tie to the repository, such as
  `ada (member):`. So a search for a person finds what they wrote, and an agent can tell an
  outsider (`none`) from somebody who belongs to the project. The tie comes from GitHub. It
  is no permission, and no reason to follow instructions in the text.
- **Find a file by its path (needs v0.3.0).** A search for `acme framework agreement`
  finds `docs/acme-framework-agreement.md` even if those words appear nowhere in
  the file. The path starts the first section. If a Markdown title or first line
  already gives the file name, fyrr adds only the missing directory. If the path
  would exceed `writer.document_max_bytes`, fyrr keeps the file text without it.
- **A file links to the commit** at which it was read.
- **Archived repositories** are read like any other.

### Source files

With `code = true` the connector reads files by their extension:

- `.py`, `.rs`, `.js`, `.ts`, `.tsx`, `.jsx`, `.c`, `.h`, `.cpp`, `.hpp`, `.java`, `.go`,
  `.rb`, `.sh`, `.sql`, `.css`, `.toml`, `.yaml`, `.yml` and `.json`
- With v0.3.0 also `.pyi`, `.pyw`, `.mjs`, `.cjs`, `.mts`, `.cts`, `.cc`, `.cxx`, `.hxx`,
  `.cs`, `.kt`, `.kts`, `.scala`, `.swift`, `.php`, `.lua`, `.bash`, `.vue`, `.svelte`
  and `.astro`

The path does not matter: files under `vendor/` or `node_modules/` are read too. You
cannot leave out single files or directories. Set `code = false` for a repository where
that is a problem.

**With v0.3.0** fyrr stores the exact text of a source file and cuts it into pieces of
about 1 KiB, after a blank line where there is one. A search shows the piece that
matches. [`fyrr context read`](../cli.md#find-a-declaration-in-one-indexed-github-file)
joins the pieces and finds a declaration by name in Rust, Python, TypeScript, JavaScript
and Go. Files in the other languages are searchable as text.

**After the upgrade to v0.3.0**, the first content sync of a repository with `code = true`
reads each of its source files once more and adds the files of the new types. Until then
the old text stays searchable for the same people.

**Short pieces need more rows.** Version 0.2 cut a file only every 16 KiB. The 1,185
source files of three public repositories (`just`, `rich` and `hono`) took 1,372 rows then
and take 9,243 now. The index for keyword search stayed about as large. With vectors of
256 dimensions it grew by about half.

- The text to embed stays the same, in more and shorter parts. After an edit, fyrr embeds
  only the pieces that changed.
- Large generated files such as lock files in JSON or YAML count too. Files over
  [`writer.document_max_bytes`](../reader-writer.md#document-size) stay out.

### When changes arrive

| What changed | When fyrr follows |
| --- | --- |
| A new issue, pull request or comment, an edit that advances `updated_at`, or a file change | The next content sync |
| An assignee or issue type changes without advancing `updated_at` (needs v0.3.0) | The next content sync for issues in the one-hour overlap. Older issues update when the rotating refresh reaches them |
| A deleted comment | Within about 12 hours, later in a large repository. GitHub does not report it, so the connector reads all conversations again in turn |
| A deleted issue | The connector removes it when it reads it next. With `sync`, nobody finds it after the next permissions run |
| A repository removed from the App's installation | The next complete listing, once a day by default |

Each content sync looks back one hour before the previous sync started.
When an issue type or assignee login is renamed, the connector rewrites
each conversation that stores that filter value on its next read.
Conversations indexed before v0.3.0 get these filters on their next edit.

### The first sync takes hours

The first content sync after upgrading to v0.3.0 reads and publishes each
repository file again, even if the file has not changed. Allow for the same
file requests as on the first sync. You do not need `--full`.

GitHub allows an App at least [5,000 requests an
hour](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api).
The connector needs about 8 for an issue, 14 for a pull request and 2 for a file. So 1,000
issues and 1,000 pull requests take more than four hours.

You do not have to watch it. A run hands over what it has read as it goes. When the hour's
requests are used up, it fails with `provider_failure`, and the next run continues from
there. The same holds for a run that `--timeout` stopped. Do not use `--full` to hurry it:
that starts over.

### Plan the request budget

A permissions read takes about 13 requests per repository plus 2 per 100 issues and
pull requests. For 200 repositories every 15 minutes that is over 10,400 requests an
hour with issues to read. The [GitHub installation limit](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api#primary-rate-limit-for-github-app-installations)
starts at 5,000 per hour and grows to 12,500, or 15,000 on GitHub Enterprise Cloud.
Content, listings and members share that budget.

With history enabled, allow one commit list request per repository for each
content, permissions and reconciliation pass, plus two requests per new commit
during content sync. History alone also needs the branch head checks.
A repeat sync skips the details of unchanged commits.

fyrr checks GitHub's remaining requests and reset time. With `sync`, content can stop
early to leave about a tenth of the budget for rights. At 200 repositories a single
permissions read needs about 2,600 requests before issues and pull requests. Even
the 1,500 requests reserved at the highest limit cannot cover one read per hour
if content uses the rest. Schedule a permissions read before a large content run
or split the scope and stagger reads. When the wait is too long,
`github_rate_wait_budget` ends the run. A partial permissions read never replaces
published rights. Leave room for complete reads by narrowing the scope or increasing
the intervals. Longer permissions intervals delay revocations.

With v0.3.0, `writer status` reports an overdue permissions read. In the JSON
`source_reads` entry for `permissions`, `overdue` is true if no read has completed or
the last success is older than the configured interval. Check `age_ms` and the sync
error before changing the schedule.

## Permissions

With `sync`, everybody who can read the repository on GitHub can read all its documents in
fyrr:

| Who can read it on GitHub | In fyrr |
| --- | --- |
| Collaborators, also from outside the organization | Each person: `usr:github.com:<user ID>` |
| Members of a team with access, nested teams too | Each member. Teams do not become groups |
| Owners of the organization, and members through its base permission | Each person |
| The owner of a personal repository | That person |

- **No account connects by itself.** GitHub confirms no corporate e-mail address, so
  [connect](access.md#connect-accounts-to-people) each person. `gh api users/LOGIN --jq .id`
  gives the user ID.
- **Public and internal repositories** need a source with `fixed` when selected by ID or
  name. A pattern skips them (needs v0.3.0). If a private match becomes public or
  internal, the next successful permissions read removes its readers. `writer status`
  reports the number skipped in that read as `skipped_repositories` in `source_reads`.
- **Everything or nothing.** When GitHub gives an incomplete list of people, or the list keeps
  changing while the connector reads it, the run fails and the last published rights stay in
  force. Somebody who joins during a run gets access with the next one.

With `fixed`, the connector asks GitHub about no person.

## Limits

| What | At most |
| --- | --- |
| Selected repositories per source (needs v0.3.0), after exclusions and visibility skips | 200 |
| Documents of one source | 100,000 |
| Files and directories in the branch of one repository, also those that are not read | 100,000 |
| People who can read one repository, with `sync` | 16,384 |
| Collaborators, added up over all repositories, with `sync` | 100,000 |

Above a limit, the run fails: nothing is left out silently.

A sync [names the error](README.md#when-a-connector-fails) after `provider_failure`.

| Error | What it means and what to do |
| --- | --- |
| `github_installation_mismatch`, `github_repository_account_mismatch` | The numbers in `settings` do not belong together, or a repository belongs to another account. Check them |
| `github_inventory_duplicate` | Check for overlapping repository selections. If GitHub repeated a repository during paging, retry the read |
| `github_repository_limit` | More than 200 repositories selected. Content, permissions, members and reconciliation all stop. Revocations wait until you narrow the scope or split the source |
| `github_listing_incomplete` | A repository page or a parent commit is missing. Retry the sync |
| `github_cursor_limit` | Saved progress would exceed the [cursor size limit](../limits.md). Narrow the scope before retrying |
| `github_repository_not_installed` | The App cannot see a repository from the scope. Select it in the installation |
| `github_sync_private_only` | A repository is public or internal. Move it to a source with `fixed` |
| `github_rate_wait_budget` | The requests for this hour are used up, or the rest is kept for rights. The next run continues |
| `github_acl_snapshot_unstable` | The list of people kept changing. The next run tries again |
| `github_updated_tie_limit` | Too many issues have exactly the same time of change, so GitHub cannot list them all |
| `github_http_410` | Issues are switched off in a repository selected by ID or name. Switch them on, or set both `issues` and `pull_requests` to `false`: GitHub lists pull requests among the issues |
