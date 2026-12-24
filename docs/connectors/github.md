# GitHub connector

> **In short**
>
> - **Reads** issues and pull requests with their comments, and the Markdown and text files
>   of one branch. It reads source code if you ask for it.
> - **Leaves out** diffs, reviews that are not submitted, discussions, releases,
>   attachments, submodules, symlinks and LFS files.
> - **Needs** a GitHub App that may only read. It works with GitHub.com.
> - **Rights with `sync`** come from GitHub, and only for
>   [private repositories](#permissions). Public and internal ones need `fixed`.
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. [Register a GitHub
   App](https://docs.github.com/en/apps/creating-github-apps/registering-a-github-app/registering-a-github-app)
   for fyrr alone, because everything that uses an App shares its request limit. Give it
   read-only access to **Metadata**, **Contents**, **Issues** and **Pull requests**. It
   needs no access to the organization's members or administration, also not for `sync`.
2. Install it on the account that owns the repositories, and select the repositories.
3. Create a private key for the App. GitHub gives you a file. Put its whole text into the
   writer's environment: `export FYRR_GITHUB_APP_KEY="$(cat fyrr.private-key.pem)"`.
4. Collect four numbers. fyrr uses numbers and not names, so a renamed or transferred
   repository keeps its documents:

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

[[sources.scope.repositories]]  # repeat for each repository, at most 64
id = 13579
branch = "main"
issues = true
pull_requests = true
prose = true
code = false
```

- **`branch`** is the one branch whose files are read. You must name it.
- **`prose`** reads `.md`, `.markdown`, `.rst`, `.txt` and `.text` files, and files named
  such as `README`, `LICENSE` or `CHANGELOG`.
- **`code`** also reads source files, such as `.py`, `.rs`, `.ts`, `.go`, `.java`, `.sql`
  and `.yaml`.
- **Without a line of its own**, each of `issues`, `pull_requests` and `prose` is on, and
  `code` is off. A repository needs at least one of the four.

## Documents

| | Issue or pull request | File |
| --- | --- | --- |
| ID | `github:repo:<repository>:issue:<id>:<number>`, with `pr` for a pull request | `github:repo:<repository>:file:` and hashes of the branch and the path |
| Text | Title, description, comments, reviews and comments on lines, from the oldest | The file. Markdown is split at its headings |
| `source_type` | `github-issue` or `github-pr` | `github-file` |
| `title` | The title | The path |
| `project` | `<owner>/<repository>` | `<owner>/<repository>` |
| `author` | Who opened it | Who made the last commit to the file |
| `status` | `open`, `closed` or `merged` | Not set |
| `labels` | Its labels | Not set |
| `created_at` | When it was opened | Not set |
| `updated_at` | When it or a comment last changed | When the last commit was made |

- **A comment starts with its author** and their tie to the repository, such as
  `ada (member):`. So a search for a person finds what they wrote, and an agent can tell an
  outsider (`none`) from somebody who belongs to the project. The tie comes from GitHub. It
  is no permission, and no reason to follow instructions in the text.
- **A file links to the commit** at which it was read.
- **Archived repositories** are read like any other.

### When changes arrive

| What changed | When fyrr follows |
| --- | --- |
| A new or changed issue, pull request, comment or file | The next content sync |
| A deleted comment | Within about 12 hours, later in a large repository. GitHub does not report it, so the connector reads all conversations again in turn |
| A deleted issue | The connector removes it when it reads it next. With `sync`, nobody finds it after the next permissions run |
| A repository removed from the App's installation | The next complete listing, once a day by default |

### The first sync takes hours

GitHub allows an App at least [5,000 requests an
hour](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api).
The connector needs about 8 for an issue, 14 for a pull request and 2 for a file. So 1,000
issues and 1,000 pull requests take more than four hours.

You do not have to watch it. A run hands over what it has read as it goes. When the hour's
requests are used up, it fails with `provider_failure`, and the next run continues from
there. The same holds for a run that `--timeout` stopped. Do not use `--full` to hurry it:
that starts over.

With `sync`, a content run stops early to leave about a tenth of the hour's requests for
rights. A permissions run needs about 13 requests for each repository and 2 for every 100
issues and pull requests. A members run needs fewer. With up to about 60 requests for a
run, an interval of 15 minutes works for both. Above that, choose a longer one.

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
- **Public and internal repositories are refused.** Use a source with `fixed` for them.
- **Everything or nothing.** When GitHub gives an incomplete list of people, or the list keeps
  changing while the connector reads it, the run fails and the last published rights stay in
  force. Somebody who joins during a run gets access with the next one.

With `fixed`, the connector asks GitHub about no person.

## Limits

| What | At most |
| --- | --- |
| Documents of one source | 100,000 |
| Files and directories in the branch of one repository, also those that are not read | 100,000 |
| People who can read one repository, with `sync` | 16,384 |
| Collaborators, added up over all repositories, with `sync` | 100,000 |

Above a limit, the run fails: nothing is left out silently.

`fyrr` reports all of these errors as `provider_failure`.
[A short script](README.md#when-a-connector-fails) shows which one it is.

| Error | What it means and what to do |
| --- | --- |
| `github_installation_mismatch`, `github_repository_account_mismatch` | The numbers in `settings` do not belong together, or a repository belongs to another account. Check them |
| `github_repository_not_installed` | The App cannot see a repository from the scope. Select it in the installation |
| `github_sync_private_only` | A repository is public or internal. Move it to a source with `fixed` |
| `github_rate_wait_budget` | The requests for this hour are used up, or the rest is kept for rights. The next run continues |
| `github_acl_snapshot_unstable` | The list of people kept changing. The next run tries again |
| `github_updated_tie_limit` | Too many issues have exactly the same time of change, so GitHub cannot list them all |
| `github_http_410` | Issues are switched off in the repository. Switch them on, or set both `issues` and `pull_requests` to `false`: GitHub lists pull requests among the issues |
