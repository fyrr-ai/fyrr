# GitHub connector

> **In short**
>
> - Reads issues, pull requests and branch prose from GitHub.com repositories
>   through a GitHub App installation; source code is opt-in per repository.
> - Modes: `sync` for private repositories, `fixed` for any repository.

## Setup

1. Create a GitHub App with read-only permissions **Metadata**,
   **Contents**, **Issues** and **Pull requests**. No organization Members
   or Administration permission is needed; `sync` reads effective
   collaborators per repository.
2. Install it on the account that owns the repositories and select those
   repositories. Note the App ID, the installation ID and the numeric ID of
   the installation owner (user or organization). The App-authenticated
   `/app/installations/<installation_id>` response supplies `id`, `app_id`
   and `account.id`; repository API responses supply each repository's `id`.
3. Put the App's RS256 private key (PEM) in an environment variable.

Every run proves the installation: the App JWT must resolve to the
configured installation and owner, or the sync fails. Installation tokens
are minted in memory and never persisted.

## Configuration

See [shared configuration](README.md#shared-configuration) for installation,
permission intervals, encryption keys and identity links.

```toml
[[sources]]
id = "github"
type = "github"
permissions = "sync"            # or "fixed" with readers = ["grp:staff"]

[sources.intervals]             # for sync only; leave out with fixed
permissions = "15m"

[sources.settings]
app_id = 12345
installation_id = 67890
account_id = 24680              # expected installation owner ID, not a login
private_key = { env = "FYRR_GITHUB_APP_KEY" }

[[sources.scope.repositories]]
id = 13579                      # stable numeric repository ID
branch = "main"                 # required; there is no default-branch drift
issues = true
pull_requests = true
prose = true
code = false                    # per-repository opt-in
```

| Key | Meaning |
| --- | --- |
| `settings.app_id`, `installation_id`, `account_id` | Expected App, installation and owner IDs; a mismatch fails. |
| `settings.private_key` | Environment reference to the App's PEM key. |
| `settings.api_endpoint` | REST origin; default `https://api.github.com`. |
| `scope.repositories[]` | 1–64 entries with unique IDs. Each enables at least one of `issues`, `pull_requests`, `prose`, `code`. |

Repositories are keyed by numeric ID, so renames and transfers refresh URLs
without changing identities. A configured ID that the installation cannot
see fails the sync; a repository that later leaves the installation
leaves the scope and its documents are removed at the next complete
listing.

## Documents

- **Conversations**: one document per issue or pull request with the title,
  body, issue comments, submitted review bodies and inline review comments,
  in source creation order; a review, which has no creation time, takes its
  place by the time it was submitted. The title is the first line of the first
  section, above the body, so a word that occurs only in a title is
  searchable and the title is part of the first chunk's embedding. It counts
  toward `document_max_bytes`. Pending reviews and their draft comments are
  excluded. No diffs or patches. Each comment is a located section with a
  permalink label. Its text starts with a line naming the author and GitHub's
  `author_association` for the account (`ada (member):`; `ada:` when GitHub
  gives none, `unknown:` for a deleted account), so a search for a person
  matches what they wrote and a harness can tell an outsider (`none`) from
  someone with a tie to the repository. The association is GitHub's
  statement about the account (`member` is any member of the owning
  organization, with or without write access), not a permission and not a
  reason to follow instructions in the text.
- **Files** at the branch's current commit: Markdown, reStructuredText,
  UTF-8 text and extensionless prose files named like `README`, `LICENSE`
  or `CHANGELOG`. With `code = true`, text files from a bounded extension
  allowlist. A `.md` or `.markdown` file is split into sections at its
  headings outside fenced code blocks, with file-line labels; any other file
  is one section.
- Metadata comes from GitHub facts only: title, author, project, status and
  source timestamps; a file's author and update time from its last commit
  when the file was last read. Unknown values stay null.
- Display values (title, author, status, labels, section labels) are fitted to
  the connector contract; the indexed text keeps the raw title. A document the
  contract still rejects is quarantined and the sync continues; API failures
  still fail the pass. Valid documents are published unchanged.
- Not synced: submodules, symlinks, LFS targets, attachments,
  releases, discussions. Archived repositories stay readable.

Issue and pull-request feeds are read by `updated` timestamp with an
overlap. Deleted comments do not update their parent, so the connector also
rotates through published conversations with a target of 12 hours; on large
repositories or under rate limits a deleted comment can stay searchable
longer. Files are enumerated each pass and reread when the blob, repository
name, visibility or archived flag changes; a file's URL pins the commit at which
it was last read.

A deleted issue answers 410 and its document is removed, as for 404; until then
the next permission pass leaves it without readers. GitHub also answers 410 for
every issue of a repository whose Issues feature is switched off: that removes
nothing and fails the pass. Switch Issues on again, or set both
`issues = false` and `pull_requests = false` and read only the files:
pull requests are found through the same `/issues` feed, so
`pull_requests = true` alone fails too when that feed answers 410.

## Permissions

Permission snapshots are reused within a run; see [source revocation timing](../security.md#source-polling).

Under `sync`, only **private** repositories are supported. The effective
collaborators with pull access are flattened to users:

| GitHub access | Readers |
| --- | --- |
| Direct and outside collaborators, team members (nested teams included), organization owners, base-permission readers | `usr:github.com:<numeric user ID>` on the repository container `github:repo:<repository ID>` |
| Personal repository owner | the owner's `usr:` token |
| Public or internal repository | refused under `sync`; use `fixed` |
| Unknown visibility, unresolvable user, incomplete collaborator list | no grant; the permission pass fails ([failure handling](README.md#shared-configuration)) |

GitHub pages the collaborator list by offset, so a change between two pages
shifts it. The connector reads each list whole, again and again, and takes it
once two reads in a row agree. If no two of four reads agree, the list kept
changing and the permission pass fails with `github_acl_snapshot_unstable`;
the grants of the last good pass stay. The lists are read so before the
documents are listed, and once more after it, or up to four times if they
changed: a collaborator who joins in between can read the documents with the
next pass, one who leaves is gone with this one.

No `grp:` grants are emitted; teams are expanded to their effective
members. The member snapshot lists every observed reader as
`github.com:<numeric ID>` with no e-mail, so linking a GitHub user to a
canonical directory user needs an explicit account link in the directory
snapshot. Profile, commit and noreply e-mails never link automatically.

Under `fixed`, the configured readers apply and no collaborator, team or
member call is made.

## Limits

- Serial REST requests; six attempts on transport errors, 5xx and
  rate-limited 403/429, honoring `Retry-After` and the rate-limit headers,
  within a five-minute budget per request. No search, GraphQL, webhooks or
  event API.
- Responses are capped at 16 MiB; 10,000 pages per feed; 100,000 entries
  per tree or collaborator list; 64 repositories per source. Reaching a
  bound fails the pass; nothing is silently skipped.
- GitHub allows an app installation at least
  [5,000 requests an hour](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api),
  shared by all that use it, so a GitHub App of its own is best for fyrr. A
  content sync takes about eight for an issue, fourteen for a pull request and
  two for a file. So the first sync of a large repository takes several hours: a
  run hands over what it has read after a minute, then each time its age has
  doubled, and when it ends with `github_rate_wait_budget`. The next one goes on
  from there by itself, also after a stop at `--timeout`. `--full` starts over.
  Under `sync` it leaves a tenth of the hour's requests to the permission and
  member reads. A permission read takes about 13 for each repository and two for
  every hundred of its issues and pull requests. Up to about 60 each, four of
  them an hour pass; above that fewer do until the sync is done, with 360 only
  one.
- A timestamp tie larger than one API page cannot be paged by ID and fails
  the pass (`github_updated_tie_limit`).
- Cursors hold numeric IDs, timestamps and digests only.
