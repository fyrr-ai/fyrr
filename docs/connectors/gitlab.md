# GitLab connector

> **In short**
>
> - **Reads** the titles and descriptions of open and closed issues and merge requests in
>   one project or [a group and its subgroups](#a-whole-group-needs-v030) (needs v0.3.0).
> - **Can also read** [comments and replies](#issues-and-merge-requests) and
>   [repository files](#repository-files-needs-v030) (needs v0.3.0).
> - **Leaves out** internal and confidential issues and notes, system activity, attachments and diffs.
> - **Needs** a token with `read_api` and the Reporter role or higher.
> - **Rights with `sync`** come from [the members of a private project](#synchronized-access).

## Setup

1. Create a [project access
   token](https://docs.gitlab.com/user/project/settings/project_access_tokens/) with the
   scope `read_api` and the role Reporter or higher. Put it into `FYRR_GITLAB_TOKEN` in
   the writer's environment.
2. Copy the numeric ID of the project.
3. For `sync`, set the [encryption key](access.md#set-it-up).
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "platform"
type = "gitlab"
permissions = "sync"                 # or "fixed" with readers = ["grp:platform"]

[sources.intervals]                  # only with sync
permissions = "15m"
members = "15m"

[sources.settings]
token = { env = "FYRR_GITLAB_TOKEN" }
api_endpoint = "https://gitlab.com"  # default, or your own GitLab

[sources.scope]
project_id = 42
```

`api_endpoint` is the HTTPS address of GitLab, without a path or a trailing slash. A proxy in
front of it must keep GitLab's
[pagination headers](https://docs.gitlab.com/api/rest/#pagination).

## A whole group (needs v0.3.0)

To follow new projects automatically, replace `project_id = 42` under `[sources.scope]`
with `group_id = 9`, using your group's numeric ID. Set only one of these fields.

Use a [group access token](https://docs.gitlab.com/user/group/settings/group_access_tokens/)
with `read_api` and the Reporter role or higher. On GitLab.com, group access tokens require
a Premium or Ultimate subscription. You can also use a personal access token with
`read_api` from an account that has at least the Reporter role in the group.
Prefer a group token when available. If a personal token's owner loses access to a public
group's private projects, GitLab returns a valid shorter list and fyrr removes those
projects from the index.

fyrr reads projects in the group and all its subgroups. It excludes projects that other
groups only share with yours. With `sync`, each project has its own readers. fyrr skips
public, internal and other [unsupported projects](#synchronized-access) and continues with
the rest. The Python SDK reports their count in `GitLab.skipped_projects` for the last scan.
With `fixed`, fyrr still reads issues when merge requests are disabled, and vice versa.

Filter on `project` with the full path, for example `group/subgroup/repo`. When a project
moves out or is deleted, fyrr removes its documents after two complete scans miss it and
the writer commits the change. A failed or incomplete list cannot remove documents.

Two complete, successful empty project lists confirm that all projects are gone.

If one project returns `403`, `404` or `500`, its documents stay in the index.
Other projects still sync if the run stays within its time and request limits.
With `sync`, a permissions read revokes access to that project's documents
on `403` or `404`. After a `500`, existing readers keep
access only to the same published revision, unless a removal is pending. New readers wait
for a successful permissions read. If one reader replaces another, neither
may have access until then. Changed documents stay hidden until GitLab
confirms their readers. A member sync that encounters a `500` keeps the last
complete account list.

If you run another group permissions sync before committing, the writer
keeps pending removals ready to commit. New readers wait until the new
read confirms their access, even if a commit runs during that read.

After a successful permissions sync, the next commit applies the removals
the writer found.

One `--timeout` covers both the wait for a commit or maintenance job and
the GitLab permissions read. If the wait leaves too little time to finish,
the sync can time out while waiting or during the read. A removal in GitLab
may then take effect later if the writer hasn't read it yet.
After a timeout, wait for the other job to finish and any remaining lease to expire.
Then retry the failed permissions sync and commit the result.

To change from `fixed` to `sync`, [purge the source and add it under a new
ID](../blocked-sources.md). Changing modes in place can change every revision
even if the text stays the same. The published fixed list applies until the
writer commits a complete permissions read that ends the list. If another
permissions read fails before that commit, the entire group can stay hidden
until the next successful permissions read and commit.

A [restored copy](../backup.md#backup-and-copy) waits for a complete listing
and a complete permissions read. If you configured a members interval, it
also waits for a complete account list. Check
[`unread_parts`](../cli.md#sync-sources), restore access or retry, then sync and commit.

## Repository files (needs v0.3.0)

To find deployment instructions and other project documentation, add `prose = true`
under `[sources.scope]` alongside `project_id` or `group_id`. This reads Markdown,
`.rst`, `.txt`, `.text` and files such as `README`, `LICENSE` and `CHANGELOG`.
Set `code = true` to read source files such as `.py`, `.rs`, `.ts` and `.yaml`.
Both options are off by default.

fyrr follows each project's default branch. To follow the same named branch in
every project, add `branch = "release"`. An empty repository contributes only
issues and merge requests.

- With `group_id`, fyrr skips a project's files when the complete branch list
  confirms the named branch is missing. It still reads the other projects.
- With `project_id`, a missing branch fails the scan. Check the name or remove
  the setting to use the default branch.

### Documents

Search for `acme framework agreement` to find `docs/acme-framework-agreement.md`
even if those words appear nowhere in the file. The path starts the first section.
If a Markdown title or first line already gives the file name, fyrr adds only
the missing directory. If the path would exceed `writer.document_max_bytes`,
fyrr keeps the file text without it.

Each file is one `gitlab-file` document. Its title is the path and its link opens
the file on the branch. Markdown splits at headings outside code fences. Other
files have one section. Empty files, symbolic links and submodules are skipped.

The first content sync after upgrading to v0.3.0 republishes each repository
file once without `--full`. With `permissions = "sync"`, run the content sync
before the permissions sync, then commit. Readers need a permissions check
for the new revision before they can see the file.

Each scan lists the files at one commit per project, even after a force push.
fyrr skips downloads for unchanged files it has indexed. If a file changes to
only whitespace or a byte order mark, fyrr removes its old text after a complete
scan. It retries invalid UTF-8 and oversized files on each content scan.
A rename adds the new path. Two complete scans must miss the old path before
fyrr removes it.

## Issues and merge requests

Each issue and each merge request is one document with its title and description. The ID is
`gitlab:project:<project-id>:issue:<id>` or `gitlab:project:<project-id>:merge-request:<id>`.

| Field | Value |
| --- | --- |
| `source_type` | `gitlab-issue` or `gitlab-merge-request` |
| `project` | The project ID for `project_id`, or the full path for `group_id` (needs v0.3.0) |
| `status` | The state of the issue or merge request |
| `updated_at` | When GitLab last updated the issue or merge request |

**[Search filters](../mcp-tools.md#shared-connector-attributes-needs-v030) (needs v0.3.0).** Use the opener's username in `authors` (display name if the username is missing).
Use `project_name` for the display name when the scan reads project details,
or the full path for a single project. In a group, use `project_id`
for its numeric ID. Changing the display name keeps the same path and revision.
Moving the project to another path changes its links as before.

**Comments and replies (needs v0.3.0).** To search for decisions in discussions,
add `comments = true` under `[sources.scope]` for a project or group. It is off by
default. Follow the link beside the author's name and date to open the comment
in GitLab. A comment without an author shows `unknown`.
The same readers see the description and the comments, including replies on merge
request diffs. fyrr skips internal, confidential and system notes, even if the token
can read them.

With comments on, each content sync checks the [discussions](https://docs.gitlab.com/api/discussions/)
again, even when `updated_at` stays the same. Additions, edits and deletions appear
after the next successful content sync and commit. With `sync`, a change to the
indexed comments also requires a fresh permissions check before anyone can read
the new version.

An issue that becomes confidential is removed with the next successful sync and commit.

## Limits

A source can have up to 100,000 documents. A page lists up to 100 entries.
fyrr reads discussions in GitLab order, with replies under each opening comment.
It stops before the first whole comment that would put the document over
`writer.document_max_bytes`.

A repository tree can have up to 100,000 entries, including directories.
Files must be UTF-8 and fit `writer.document_max_bytes`. The 16 MiB download limit
applies to each file and each page of discussions.

A scan can make up to 10,000 API requests. With comments off, this covers about
4,970 projects if each needs one page of issues and one page of merge requests.
Extra pages, project details, branch checks, file downloads and retries reduce
that number.

With `comments = true`, a source can cover about 9,900 commented issues and
merge requests if each has one page of discussions and you skip repository files.
Each content or access scan adds one request per page of up to 100 discussions
unless GitLab reports zero user comments. Reconciliation makes no discussion
requests.

For large sources with `permissions = "sync"`, allow enough time for two
access scans per permissions or members run. Increase `--timeout` on
`fyrr writer sync` if needed. A longer timeout cannot raise the request limit.
If you exceed it, turn off comments or split a group into smaller sources.

If downloads push a scan over the limit, the run fails but keeps the files already
indexed. Subsequent runs skip those downloads and can finish the initial import.
If listing alone exceeds the limit, split the source into smaller groups.

## Synchronized access

With `sync`, the same project members read issues, merge requests and files. The project must be
private, and its issues, merge requests and repository must be open to all its members or to
members only. A disabled [repository](https://docs.gitlab.com/api/projects/) rules out
the whole project. A reader gets a file only while its indexed revision matches
the blob on the branch.

A member reads the documents when all of this is true:

- Their role is Reporter, Developer, Maintainer or Owner, also when they inherit it from a
  group.
- Their account is active and not locked.
- Their membership has not expired.

By default, [connect](access.md#connect-accounts-to-people) each member's account
to a person. The account is `usr:gitlab:<host>:<user-id>`, so user 42 on GitLab.com
is `usr:gitlab:gitlab.com:42`. On self-managed GitLab you can also
[match by company e-mail](#match-by-company-e-mail-needs-v030).

Know these limits before you rely on it:

- Use it only when the role in the project decides who reads what. Extra rules, such as single
  sign-on or allowed networks, are not copied.
- An issue that changes while a run reads the project has no readers until the next run.
  So on a busy project, check that a run finishes well within your interval.
- A membership that expires between two runs ends with the next one.

`fixed` works for any project. Its readers then also get merge requests from forks.

### Match by company e-mail (needs v0.3.0)

With `permissions = "sync"` on **self-managed GitLab**, you can link members
automatically by their company e-mail address.

**Before enabling this, require e-mail confirmation and check existing accounts.**
In **Admin > Settings > General**, expand **New user account restrictions**
and set [Email confirmation settings](https://docs.gitlab.com/administration/settings/sign_up_restrictions/#confirm-user-email)
to **Hard**. With the default **Off**, GitLab sets `confirmed_at` at sign-up
without checking that the person owns the address. Switching to **Hard** leaves
those accounts marked as confirmed. Verify their addresses before you proceed.

Use an instance administrator's personal access token with `read_api`. If
[Admin Mode](https://docs.gitlab.com/administration/settings/sign_in_restrictions/#admin-mode)
is enabled, the token needs both `read_api` and `admin_mode`. With `read_api`
alone, GitLab omits `email` and `confirmed_at`, so nobody links automatically.

Set `corporate_domains = ["example.com"]` under `[sources.settings]`.
List only domains you control, in lowercase. List subdomains separately.

The default is `corporate_domains = []`, even when you set
`identity.directory.verified_domains`. It makes no extra requests.
On **GitLab.com**, or with a non-administrator token, keep using explicit links.
Project and group tokens cannot read the confirmation data.

When enabled, each members sync makes one [Users API](https://docs.gitlab.com/api/users/)
request per distinct eligible reader in this source. Only the primary `email`
with a valid `confirmed_at` counts. A public profile address (`public_email`)
never counts. An explicit link takes precedence.

With a directory, the address must match exactly one person, who must be active.
If two accounts in this source share the address, neither gets an automatic link.
After changing the setting, restart a running writer. The next successful
members sync and commit apply the setting and any GitLab address changes.
