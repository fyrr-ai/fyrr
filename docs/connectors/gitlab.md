# GitLab connector

> **In short**
>
> - **Reads** the titles and descriptions of open and closed issues and merge requests in
>   one project or [a group and its subgroups](#a-whole-group-needs-v030) (needs v0.3.0).
> - **Leaves out** confidential and internal issues, comments, attachments, diffs and code.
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

## Documents

Each issue and each merge request is one document with its title and description. The ID is
`gitlab:project:<project-id>:issue:<id>` or `gitlab:project:<project-id>:merge-request:<id>`.

| Field | Value |
| --- | --- |
| `source_type` | `gitlab-issue` or `gitlab-merge-request` |
| `project` | The project ID for `project_id`, or the full path for `group_id` (needs v0.3.0) |
| `status` | The state of the issue or merge request |
| `updated_at` | When it last changed |

An issue that becomes confidential is removed with the next successful sync and commit.

## Limits

A source can have up to 100,000 issues and merge requests together. One request reads 100 of
them.

A group scan (needs v0.3.0) can make up to 10,000 API requests. This covers about 4,970
projects if each needs one page of issues and one page of merge requests. Extra pages,
project details and retries reduce that number.

## Synchronized access

With `sync`, the members of the project read its issues and merge requests. The project must be
private, and its issues, merge requests and repository must be open to all its members or to
members only.

A member reads the documents when all of this is true:

- Their role is Reporter, Developer, Maintainer or Owner, also when they inherit it from a
  group.
- Their account is active and not locked.
- Their membership has not expired.

[Connect](access.md#connect-accounts-to-people) each member's account to a person. The
account is `usr:gitlab:<host>:<user-id>`, so user 42 on GitLab.com is
`usr:gitlab:gitlab.com:42`.

Know these limits before you rely on it:

- Use it only when the role in the project decides who reads what. Extra rules, such as single
  sign-on or allowed networks, are not copied.
- An issue that changes while a run reads the project has no readers until the next run.
  So on a busy project, check that a run finishes well within your interval.
- A membership that expires between two runs ends with the next one.

`fixed` works for any project. Its readers then also get merge requests from forks.
