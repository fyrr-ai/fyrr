# GitLab connector

> **In short**
>
> - **Reads** the titles and descriptions of the issues and merge requests of one project, open
>   and closed.
> - **Leaves out** confidential and internal issues, comments, attachments, diffs and code.
> - **Needs** a project access token with `read_api`.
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

## Documents

Each issue and each merge request is one document with its title and description. The ID is
`gitlab:project:<project-id>:issue:<id>` or `gitlab:project:<project-id>:merge-request:<id>`.

| Field | Value |
| --- | --- |
| `source_type` | `gitlab-issue` or `gitlab-merge-request` |
| `project` | The project ID |
| `status` | The state of the issue or merge request |
| `updated_at` | When it last changed |

An issue that becomes confidential is removed with the next successful sync and commit.

## Limits

A source can have up to 100,000 issues and merge requests together. One request reads 100 of
them.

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
