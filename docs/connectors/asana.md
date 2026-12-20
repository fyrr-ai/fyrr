# Asana connector

One source reads [tasks in one Asana project](https://developers.asana.com/reference/gettasksforproject),
including completed tasks and tasks shared with other projects. It checks
each task's direct project memberships. Subtasks appear only if they also
belong to this project. Comments and attachments are outside the scan.

## Setup

Create a [personal access token](https://developers.asana.com/docs/personal-access-token)
for an account that can read the project's tasks. Set `FYRR_ASANA_TOKEN`
in the writer's environment. Copy the project's numeric GID into
`project_gid` as a quoted string. See [shared configuration](README.md#shared-configuration)
for installation and sync intervals.

```toml
[[sources]]
id = "asana-ops"
type = "asana"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
token = { env = "FYRR_ASANA_TOKEN" }

[sources.scope]
project_gid = "1200123456789012"
```

The default `settings.api_endpoint` is `https://app.asana.com`. Any
replacement origin receives the bearer tokens. Use HTTPS. Plain HTTP is
allowed only on loopback for tests.

**Every fixed reader can read every indexed task.** Asana membership
changes do not update these grants. Update the readers when access changes,
then run a content sync and commit. Check for quarantined tasks that may
retain their previous grants.

## Documents and deletions

Each `asana-task` document has a stable root ID `asana:task:<gid>`. Its text
contains the task name (or `Task <gid>` for an unnamed task) and plain-text
notes. Metadata includes the permalink, selected project GID, completion
status and modification time.

Each sync scans up to 100 tasks per [page](https://developers.asana.com/docs/pagination).
A missing page marker, repeated offset or task outside the project fails
the scan. Two complete scans must agree on the task IDs before a missing
task can be removed. Previously indexed tasks can remain readable until
a successful sync confirms their absence.

## Synchronized access

Keep the primary token and project. Set `permissions = "sync"`, remove
`readers` and configure [identity and intervals](README.md#shared-configuration).
Add up to 64 profiles, each with a unique, stable ID and that reader's own
personal access token. Use a separate environment variable for every
account. If two variables hold the same token, permissions and members
runs fail and previously published rights can remain in effect.

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_ASANA_ALICE" }
```

For the example above, map `usr:profile:asana-ops:alice` to Alice. The
operator owns this binding. The connector checks what the token can read.
It does not verify who owns the token. Never assign a service account's
token to someone who may see only part of its project.

Each permissions or members run scans the project twice with the primary
token and twice per profile. A reader gets a task only when its text and
metadata match the primary and indexed revision. A denied or partial
profile scan excludes the reader from the entire project for that pass.
Only readers with a matching task appear in the member snapshot. An empty
profile list grants nobody access. If the primary read fails or the two
grant sets differ, the run fails and previous grants can remain published.
After changing a binding, sync members and permissions and commit.
