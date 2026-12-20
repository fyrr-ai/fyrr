# Linear connector

The connector reads unarchived issues from the teams listed in
`scope.team_ids`. List each sub-team separately. Comments, attachments and
project documents are outside this scope.

## Setup

1. Create a [personal API key](https://linear.app/docs/api-and-webhooks)
   with **Read** access limited to the selected teams. Set
   `FYRR_LINEAR_API_KEY` in the writer's environment.
2. Run `{ teams { nodes { id name } } }` with the key against
   [Linear's GraphQL API](https://linear.app/developers/graphql).
   Use the returned `id` values, one to 64 unique lowercase dashed UUIDs.
3. Choose readers who may see **every issue** in these teams. In fixed
   mode, losing team membership in Linear does not revoke a
   reader's access in fyrr. Update the configured readers when access
   changes, sync content and commit. Check for quarantined issues that
   retain the last good revision. Use separate sources for teams with
   different audiences.

## Configuration

See [shared configuration](README.md#shared-configuration) for installing
the `linear` extra. The default `settings.api_endpoint` is
`https://api.linear.app`. A replacement origin receives all configured
keys. Use HTTPS. Plain HTTP is allowed only on loopback for tests.

```toml
[[sources]]
id = "linear-eng"
type = "linear"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
api_key = { env = "FYRR_LINEAR_API_KEY" }

[sources.scope]
team_ids = ["11111111-1111-4111-8111-111111111111"]
```

## Documents and deletions

Each `linear-issue` document starts with the issue key and title, followed
by its Markdown description. Metadata includes the issue URL, state, update
time and project name when present. The root ID `linear:issue:<uuid>` stays
the same when the issue key changes.

Each content sync scans all selected teams, up to 50 issues per request,
and publishes changes. Two complete scans must agree on the set of issue IDs
before an absent issue can be removed, including one archived or moved out
of scope. A missing team, a team mismatch, an invalid or repeated cursor,
an empty follow-up page or a GraphQL error fails the scan, even with
HTTP 200 and partial data. Previously indexed issues can remain readable
until a successful sync removes them.

## Synchronized access

Keep the primary key and team IDs. Set `permissions = "sync"`, remove
`readers` and configure [identity and intervals](README.md#shared-configuration).
Add up to 64 profiles with unique, stable user IDs. Use a separate
environment variable and a distinct personal API key for each account.

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_key = { env = "FYRR_LINEAR_ALICE" }
```

Verify who owns each key and link `usr:profile:linear-eng:alice` to Alice
in the directory. Assigning a service key to a reader can expose private
issues. After changing a binding, sync members and permissions and commit.

Each permissions or members run checks all selected teams twice with the
primary key and each reader's key. Both passes must agree on the grants.
A reader gets an issue only when its text and metadata match the primary
and indexed revision. A missing personal key or a failed personal read,
even on the last page of one team, excludes that reader from the whole
source for that pass. If a reader lacks access to one team, use separate
sources for teams with different audiences. Only readers with a matching
issue appear in the member snapshot. An empty profile list grants nobody access.

Linear [rate limits](https://linear.app/developers/rate-limiting) apply
across keys owned by the same user. A 429 response without a usable
`Retry-After` fails that account's read. If both passes exclude a reader,
the next successful permissions sync and commit remove their access.

A primary read failure, conflicting grants between passes or duplicate
key values fail the run. Previously published grants can remain in effect.
