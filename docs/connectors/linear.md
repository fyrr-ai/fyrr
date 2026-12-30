# Linear connector

> **In short**
>
> - **Reads** the issues of the Linear teams you select and their 30 newest comments
>   and replies per issue (comments need v0.3.0).
> - **Leaves out** archived issues and comments, attachments and project documents.
>   With `team_ids = ["*"]`, private teams and restricted sub-teams stay out even with `sync`.
> - **Needs** a personal API key with read access to the teams.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

`fyrr writer check linear-eng` [checks the connection](../cli.md#check-a-source) and counts
teams after you add the source below (needs v0.3.0).
On v0.2.1, [run `fyrr writer sync linear-eng --dry-run`](../cli.md#sync-sources).
With `permissions = "sync"`, add `--kind content` to skip the permission proof
that requires an index. A dry run can read the entire source. Neither command
writes to the index.

1. Create a [personal API key](https://linear.app/docs/api-and-webhooks) with **Read**
   access, limited to the teams. Put it into `FYRR_LINEAR_API_KEY` in the writer's
   environment.
2. Copy the team key from an issue identifier, such as `ENG` from `ENG-7`
   (needs v0.3.0). For a UUID, run `{ teams { nodes { id key } } }` against
   [Linear's GraphQL API](https://linear.app/developers/graphql) with the API key.
3. Add the source, then [try it and publish it](README.md#add-a-source).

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

List 1 to 64 teams, including any sub-teams you want. Mix lowercase dashed UUIDs
and uppercase keys, or use just `team_ids = ["ENG"]` (needs v0.3.0). Explicit
lists keep their document IDs, revisions and API requests. To include a private
team, name it explicitly and make sure everyone in `readers` may read it.

If a key matches no team or more than one, or two entries select the same team,
the run fails with `linear_team_ids_invalid`. Each sync remembers the team UUID
for each key, even for an empty team. If the key changes hands, check the API
key's access and use the original team's UUID or its new key.

`writer check` only checks the current selection. A full sync (`--full`) resets
the cursor, so it needs an indexed issue for each key to verify the team.
For an empty team, run a regular sync or specify its UUID.

### Follow a workspace (needs v0.3.0)

Replace the scope above to follow every public team the source key can read.
The next run picks up new teams. With fixed readers, check that everyone in
the group may read future teams too.

```toml
[sources.scope]
team_ids = ["*"]
exclude = ["OPS", "22222222-2222-4222-8222-222222222222"]
```

Use `"*"` alone. Omit `exclude` to keep all public teams, or list team keys
or UUIDs to skip. An unknown exclusion or an empty selection fails the run
with `linear_team_ids_invalid`. Both the team list and each issue page must
show `visibility = "public"` and `private = false` for a selected team.
A failed page or missing visibility flag stops the run before deletion.
Two complete walks must miss an issue before it is deleted.

The first sync records the Linear organization ID, even if the teams have no
issues. A source key from another workspace stops the run with
`linear_workspace_mismatch` before it can delete documents or replace access.

When switching from an explicit list, fyrr checks that the workspace contains
the team UUIDs saved for team keys. UUID-only lists have no saved team binding,
so fyrr looks up one indexed issue to verify its team. If that issue is no longer
readable, sync the explicit list again before switching. You can switch with
`--full` when indexed issues still provide the proof. For empty teams, use a
regular sync to keep the cursor.

## Documents

Each issue is one document with the ID `linear:issue:<uuid>`. It holds the issue's key,
title and Markdown description. The ID stays when the key changes.

With v0.3.0 you can also search the discussion. Each comment starts with the author's
name, the date it was posted and a link to the comment in Linear. If Linear has no
author name, the comment says `unknown`.

The issue's readers can read its comments. With `sync`, a reader must see the same
issue and discussion as the source account. The next content sync picks up new,
edited and deleted comments even when the issue's `updated_at` stays the same.

| Field | Value |
| --- | --- |
| `source_type` | `linear-issue` |
| `project` | The name of the project, if the issue has one |
| `status` | The name of the issue's state |
| `updated_at` | When the issue last changed |

**[Search filters](../mcp-tools.md#shared-connector-attributes-needs-v030) (needs v0.3.0).** Use the creator's display name in `authors`. Filter by the assignee's display
name (`assignee`), the priority label (`priority`) or `type` set to `issue`.
Renaming the creator or assignee alone leaves the indexed name unchanged until
the next issue edit. Access checks use their account IDs.

## Limits

One request reads up to 50 issues and the 30 newest comments on each by
creation time, including replies and comments on the description. Older
comments fall out of the index as new ones arrive. Editing an older comment
does not bring it back.

If a response exceeds 16 MiB, fyrr retries the same page with half as many issues.
It keeps the smaller page size for the rest of that team. If one issue still exceeds
the limit, the run fails with `response_limit`.

### Planning a sync

Linear's [`X-Complexity` header](https://linear.app/developers/rate-limiting)
reported 732 points for a content request and 627 for a reader request.
The [measurements](../assets/linear-complexity.json) used one team with one
issue. Both queries requested 50 issues and up to 30 comments each. The
charges were the same with zero and with three comments. Requesting only
two comments also cost 732 points for the content query.

A reader's key verifies the issue, discussion, creator and assignee IDs and
numeric priority. It skips the creator's and assignee's display names and the
priority label. The source key needs those fields to check that the indexed
row fits before granting access.

| One walk of a team by UUID | Estimated points for 1,000 issues | Estimated points for 50,000 |
| --- | ---: | ---: |
| Content or source access check | 14,640 | 732,000 |
| Deletion check, reconciliation or reader access check | 12,540 | 627,000 |

These estimates assume the same charge for every page. At 50 issues per
page, 50,000 issues take 1,000 requests, or 100 seconds at 100 ms per request.
This excludes retries, rate limit waits, embedding and commit. Selecting
teams by key adds one lookup per 50 keys on the source account.

With `"*"`, each account lists up to 50 teams per request on each walk.
For 50,000 issues split evenly between two public teams, one walk takes
1,001 requests, or 100.1 seconds at the same rate. Count a separate page
for each team's last few issues, even for an empty team. The points above
exclude discovery and the extra team fields that verify the key and privacy
on each issue page. [Split the source](README.md#what-every-connector-does)
into explicit team lists if a walk exceeds fyrr's request or document limits.

Content makes a second walk to confirm deletions. Reconciliation always
makes two walks. With `sync`, permissions and members each make two walks
with the source key and two with each reader's key.

Free and Basic plans share 2,500 requests and 3,000,000 points per hour
across a person's keys. Even one walk of 50,000 issues every 15 minutes
exceeds the request limit. With `"*"`, a rate limit or server error that persists
after retries, an invalid page or a fyrr request or document limit stops the
read and preserves published rights.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal API key of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_key = { env = "FYRR_LINEAR_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:linear-eng:alice` to Alice.
For [`me`](../mcp-tools.md#find-your-own-documents-needs-v030) (needs v0.3.0),
add `linear_user_id = "11111111-2222-4333-8444-555555555555"` to her profile,
using the Linear user UUID of the person who owns that API key. Keep `user_id`
and its account link unchanged. If `user_id` is already the Linear UUID,
you can omit `linear_user_id`. Set the mapping before indexing issues.
An existing issue picks it up on its next edit. Corrections to `linear_user_id`
also take effect on the next issue edit.

With `"*"`, Alice's key lists her teams. She keeps access to matching issues
in the teams she can open. If her key belongs to a different workspace or
Linear refuses it (`401` or `403`), only Alice loses access. Other readers'
grants and revocations can still publish.

With an explicit list, Alice needs access to every listed team. If her read
fails, she loses access to the whole list. Hitting fyrr's request or document
limit stops the check for everyone.
