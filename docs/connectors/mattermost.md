# Mattermost (needs v0.3.0)

Search all public channels of a team or select channels by name or ID.
Only an explicit channel ID in `include` can add a private channel. Direct
and group messages are always excluded. A thread hit opens the original
post. A conversation without replies opens at its first message.

## Setup

1. Use the full writer image or install `fyrr-connectors[mattermost]`.
2. Give a dedicated account access to the team and full channel histories.
   A [personal access token](https://docs.mattermost.com/developers/integrate/reference/personal-access-token)
   inherits the account's permissions and has no read-only scope. The connector
   only makes GET requests. It needs no administrator privileges. Put the token
   in `FYRR_MATTERMOST_TOKEN` in the writer's environment.
3. Get the team ID from the `id` field of `GET /api/v4/teams/name/{team_name}`.
   Set the server origin without an API path and [add the source](README.md#add-a-source).

```toml
[[sources]]
id = "mm-ops"
type = "mattermost"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
api_endpoint = "https://chat.example.org"
token = { env = "FYRR_MATTERMOST_TOKEN" }

[sources.scope]
team_id = "t1b2c3d4e5f6g7h8i9j0k1l2m3"
include = ["*"]
```

The connector lists public channels on every run. A new matching channel
appears on the next sync. Use the channel name from its URL or copy its ID
from **View Info** in the channel header. For example, to read public
operations channels and one private channel, replace the scope with

```toml
[sources.scope]
team_id = "t1b2c3d4e5f6g7h8i9j0k1l2m3"
include = ["ops-*", "p1b2c3d4e5f6g7h8i9j0k1l2m3"]
exclude = ["ops-social", "ops-test-*"]
```

Names are case-sensitive. `*` matches any number of characters and `?`
matches one. Each list accepts up to 64 IDs or patterns. Exclusions win.
An empty channel list, an empty selection or an unmatched entry in either
list fails the run without deleting anything.

For one public channel, the original scope keeps the same document IDs,
revisions and requests. Use it alone.

```toml
[sources.scope]
channel_id = "a1b2c3d4e5f6g7h8i9j0k1l2m3"
```

Every listed reader can search every indexed message. Membership changes in
Mattermost do not revoke access in fyrr. The connector refuses `sync` because
channel membership alone does not establish access to each post. Remove
access in fyrr before changing a channel's visibility. A failed read leaves
the previous index visible.

## Documents and requests

Threads include the parent and replies in time order. The connector reads
regular messages, `/me` actions and the message text of webhook alerts.
Messages outside threads share a window until a gap exceeds five minutes
or another message would exceed the window size below. A larger message
stands alone. System events, files and reactions are omitted. Filter by
channel name in `project` or by
`source_type` (`mattermost-thread` or `mattermost-window`).

Each team pass lists public channels in pages of 200, reads the team once
and checks each selected channel after reading its history. A named private
channel also needs a lookup by ID. The connector reads
[posts](https://github.com/mattermost/mattermost/blob/master/api/v4/source/posts.yaml)
in pages of 200 and probes once more after a full page. It rereads history
because `since` can skip posts and ordinary accounts cannot list deleted
posts. Only changes go to the index.

- A changed or missing indexed document triggers a second pass. Reconciliation
  always makes two passes. The connector compares documents and revisions
  separately for each team channel. If a new post shifts a page boundary or
  the two reads disagree, the connector keeps that channel's previous index
  and reports a `transient_failure` in `unread_parts`. Other channels can
  still add, update and delete documents. The next sync retries the channel.
- A missing first post in a channel still in scope needs a direct lookup
  confirming deletion. Two complete channel lists must agree before the
  connector removes a channel.
- If a selected channel returns HTTP 403, 404 or repeated 500 errors during
  a team scan, its indexed documents stay visible while other channels sync.
  Check `unread_parts` in the sync report and restore the account's access.
  A failed team listing, refused token or exhausted rate limit stops the run.
- With `channel_id`, an unchanged sync costs four requests for fewer than 200
  posts and one more per full page. One confirmed deletion on a single page
  costs nine requests before retries.

## How many messages fit?

One thread or conversation window counts as one document. At an average
of five messages per document, 100,000 documents hold about 500,000 messages
(100,000 × 5). Isolated messages can each use a document. For example, a
channel with 20,000 posts takes 101 history requests per pass (100 full
pages and an empty page). Allow for the second pass, retries and lookups.

| Limit | Maximum |
| --- | ---: |
| Documents per pass (`document_limit`) | 100,000 |
| Requests per run (`request_limit`) | 10,000 |
| Window size (KiB of UTF-8 text) | 16 |
| Message text per channel (MiB) | 32 |
| HTTP response (MiB) | 16 |

For a large first import, allow more time with `fyrr writer sync mm-ops --timeout 1h`.
If a team exceeds a limit, split its channels across sources with distinct
IDs and non-overlapping selections. A single channel must still fit the
text and response limits. Restricted history, malformed responses or an
incomplete thread fail the read. Check the account's history access before
retrying. A standalone `channel_id` run also fails if its history shifts.

## Check locally

The daily Docker check uses a non-admin account that cannot open a private
channel. A fixed reader finds a thread reply and a standalone post in two
different public channels. The check then creates a third public channel
and adds the account to it. On the next sync, the reader finds the new
post and both original results. An outsider finds none of them.

1. Start [Mattermost Docker Preview](https://docs.mattermost.com/deployment-guide/quick-start-evaluation/docker-preview)
   on loopback. Create a team, a public channel and a test account. In the
   System Console, enable personal access tokens (`EnableUserAccessTokens`). Follow
   the token setup above. Run the writer on the host with
   `api_endpoint = "http://127.0.0.1:8065"` and give your test reader `grp:ops`.
2. Post a question, reply with `quartz` and post `amber` outside the thread.
   Run `fyrr writer sync mm-ops && fyrr writer commit`. Check that
   `fyrr reader search quartz` links to the question. Repeat the sync and
   check for zero upserts and deletes.
3. Edit the reply to `tulip` and delete the separate post. Sync and commit
   again. Check that `fyrr reader search tulip` finds the thread and
   none of the hits from `fyrr reader search amber` contains the deleted post.
   A vector search can still return related messages. Remove the preview afterwards.
