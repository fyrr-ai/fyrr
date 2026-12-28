# Mattermost (needs v0.3.0)

Search conversations in one public channel per source. A thread hit opens
the original post. A conversation without replies opens at its first message.
Private channels, direct messages and group messages are refused.

## Setup

1. Use the full writer image or install `fyrr-connectors[mattermost]`.
2. Give a dedicated account access to the team, channel and full post history.
   A [personal access token](https://docs.mattermost.com/developers/integrate/reference/personal-access-token)
   inherits the account's permissions and has no read-only scope. The connector
   only makes GET requests. It needs no administrator privileges. Put the token
   in `FYRR_MATTERMOST_TOKEN` in the writer's environment.
3. Copy the channel ID from **View Info** in the channel header. Set the server
   origin without an API path and [add the source](README.md#add-a-source).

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
channel_id = "a1b2c3d4e5f6g7h8i9j0k1l2m3"
```

Every listed reader can search every indexed message. Membership changes in
Mattermost do not revoke access in fyrr. The connector refuses `sync` because
channel membership alone does not establish access to each post. If the
channel becomes private, reads fail and the previous index stays visible.
Remove access in fyrr before changing the channel's visibility.

## Documents and requests

Threads include the parent and replies in time order. The connector reads
regular messages, `/me` actions and the message text of webhook alerts.
Messages outside threads share a window until a gap exceeds five minutes
or another message would exceed the window size below. A larger message
stands alone. System events, files and reactions are omitted. Filter by
channel name in `project` or by
`source_type` (`mattermost-thread` or `mattermost-window`).

Each pass checks the channel twice, reads the team once and reads
[posts](https://github.com/mattermost/mattermost/blob/master/api/v4/source/posts.yaml)
in pages of 200. Only changes go to the index. The connector rereads history
even after a long gap because `since` can skip posts and ordinary accounts
cannot list deleted posts.

- An unchanged content sync costs four requests for fewer than 200 posts, then
  one more per full page to verify the end of history. Reconciliation adds
  two passes when due.
- A changed or missing indexed document triggers a second content pass.
  Both passes must agree before the connector sends any changes. Each
  absent first post also needs a direct lookup confirming deletion.
  One such deletion costs nine requests on a single page, before retries.

| Limit | Maximum |
| --- | ---: |
| Posts per channel | 2,000 |
| Window size (KiB of UTF-8 text) | 16 |
| Message text per channel (MiB) | 32 |
| HTTP response (MiB) | 16 |

Exceeding a channel or response limit, restricted history, a missing page or
an incomplete thread fails the read. Retry after the channel settles and
check the account's history access.

## Check locally

The daily Docker check reads a public channel with a non-admin account.
A fixed reader finds both a thread reply and a standalone post. An outsider
finds neither.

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
