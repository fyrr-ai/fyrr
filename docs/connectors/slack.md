# Slack connector

> **In short**
>
> - Reads public and private channels of one Slack workspace with a user OAuth
>   token and publishes conversation windows and threads.
> - Modes: `sync` (workspace and channel membership become readers) and
>   `fixed`.

## Setup

1. Create an internal Slack app for the workspace and install it for a
   dedicated service-account user. Use that user's OAuth token (`xoxp-…`);
   bot tokens are refused because thread replies need user scopes.
2. Request exactly these user scopes: `channels:read`, `groups:read`,
   `channels:history`, `groups:history`, `users:read`, `users:read.email`.
   No `search`, `files`, `im`, `mpim`, user-group, admin or write scopes.
3. The service user must be a member of every private channel to sync.
4. Put the token in an environment variable and note the workspace ID
   (`T…`, the `team_id` returned by `auth.test`); both are verified every run.

## Configuration

See [shared configuration](README.md#shared-configuration) for installation,
permission intervals, encryption keys and identity links.

```toml
[[sources]]
id = "slack"
type = "slack"
permissions = "sync"                     # or "fixed" with readers = [...]

[sources.intervals]                      # for sync only; leave out with fixed
permissions = "15m"

[sources.settings]
token = { env = "FYRR_SLACK_TOKEN" }
workspace_id = "T0123456789"

[sources.scope]
include = ["platform-*", "C0123456789"]  # channel IDs or name globs, at most 64
exclude = ["platform-private-*"]         # exclude wins
channel_types = ["public_channel", "private_channel"]
bots = false                             # include bot messages
include_shared = false                   # Slack Connect / shared channels; fixed only
```

| Key | Meaning |
| --- | --- |
| `settings.token`, `workspace_id` | The user token and the workspace it must belong to. |
| `scope.include`, `exclude` | Channel IDs or simple name globs; names are resolved to IDs every run. At most 64 selected channels per source; use several sources for more. |
| `scope.channel_types` | `public_channel` and/or `private_channel`. Direct messages are refused in both modes. |
| `scope.bots` | Include bot messages (also inside threads). |
| `scope.include_shared` | Opt into shared channels; allowed only under `fixed`. |

## Documents

- A **window** is one document of consecutive non-thread messages in a
  channel, split where the gap exceeds 5 minutes or the text
  exceeds 16 KiB, keyed by the first message's timestamp
  (`slack:<workspace>:<channel>:window:<ts>`). A published window keeps its
  boundaries, so edits and deletions never merge or re-key neighbouring
  windows, and it is always read whole.
- A **thread** is one document of the parent and all replies
  (`slack:<workspace>:<channel>:thread:<parent ts>`), reread in full when
  it shows a change: a new reply or an edited parent.
- Messages render as plain text with author, time and a permalink
  location; user and channel mentions are resolved to names where the
  token can see them. Join, leave, topic and other system messages are
  dropped. Files, attachments, canvases and unfurls are not fetched.
- History is read by creation time with an overlap. Old edits, deletions
  and new replies on old parents are found by a rotation over published
  windows and threads targeting 12 hours; large workspaces, channels that grow
  fast or strict rate tiers extend that.
- Slack does not show at the parent that a reply was edited or deleted. Each sync
  reads the newest 100 threads again that it meets, for all channels together; the
  others follow with the rotation. A thread that is in no document takes part if
  somebody who may be no bot replied, as an edit can give such a reply its first
  text. In a channel without a document, 100 more of these take turns.
- What is before a channel's first published window is looked through about every 6
  to 12 hours while the channel is quiet, one channel in a sync. It takes longer in
  a channel that grows fast and with many channels: about a day for 64 at the default
  interval. In a channel without a document each sync does. This finds the first
  reply to a message that is in no document, such as one of a bot with
  `bots = false`: at most 100 threads in a sync, the oldest reply first, among the
  newest 10,000 messages there. An older message, or one that the Slack plan hides,
  is not found, nor is the first reply below a deleted message that is in no
  document. The threads there that only an edit can give a text count among the
  newest 100 above, so such a sync can read 200 threads, about 800 requests.
- A content sync reads what is new in the channels first, then channels it never
  read whole, then the rotation. It hands over what it has read after a minute,
  and again each time twice as long has passed. The next sync continues one that
  was stopped at `--timeout`, so the first sync of a large workspace, or the one
  after a long outage, can take several runs. `--full` is not for repeating: it
  starts over.
- Changing which channels are read (`include`, `exclude`, `channel_types`,
  `include_shared`) reads only the added channels in full. The name of an added
  or removed channel, where a message mentions it, follows with the rotation.
  Changing `bots` reads every channel again.
- The listing reads only the history of each channel, at least twice, with one
  request for 100 messages each time. It removes a window of which no message is
  left, and a thread whose parent is gone. A document that is empty for another
  reason follows with the rotation: a thread that lost its only text with its
  last reply, or the last reply of a person below a message of a bot while other
  replies remain.
- An archived channel stays readable. A channel the token can no longer
  open (`channel_not_found`, `not_in_channel`) leaves the scope: its grants
  are emptied and its documents removed at the next complete listing.
- A channel named by ID in `scope.include` can stay there after it was deleted.
  Slack then answers `channel_not_found`, as it does for a wrong ID, so each
  sync kind skips only a channel that it opened before and notes in its cursor.
  Otherwise the sync fails: correct the ID, let the service user join the
  channel, or remove the entry. A private channel that the service user was
  removed from can get the same answer and is then skipped too.
- A sync kind loses that note when it starts without a cursor: after `--full`,
  in a [namespace copy](../operations.md#backup-and-copy), for permissions
  while a recovery gate waits for them, for a listing after fyrr refused the
  last one, and for another kind after fyrr refused its first batch. The kind
  then fails with `slack_channel_gone` if a deleted channel without documents is
  still in `include`: remove the entry. It is best removed soon after the
  channel is deleted. Cursors of a build before the note have none either. The
  content cursor may still list the deleted channel, so after an upgrade content
  can succeed while permissions, members and listing fail until you remove the
  entry.

## Permissions

Permission snapshots are reused within a run; see [source revocation timing](../security.md#source-polling).
A permission read takes a few requests for each channel and none for its
messages. It covers the documents that a content sync has handed over by then;
nobody can read a later one until the next permission read.

Under `sync`:

| Slack case | Readers on the channel container `slack:<workspace>:channel:<id>` |
| --- | --- |
| Public channel | the synthetic workspace group `grp:slack.com:<workspace>:workspace` (every active full member) plus guests who are proven channel members |
| Private channel | the active current members' `usr:slack.com:<workspace>:<user id>` tokens |
| Single- or multi-channel guest | only the channels they are members of |
| Deactivated user | no grant; reported inactive |
| Slack Connect or Enterprise Grid shared channel | refused under `sync`; opt in under `fixed` |
| Direct or group message | refused in both modes |
| Bot | no grant |
| Unknown identity, incomplete membership page | no grant; the permission pass fails ([failure handling](README.md#shared-configuration)) |

Membership comes from one complete paged snapshot per channel plus the
complete user list; the user list over 16,384 full members fails closed.
See [corporate identity links](README.md#shared-configuration) for member
e-mail handling. Display names are never identities.

Under `fixed` the configured readers apply; no membership snapshot is read.
`users.info` still resolves author names, so `users:read` is required in both
modes. Shared channels are the operator's responsibility.

## Limits

- Serial requests honoring 429 `Retry-After`; six attempts per request.
  Default page size 100 for customer-built internal apps; commercial
  non-Marketplace apps may be limited to 15 objects and one history request
  per minute, which makes large scopes slow.
- At most 100,000 messages or identities per run and 10,000 pages per
  feed; reaching a bound fails the pass.
- A content sync takes about four requests for each thread that it reads and one
  for 100 messages. Every run lists the messages of a channel that it has not
  read yet, so a channel's whole history must be listed within one `--timeout`:
  100,000 messages are 1,000 requests. A window is read together with the threads
  that began within it, so a conversation without a gap of 5 minutes and with more
  than about a hundred threads can need a longer one.
- The cursor keeps at most 8 window anchors per channel and 64 in total;
  other boundaries come from the published windows.
- No DM, file, search or Events API support.
