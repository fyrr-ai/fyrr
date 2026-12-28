# Slack connector

> **In short**
>
> - **Reads** messages and threads in the public and private channels you select, in one
>   workspace. You can also search [attached files](#attachments-needs-v030).
> - **Leaves out** direct messages, canvases, link previews and, by default, bot messages.
> - **Needs** a user token of a Slack app that you create for your workspace.
> - **Rights with `sync`** come from Slack: the members of the workspace and of each
>   channel.
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

`fyrr writer check slack` [checks the connection](../cli.md#check-a-source) and counts
channels after you add the source below (needs v0.3.0).
On v0.2.1, [run `fyrr writer sync slack --dry-run`](../cli.md#sync-sources).
It can read the entire source. Neither command writes to the index.

1. Create a Slack account for fyrr. Add it to every private channel that you want to
   index.
2. Create an internal Slack app and give it these **user** scopes:
   `channels:read`, `groups:read`, `channels:history`, `groups:history`, `users:read` and
   `users:read.email`. Add `files:read` only for attachments.
3. Install the app as the account from step 1. Put its user token, which starts with
   `xoxp-`, into `FYRR_SLACK_TOKEN` in the writer's environment. A bot token does not work,
   because it cannot read replies.
4. Find the workspace ID: it starts with `T`, and
   [`auth.test`](https://docs.slack.dev/reference/methods/auth.test/) returns it as
   `team_id`.
5. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "slack"
type = "slack"
permissions = "sync"            # or "fixed" with readers

[sources.intervals]             # leave out with "fixed"
permissions = "15m"
members = "15m"

[sources.settings]
token = { env = "FYRR_SLACK_TOKEN" }
workspace_id = "T0123456789"

[sources.scope]
include = ["platform-*", "C0123456789"]
exclude = ["platform-private-*"]
channel_types = ["public_channel", "private_channel"]
bots = false
```

| Key | Meaning |
| --- | --- |
| `scope.include`, `scope.exclude` | IDs of channels or patterns for their names. `exclude` wins. Up to 64 patterns or IDs in each list |
| `scope.channel_types` | `public_channel`, `private_channel` or both |
| `scope.bots` | Read messages of bots too. Off by default |
| `scope.include_attachments` | Search [attached files](#attachments-needs-v030). Off by default |
| `scope.include_shared` | Read channels that you share with other workspaces. Only for `fixed`, off by default |
| `settings.corporate_domains` | The e-mail domains whose accounts [connect by themselves](#permissions). By default `identity.directory.verified_domains` |

### Every public channel (needs v0.3.0)

Set `include = ["*"]` and `channel_types = ["public_channel"]` in `[sources.scope]`.
Keep `exclude` for exceptions. A source can match **300 channels** (64 in v0.2.1).
If more match, the run fails with `slack_scope_exceeds_300_channels_use_several_sources`.
This also stops permissions and members reads. The last published rights stay in
force until a successful update. Narrow the patterns or split the workspace across
sources.

Each listing checks the current names and archive flags. A new match joins the next
content sync. A channel that stops matching leaves the index at the next complete
listing. Archived channels still count and stay readable. A rename or archive changes
a document's metadata when the connector reads that document again.

## Documents

A single message says little, so fyrr keeps related messages together:

- **A conversation** is a run of messages outside threads, without a gap of more than 5
  minutes and with up to 16 KiB of text. Once published, it keeps its bounds unless an edit
  makes it too long or a message starts a thread.
- **A thread** is its first message with all the replies.

Every message has its author, its time and a link to it. Messages such as "joined the channel"
are left out.

**Open the matching message (needs v0.3.0).** Cite `record_uri` from the search hit or
the [fetched record](../mcp-tools.md#fetch). It opens that message, even in a thread.
`source_uri` opens the start of the conversation or thread. Compact MCP shows the
message link directly.

Older records keep the conversation or thread link until the writer publishes a
changed document. To get links for unchanged history too, [index in a fresh
namespace](../upgrades.md#switch-to-a-fresh-namespace). This reads the history again
and can incur embedding costs.

Mentions of people show names. A mention of a channel shows its name if the channel is public and
the connector lists or opens it, or if the source reads it with `fixed` rights. Every other mention
of a channel reads `#channel` (needs v0.3.0). With `channel_types = ["private_channel"]` the
connector does not list public channels. Each run reads the names again. If the names would make
a message too long to index, it shows the IDs of people and `#channel` instead.

| Field | Value |
| --- | --- |
| ID | `slack:<workspace>:<channel>:window:<time>` for a conversation, `…:thread:<time>` for a thread, with the time of the first message |
| `source_type` | `slack-window` or `slack-thread` |
| `title` | `#<channel>` and the time of the first message |
| `project` | The channel's name |
| `team` | The workspace ID |
| `author` | The person, if all the messages are theirs |
| `status` | `active`, or `archived` for an archived channel |
| `created_at`, `updated_at` | The first message, and the last message or edit |

### Attachments (needs v0.3.0)

To search files shared in messages and replies, set `include_attachments = true`
under `[sources.scope]`. Install the `documents` extra of `fyrr-connectors` and
reinstall the Slack app with the [`files:read` user scope](https://docs.slack.dev/reference/scopes/files.read/).
Leaving the option off adds no requests.

Each `slack-attachment` hit names the channel and file and opens the message
or file. With `sync`, each channel has its own copy with that channel's readers.
A new or changed file waits for a permissions sync that confirms its revision.
With `fixed`, the configured readers see every copy. The same channel, bot
and retention filters apply. External files and deleted uploads are left out.

Content, permissions and reconciliation check [`files.list`](https://docs.slack.dev/reference/methods/files.list/)
by channel, up to 100 files per request. If the total changes during a listing,
fyrr starts it over once. For channels with uploads, allow for
a full history read and the replies in each thread to check who shared each
file. A file without a matching message can cost one user lookup. Reconciliation
checks twice. Each new or changed file takes one download and possibly one
redirect. Incremental sync skips matching revisions even if the message changes.
A full sync downloads the files again.

fyrr reads UTF-8 text, Markdown, CSV, HTML, PDF, DOCX, XLSX and PPTX,
including text files Slack stores as snippets.
`writer sync` and [`writer status --sources`](../cli.md#status) count files over
`writer.document_max_bytes` or 16 MiB as `too_large`, unnamed files and unknown formats as
`unsupported_type` and files without extractable text as `without_text`.
A commit removes their previous text. If Slack refuses a download, the file is
missing or its size differs from the listing, fyrr quarantines that file and
retries it on the next content read.

### When changes arrive

Slack does not report changes to old messages. So the connector also reads all published
conversations and threads again in turn. One round takes about 12 hours, and longer in a large
workspace.

| What changed | When fyrr follows |
| --- | --- |
| A new message, or a new reply to a recent message | The next content sync |
| A new reply to an older message | The round |
| A recent message that was edited or deleted | The next content sync |
| An older message that was edited or deleted | The round |
| A mentioned channel that was renamed or made private | The round at the latest |
| A reply that was edited or deleted | The next content sync for up to 100 of the newest threads that it comes across, the round for the others |
| The first reply to a message that fyrr leaves out, such as one of a bot | Usually 6 to 12 hours. Only one more nonempty channel gets this check per run, so 300 can take over three days at 15-minute intervals. fyrr finds it only up to 10,000 messages before the oldest published conversation |
| A conversation without any message left, or a thread whose first message is gone | The next complete listing, once a day by default |
| A channel that was archived | Nothing: it stays readable |
| A channel that the account can no longer open | With `sync`, nobody reads it after the next permissions run. With `fixed`, people read it until the next complete listing, which removes its documents |

A message is *recent* when it belongs to the newest conversation of its channel, or came
at most an hour before the last sync.

When a published message gets its first reply, fyrr splits its conversation into individual
messages (needs v0.3.0). The original message stays searchable until a sync sees the
published thread, even if the embedding service refuses the reply. The writer replaces
the conversation in place. If the conversation also changed and the replacement goes
into quarantine, the writer removes the outdated conversation in the same commit.
An interrupted split can resume even with `--full`. When the conversation contains an
edit, the published parts keep its original start and end times in their source revisions.
That lets fyrr retry a refused message on its own even if a deletion leaves a gap longer
than five minutes. If a conversation was never published or a sync has removed its
last published part after a deletion, a refused message groups with new messages until
you edit it or the gap between messages exceeds five minutes.
New messages and corrections in other conversations still group as
usual. Before the oldest published conversation, the connector checks up to 10,000
messages for edits.

A refused edit keeps the last good version when fyrr can confirm that all published
messages are still present in order. If a conversation or thread loses a message and
the replacement goes into quarantine, the same commit removes the document (needs
v0.3.0). The same applies when an older revision lacks message timestamps or a thread
exceeds the size limit before fyrr can check all published messages.

### The first sync

A sync hands over batches as it goes. Above 64 channels (needs v0.3.0), the next run
starts with the channel after the last saved batch, then wraps around. A busy channel
gets another turn where it left off. Allow enough time for the channel list, a history
read and a batch. Keep the cursor between runs. `--full` starts over.

For more than 64 channels, `fyrr writer status --sources` shows how many still need
their first read (`unread_channels` in JSON, needs v0.3.0). The count comes from the
last saved batch and includes partly read channels. At zero, publication and
permissions can still be pending.

For 300 channels with 15 messages each, no threads and one author, budget **about
18 minutes** for the first content sync with an internal company app. That allows
300 [history requests](https://docs.slack.dev/reference/methods/conversations.history/)
and 600 [channel checks](https://docs.slack.dev/reference/methods/conversations.info/)
at 50 per minute, in sequence. For a distributed app outside the Slack Marketplace
under the stricter limit of one history request per minute, allow **just over five
hours**. More pages, threads, authors, retries and restarts add time.

The default `--timeout 10m` splits even the 18-minute read across runs. **Permissions,
members and reconciliation start over on timeout.** If the rights reads never finish,
new documents can stay hidden and old grants stay in force.

For the example above, allow about 18 minutes for permissions and 12 for members.
Reconciliation reads history twice and can take about 30 minutes internally or
10½ hours under the stricter limit. One worker can run all four reads in sequence.
Start with these settings for `writer sync` or `writer serve` and adjust after measuring.

| App | Worker timeout | `[sources.intervals]` for content, permissions and members | Reconcile |
| --- | --- | --- | --- |
| Internal | `--timeout 2h` | `2h` each | `1d` |
| Distributed under the stricter limit | `--timeout 20h` | `20h` each | `1d` |

Long intervals delay revocations. If you need faster updates, use an internal app
and run permissions and members separately from the long history reads with
[`--kind`](../cli.md#sync-sources). With `fixed`, omit both rights intervals.

When you change `include` or `exclude`, only the added channels are read in full. A change
of `bots` reads every channel again.

**When you delete a channel in Slack, take its ID out of `include`.** Slack gives the same
answer for a deleted channel as for a wrong ID. The connector skips a deleted channel that
it has read before, but it can forget that, for example after `--full`, an upgrade or in a
[copy](../backup.md#backup-and-copy). Then every sync fails until you remove the ID, with the
[hidden reason](README.md#when-a-connector-fails) `slack_channel_gone`.

## Permissions

With `sync`, the rights belong to a channel and hold for everything in it:

| In Slack | Who reads it in fyrr |
| --- | --- |
| A public channel | Every active full member of the workspace, and guests who are in the channel |
| A private channel | Its active members |
| A guest | Only the channels they are in |
| A deactivated user or a bot | Nothing |
| A channel shared with another workspace | Refused. Use `fixed` with `include_shared = true`. Everybody in `readers` then reads every channel of the source |
| Direct and group messages | Never read, in either mode |

- **People connect by themselves** when their Slack e-mail address is in one of the
  `corporate_domains`. Set `corporate_domains = []` to
  [connect](access.md#connect-accounts-to-people) everybody yourself. The account is
  `usr:slack.com:<workspace>:<user ID>`, and all full members are in
  `grp:slack.com:<workspace>:workspace`.
- **A new conversation waits for its readers.** A permissions run covers what the content
  sync has handed over by then. It takes a few requests for each channel.
- **An unknown person or an incomplete list fails the run**, and the last published rights
  stay in force.

With `fixed`, you decide whether everybody in `readers` may see a shared channel. The
connector still needs `users:read` for the names.

## Limits

- One channel may have up to 100,000 messages, and one source up to 100,000 conversations,
  threads and attached files in total. Above that, the run fails.
- With `sync`, a workspace may have up to 16,384 full members. All its accounts and the
  members of each channel, added up over the channels, may be at most 100,000. Above that,
  permissions and members runs fail.
- One request reads 100 messages, and one thread takes about four requests. A
  complete listing (`reconcile`) reads the whole history of a channel, and this must fit into
  one `--timeout`: 100,000 messages take 1,000 requests. The first sync need not fit: it
  continues where it stopped.
- Use an app that you built for your own workspace. Slack may allow other apps outside its
  Marketplace only one request a minute, for 15 messages.
