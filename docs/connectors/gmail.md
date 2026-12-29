# Gmail connector

> **In short**
>
> - **Reads** one label in one account or in the mailboxes of a
>   [Workspace group](#team-mailboxes-needs-v030) (needs v0.3.0).
> - **Indexes** the subject and body. You can also search for senders, recipients
>   and sent dates (needs v0.3.0).
> - **Leaves out** drafts, spam, trash and, by default,
>   [attachments](#search-attachments-needs-v030).
> - **Needs** a delegated service account (needs v0.3.0) or an OAuth token.
>   Both use `gmail.readonly`, which can read the whole mailbox. fyrr keeps to the label.
> - **Rights with `sync`** go to each mailbox owner for team mail. For one
>   shared mailbox, use [reader profiles](access.md#reader-profiles) and a
>   [small label](#limits).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Make a label for the messages that fyrr may read. For large labels use `fixed`
   and see [the first import](#large-labels-needs-v030).
2. Turn on the Gmail API, and get an OAuth access token for the account with the
   [`gmail.readonly`
   scope](https://developers.google.com/workspace/gmail/api/auth/scopes). Put it into
   `FYRR_GMAIL_TOKEN` in the writer's environment.
3. Find the label's `id` in the [label
   list](https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.labels/list).
   Upper and lower case matter. For the inbox use `INBOX`.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "gmail-ops"
type = "gmail"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
access_token = { env = "FYRR_GMAIL_TOKEN" }

[sources.scope]
account = "ops@example.org"
label_id = "Label_123"
```

`account` is the primary address of the mailbox. `DRAFT`, `SPAM` and `TRASH` are refused
as labels.

Readers also get the replies and forwarded mail quoted in a message.

Pasted tokens expire. To [replace the token](../cli.md#replace-a-google-access-token),
map `FYRR_GMAIL_TOKEN = "gmail-ops"` under `[writer.credentials]` and run
`fyrr writer credential --name gmail-ops --from-env FYRR_GMAIL_TOKEN`.

## Automatic renewal for content (needs v0.3.0)

Have a Workspace administrator authorize the service account's client ID for
[domain-wide delegation](https://developers.google.com/identity/protocols/oauth2/service-account)
with `https://www.googleapis.com/auth/gmail.readonly`. The writer acts as
`scope.account`. For personal Gmail accounts, keep the pasted token.

Put the [JSON key](https://developers.google.com/workspace/guides/create-credentials)
in `FYRR_GMAIL_KEY`. Under `[sources.settings]`, replace `access_token` with
`service_account = { env = "FYRR_GMAIL_KEY" }`.
Keep the default API endpoint. The writer renews the token during the scan.

## Team mailboxes (needs v0.3.0)

Each person searches only their own copy, even when two people have the
same message. Team mail has **not been checked against a live Google
Workspace account**.

1. Make a Workspace group for people who opt in. Add each person directly.
   fyrr skips nested groups, domain entries, suspended users and external
   addresses that Directory returns without a status.
2. Enable Gmail and the Admin SDK Directory API. Set up the [service
   account](#automatic-renewal-for-content-needs-v030) with domain-wide
   delegation for `https://www.googleapis.com/auth/gmail.readonly` and
   `https://www.googleapis.com/auth/admin.directory.group.member.readonly`.
3. [Set up synchronized rights](access.md#set-it-up). Use a new source.
   Leave out `account`, `access_token`, `profiles` and fixed readers.

```toml
[[sources]]
id = "team"
type = "gmail"
permissions = "sync"
[sources.intervals]
permissions = "15m"
members = "15m"
[sources.settings]
service_account = { env = "FYRR_GMAIL_KEY" }
[sources.scope]
group = "team@example.org"
admin = "admin@example.org"
label_id = "INBOX"
since_days = 30
```

`admin` must be able to [list group members](https://developers.google.com/workspace/admin/directory/reference/rest/v1/members/list).
fyrr reads Gmail as each member and checks the primary address and label.
[Connect](access.md#connect-accounts-to-people) `usr:gmail:team:<Directory user ID>`
to that person. Their document IDs are `gmail:<Directory user ID>:<message-id>`.
The group itself gets no rights.

`since_days` is a **rolling window** of 1–365 days (default 30), starting
with the first import. Messages age out. A permissions sync and commit
withdraw access when a person leaves or a message leaves the window or
label. Reconcile and commit remove the copies. Two complete group lists
must agree. A failed group read leaves published documents and rights in
place. An unreadable mailbox keeps its documents without grants until a
successful permissions sync and commit.

Allow up to 1,000 group entries and 100,000 message IDs across the team.
If a single mailbox exceeds 100,000 IDs, [`unread_parts`](../cli.md#sync-sources)
counts it under `document_limit`. Its documents stay without grants. Other
mailboxes continue. Reduce `since_days` and sync again. If the combined
list of readable mailboxes exceeds the limit, split the group.
Each sync has 10,000 API requests including retries, apart from OAuth.
Repeat content sync and commit to resume. After an interrupted `--full`,
a normal sync resumes each unfinished mailbox after its last successful
message and checks the others for new mail. If the positions exceed the
16 KiB cursor limit, fyrr restarts the remaining range of mailboxes.
After you turn off attachments,
sync permissions and commit to hide copies with attachment text until their
replacements are ready. Each mailbox list must fit in a run. Permissions,
members and reconcile each need room for two walks of the filtered IDs.

**Calculated for 100 mailboxes** with 10 messages each, one page per list,
no attachments or retries and 100 ms per request. Content takes two group
requests plus 100 × (profile, label, list and 10 message reads), or 1,302.
Permissions and members each take 602. Add 101 token exchanges per sync.
That is 2,809 requests, about 281 seconds before embedding and commit.
The default first sync also reconciles (another 602 calls and 101 token
exchanges), for 3,512 requests, about 351 seconds in total.
Actual time depends on latency and quotas.

With `include_attachments = true`, each permissions and members pass also
reads every indexed message still in scope, downloads up to eight separate
files and rechecks the message after any downloads. Both passes must match
the indexed revision. Budget up to 20 extra requests per message per sync.
If the checks exceed 10,000 requests, shorten the window or split the group.

Gmail's [per-user quota](https://developers.google.com/workspace/gmail/api/reference/quota)
is 6,000 units per minute per project, about 100 full message reads per
mailbox. With attachments enabled, start with a short window or a label
of a few messages per person. Each separate download costs 20 units and
each full read costs 60. Leave room for both passes and other clients.

## Documents

In single-mailbox mode, each message is one document with the ID `gmail:<account>:<message-id>`.
It holds the subject, or `(No subject)`, and the message text. When the message
has both plain text and HTML versions, fyrr prefers plain text. If the plain
text is blank, fyrr reads the text from the HTML (needs v0.3.0).

Of several parts in a row, fyrr reads the first with visible text. If all parts
are blank, only the subject is indexed. The next content sync updates existing
messages without `--full`.

With v0.3.0, fyrr adds `From`, `To`, `Cc` and the sent date (`Date`, in UTC)
between the subject and the first visible text. It includes names and addresses,
sorted by address, with up to 50 recipients each for `To` and `Cc`. It skips
`Bcc`, missing headers and damaged addresses. A bad address does not hide the
other recipients.
`From` is what the message claims. It does not prove who sent it.

To keep scans moving, fyrr skips a header value over 32 KiB or a list with
more than 1,024 entries. It skips an individual mailbox over 1 KiB (name
included) or with a run of 64 commas, periods or semicolons.

| Field | Value |
| --- | --- |
| `source_type` | `gmail-message` |
| `updated_at` | When Gmail received the message (`internalDate`) |

[Messages of one thread can have different
labels](https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.messages/list),
so the connector checks each one. A message that is not valid UTF-8 goes into quarantine.

## Search attachments (needs v0.3.0)

To find a message by words in its attachments, install the `documents` extra
in the writer's Python environment. Set `include_attachments = true` next to
`label_id` under `[sources.scope]`. Run a content sync and, with `sync`, a
permissions sync. Commit them together.

A result opens the Gmail message. Each record starts with the MIME part
number and filename, such as `Attachment 3 · report.docx`. The number
distinguishes files with the same name. Nested parts use numbers like `2.1`.

- fyrr considers the first eight named files per message. It reads UTF-8
  `.txt` and `.md` and [PDF and Office files](README.md#pdf-and-office-files)
  (`.pdf`, `.docx`, `.xlsx`, `.pptx`). It skips attached messages and
  unsupported, encrypted, empty, damaged or timed-out files. It never follows
  links or marks messages as read.
- Decoded files together must fit both `writer.document_max_bytes` and the
  16 MiB response limit. Each encoded response must also fit that limit.
  The subject, body and extracted text share `writer.document_max_bytes`.
  A file that does not fit is skipped in full. If the combined message
  exceeds the commit budget, fyrr keeps the original message alone.
- Each single-mailbox content pass reads the messages again. Team mail skips
  current copies. It retries incomplete downloads and refreshes affected
  messages when you change `include_attachments` or `writer.document_max_bytes`.
  Use `--full` to reread every message. Files included in the message
  cost no extra requests. For separate files, each account makes up to eight
  extra GET requests and reads the message once more to check it. These
  requests leave room for fewer messages per run. Use a small label and
  raise [`--timeout`](../cli.md#sync-sources) for `writer sync` or
  `writer serve` if downloads and extraction take too long.
- With `fixed`, everyone in `readers` can search the attachments. With single-mailbox `sync`,
  each reader and the primary account must prove the indexed message revision,
  including the part IDs, file bytes and extracted text. Losing mailbox access
  removes that reader's grants on the next permissions sync and commit.
- If Gmail denies a file, reports it missing or changes the message during
  download, the other messages still sync. Content keeps the last published
  version for retry. A permissions sync withholds the affected grant until
  both checks succeed. After a file changes or is detached, run a content
  sync (with `--full` for team mail), sync permissions and commit. Turning
  the option off also removes the attachment text.

## Large labels (needs v0.3.0)

With `fixed`, you can import up to 100,000 messages across several runs.
Repeat the normal content sync and commit until there are no more changes
apart from quarantined messages. These can be reported again on each run.
After a timeout, resume with a normal sync. Replace expired access tokens
first. Use `--full` only to start a fresh read, then leave it off to resume.

Each run checks the mailbox and label and starts listing IDs from the first
page. It asks for up to 500 IDs at a time. Gmail can return fewer. A page
token never has to survive a restart. Outside drafts, [only labels can
change](https://developers.google.com/workspace/gmail/api/guides/sync), so
by default fyrr can skip the bodies of messages it already has. It reads them again on
upgrade, after a change of fixed readers or if the saved progress is invalid.
The refresh checks its saved position against indexed IDs and revisions.
It reads new mail and retries quarantined messages along the way. A change
to the order or revision of indexed messages can restart that check.

Each walk has 10,000 requests, including retries, and at most 100,000 IDs.
The list itself must fit. If a message disappears during download or a page
expires, repeat the sync. Batches already saved still count. A partial walk
cannot delete a message. Two complete walks must miss it. If the bodies do
not fit during reconciliation, fyrr keeps every ID on the filtered list.

In a simulated mailbox with 9,900 messages and 100 IDs per page, the first
import took two content syncs. These are HTTP response body bytes and elapsed
times in the Python connector test, without network delays, commit or quota
waits.

| Content sync | Requests | Bytes | Seconds |
| --- | ---: | ---: | ---: |
| First import | 10,000 + 102 | 1,994,378 | 8.27 |
| Same label | 101 | 161,194 | 0.046 |
| One new message | 103 | 161,426 | 0.057 |

## Limits

These estimates cover a single mailbox.

Gmail allows each user [6,000 quota units a
minute](https://developers.google.com/workspace/gmail/api/guides/quotas), and one message
costs 60. So the connector reads about 100 messages a minute.

- **With `fixed`**, it waits for the quota. Reading 1,000 messages once takes about 11
  minutes, and some runs read them twice. A run stops after `--timeout`, by
  default 10 minutes. Before v0.3.0 it downloads the messages again from
  the start.
- **With `sync`**, it cannot wait, because that would hold up the rights of the other
  readers. All tokens for one mailbox from one Google Cloud project share the quota. Keep
  the label to about 10 messages for one reader, or 5 for three. Rights checks
  still require two complete walks per account. Each account must independently
  open the right mailbox and read the indexed revision.

With `sync` (needs v0.3.0) and attachments off, each permissions or members walk needs two
requests for the mailbox and label, one per list page and one per indexed
message still on the label. With no retries, the ceiling is **9,998 minus
the number of pages**. This allows 9,978 messages with 500 IDs per page,
or 9,899 with 100. A label of 10,500 messages on 21 pages has room for
9,977 indexed messages. The content sync reserves space for the messages
already indexed and leaves excess messages unindexed.

With attachments on, the content sync reserves ten requests per indexed
message after the mailbox, label and list pages. For example, with 21 pages
there is room for 997 messages. Each reader needs the same headroom.
If you enable attachments on a large label already indexed with `sync`,
the downloads and message rechecks can push a permissions or members
walk past 10,000 requests. Reduce the label before enabling the option.

Shorter pages, label growth and retries can leave less room on a later
walk. If the indexed messages no longer fit, the rights check can fail.
Keep the label small enough for each account to finish both walks.

[Live verification](https://github.com/fyrr-ai/fyrr/issues/477) still needs a
disposable mailbox. Check actual quotas, short pages, token expiry, interruption
and recovery, label changes and deletion. Check search and fetch as two readers
before and after revoking one credential.

## Synchronized access

This section covers a single shared mailbox.

Even with a service account, [replace each personal token](../cli.md#replace-a-google-access-token) before it expires.

Use this only when several people have access to **the same mailbox**, each with a
credential of their own. Alice's own mailbox with a label of the same name gives her
nothing.

First [set up `sync`](access.md#set-it-up). Then add a profile for each person:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GMAIL_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:gmail-ops:alice` to Alice.
The connector can check which mailbox a token opens, not who holds it. Never give a reader
a copy of the owner's credential. If people have no credentials of their own, use `fixed`.
