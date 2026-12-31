# Outlook connector

> **In short**
>
> - **Reads** one folder in one mailbox or in the mailboxes of an
>   [Entra group](#team-mailboxes-needs-v030) (needs v0.3.0).
> - **Indexes** the subject and body. You can also search for senders, recipients
>   and sent dates, and opt into attachment text (needs v0.3.0).
> - **Leaves out** drafts, hidden messages, messages marked private, personal or
>   confidential, subfolders and, by default, attachments.
> - **Needs** a Microsoft Graph token or [automatic renewal](#automatic-renewal-needs-v030).
> - **Rights with `sync`** go to the owners of the team mailboxes. For one
>   shared mailbox, use
>   [reader profiles with Microsoft accounts](access.md#microsoft-accounts).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Get a Microsoft Graph token. Put it into `FYRR_OUTLOOK_TOKEN` in the writer's
   environment. It needs one of these permissions:
   - [`Mail.Read`](https://learn.microsoft.com/en-us/graph/permissions-reference#mailread)
     for the account's own mailbox;
   - `Mail.Read.Shared` for a mailbox that is shared with it.

   `Mail.ReadBasic` is not enough: it hides the text of messages.
2. Find the owner of the mailbox: `mailbox_id` is their Microsoft Entra object ID, or the
   16-digit hexadecimal ID of a personal account. For your own mailbox, it is the `id` from
   `GET /v1.0/me?$select=id`.
3. [Look up the
   folder](https://learn.microsoft.com/en-us/graph/api/mailfolder-get?view=graph-rest-1.0)
   and copy its `id` into `folder_id`. For the inbox, call
   `GET /v1.0/users/{mailbox_id}/mailFolders/inbox?$select=id`. A name such as `inbox`
   works only for team mail.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "outlook-ops"
type = "outlook"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
access_token = { env = "FYRR_OUTLOOK_TOKEN" }

[sources.scope]
mailbox_id = "12345678-1234-1234-1234-123456789abc"
folder_id = "AAMkAA=="
```

- An *application* token with `Mail.Read` can open every mailbox of the organization.
  Restrict it in Exchange.
- With `fixed`, everybody in `readers` finds every message, with the replies and forwarded
  mail quoted in it. Use a folder made for them.
- Replace a pasted token before it expires and restart the writer.

### Automatic renewal (needs v0.3.0)

For one mailbox, [app registration](README.md#microsoft-365-app-registration-needs-v030) requires
`permissions = "fixed"`. The app does not check each reader's Microsoft rights.
App-only renewal has not been tested against a real Microsoft tenant.

Use the application permission
[`Mail.Read`](https://learn.microsoft.com/en-us/graph/permissions-reference#mailread)
with admin consent and restrict access to the intended mailbox in Exchange.
`Mail.ReadBasic.All` omits message bodies.

## Team mailboxes (needs v0.3.0)

Each person can search only their own copy, even when two mailboxes hold
the same message. Team mail has **not been checked against a live Microsoft
365 tenant**.

1. Create an Entra group for people who opt in. Add each person directly.
   Copy the group's object ID. Graph must report `accountEnabled = true` and
   `userType = "Member"`. fyrr skips nested groups, guests, devices, service
   principals and disabled accounts.
2. [Register an app](README.md#microsoft-365-app-registration-needs-v030).
   Get admin consent for the application permissions `Mail.Read`,
   [`GroupMember.Read.All`](https://learn.microsoft.com/en-us/graph/api/group-list-members?view=graph-rest-1.0)
   and [`User.Read.All`](https://learn.microsoft.com/en-us/graph/api/user-get?view=graph-rest-1.0).
   Restrict the app to the intended mailboxes in Exchange.
3. [Set up synchronized rights](access.md#set-it-up). Use a new source,
   the default Graph endpoint and the app secret. Leave out `mailbox_id`,
   `access_token`, `profiles` and fixed readers.

```toml
[[sources]]
id = "team"
type = "outlook"
permissions = "sync"
[sources.intervals]
permissions = "15m"
members = "15m"
[sources.settings.app]
tenant_id = "11111111-1111-4111-8111-111111111111"
client_id = "22222222-2222-4222-8222-222222222222"
client_secret = { env = "FYRR_GRAPH_SECRET" }
[sources.scope]
group_id = "33333333-3333-4333-8333-333333333333"
folder_id = "inbox"
since_days = 30
```

[Connect](access.md#connect-accounts-to-people) `usr:graph:graph.microsoft.com:<Entra user UUID>`
to each owner. The group gets no rights. Use [`inbox`](https://learn.microsoft.com/en-us/graph/api/resources/mailfolder?view=graph-rest-1.0)
to resolve each owner's folder separately. A literal folder ID belongs to one mailbox.

`since_days` sets a rolling window of 1–365 days from receipt (default 30),
starting with the first import. A permissions sync and commit withdraw access
when a person leaves or is disabled, or a message leaves the window or folder.
Reconcile and commit remove the copies. Two complete group lists must agree.
A failed group read preserves the published data and rights. If Graph cannot confirm
the account status or user type, or the mailbox cannot be read, the permissions
sync and commit hide that owner's copies without deleting them. Once Graph
confirms membership again, sync both permissions and members and commit to restore access.

Allow up to 1,000 group entries and 100,000 message IDs across the team.
If a single mailbox exceeds 100,000 IDs, [`unread_parts`](../cli.md#sync-sources)
counts it under `document_limit`. Its documents stay without grants. Other
mailboxes continue. Reduce `since_days` and sync again. If the combined
list of readable mailboxes exceeds the limit, split the group.
Each sync kind has 10,000 Graph requests including retries. Repeat content
sync and commit to resume, including after an interrupted `--full`. If the
unfinished positions exceed 16 KiB, fyrr repeats the remaining range.
Each mailbox listing must fit in a run. A content sync needs room for a
second mailbox walk to confirm deletions. Permissions, members and
reconcile always need two walks. With attachments on, permissions and members
also reread each indexed message and verify its files on both walks.
After changing `include_attachments` or `writer.document_max_bytes`, sync
content and permissions and commit together.

**Calculated first import for 100 mailboxes** with 10 messages each, one page per list,
no attachments or retries. Content takes two group reads plus 100 × (folder,
list and 10 message reads), or 1,202 Graph requests. Permissions, members
and reconcile take 402 each. Add one token exchange per kind.

| Sync kinds | Requests including tokens | At 100 ms per request |
| --- | ---: | ---: |
| Content, permissions and members | 2,009 | 201 s |
| Default first sync including reconcile | 2,412 | 241 s |

The times exclude embedding and commit. [Graph throttling](https://learn.microsoft.com/en-us/graph/throttling)
can add waits and retries. Shorten the window or split the group if the
checks exceed the request budget.

## Documents

Each message is one document with the ID `outlook:<mailbox-id>:<message-id>`. It holds the
subject, or `(No subject)`, and the body as plain text.

With v0.3.0, fyrr adds `From`, `To`, `Cc` and the sent date (`Date`, in UTC)
between the subject and the first visible text. It includes names and addresses,
sorted by address, with up to 50 recipients each for `To` and `Cc`. It skips
`Bcc`, missing headers and damaged addresses. A bad address does not hide the
other recipients. A blank message keeps only its subject.
`From` is what the message claims. It does not prove who sent it.

To keep scans moving, fyrr skips a recipient list with more than 1,024 entries.
It skips a name or address over 1 KiB or with a run of 64 commas, periods or
semicolons.

| Field | Value |
| --- | --- |
| `source_type` | `outlook-message` |
| `updated_at` | When Outlook received the message (`receivedDateTime`, needs v0.3.0). Earlier versions use the last change, even a read or a flag. |

If you set [`retention_days`](../configuration.md#how-retention_days-works),
v0.3.0 counts from receipt. Older messages can disappear from search after the upgrade.

The ID stays when the message
[moves within the mailbox](https://learn.microsoft.com/en-us/graph/outlook-immutable-id).
A message is removed when it leaves the folder, is deleted or becomes hidden or private. A
hidden folder gives no messages.

Sensitivity labels of Microsoft Purview are **not** checked, only Outlook's own
sensitivity setting.

### Incomplete messages (needs v0.3.0)

Microsoft Graph may leave out details of a message. The other messages keep syncing:

| Missing | Result |
| --- | --- |
| Subject, sender, recipient or sent date | The message is indexed without it. |
| Text | The message is indexed with its subject, sender, recipients and sent date. |
| Link, version, received date or text format | The message goes into [quarantine](../architecture.md#terms). |
| Folder, whether it is a draft, or the properties that mark it as private or hidden | Nobody finds the message, and its indexed copy is removed. |

The sync fails if a message has no ID, or if the folder lacks its ID or may be hidden.
It also fails if no message shows its text, or none shows whether it is private. Then the
token may have only `Mail.ReadBasic`. A failed sync keeps what is already indexed.

## Search attachments (needs v0.3.0)

To find a message by words in its attachments, install the `documents` extra
in the writer's Python environment. Set `include_attachments = true` next to
`folder_id` under `[sources.scope]`. Run a content sync and, with synchronized
access, a permissions sync. Commit both together.

fyrr reads UTF-8 `.txt` and `.md` files and
[PDF and Office files](README.md#pdf-and-office-files) (`.pdf`, `.docx`,
`.xlsx`, `.pptx`). A hit opens the message. Each attachment record starts
with the Graph attachment ID and filename, for example
`Attachment AAMkAA== · report.docx`. Two files with the same name have
different IDs.

- Only visible messages get extra Graph reads, unless `hasAttachments` is `false`.
  Per message and account on each pass, fyrr reads up to eight pages of
  metadata, considers the first eight entries (including inline images),
  downloads up to eight files in ID order and checks the message version
  and folder once more. That adds at most 17 GET requests before retries.
- A message with one download adds at least three requests. About 3,300 such
  messages can exhaust the [10,000-request limit](README.md#what-every-connector-does).
  Use a smaller folder. If repeated extraction takes too long, raise
  [`--timeout`](../cli.md#sync-sources) for `writer sync` or `writer serve`.
- Only non-inline file attachments qualify. fyrr skips attached messages,
  events, contacts and cloud links. It never follows links or marks mail as read.
- Decoded files together must fit `writer.document_max_bytes` and the
  16 MiB response limit. Each encoded response must also fit that limit. The subject,
  body and attachment text together must fit `writer.document_max_bytes`.
  A file that does not fit is skipped in full. If the combined document
  exceeds the commit budget, fyrr keeps just the original message.
- Unsupported, encrypted, empty, damaged or timed-out files add no text.
  If the parser cannot start, check the `documents` extra.
- If the message changes during the read, its file list is incomplete, or Graph
  denies access to a file or reports it missing, the scan continues with the
  other messages.
  A content sync keeps the last published version and tries again on the
  next run. A permissions sync withholds access until the reader can prove
  the indexed version again. A failed folder listing still stops the scan.

Attachments share the message's readers. With `fixed`, everyone in `readers`
can search them. With `sync`, the primary account and each reader must see
the indexed revision, including the attachment IDs, metadata and file bytes.
Losing folder access removes the reader's access to the whole message on
the next permissions sync and commit. Replacing or detaching a file updates
the message on the next content sync and commit. Turning the option off
removes attachment text the same way.

## Synchronized access

For one shared mailbox, [set up `sync`](access.md#set-it-up). Each person needs a delegated token of their
own with a permission from [Setup](#setup), and access to the same folder of the same
mailbox. [Microsoft accounts](access.md#microsoft-accounts) shows how to find their ID and
connect them:

```toml
[[sources.settings.profiles]]
user_id = "44444444-4444-4444-8444-444444444444"
access_token = { env = "FYRR_GRAPH_ALICE" }
```

A new version of a message must be confirmed again for each person, even when its text is the
same.
