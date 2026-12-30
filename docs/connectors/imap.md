# IMAP connector

> **In short**
>
> - **Reads** one folder or [several folders](#choose-folders-needs-v030) of one
>   login without marking messages as read.
> - **Check for private folders.** IMAP has no standard privacy mark. A personal
>   login can open private mail. With `fixed`, everyone in `readers` can read
>   every message you select, including mail in new folders.
> - **For team mail**, use [Gmail](gmail.md#team-mailboxes-needs-v030) or
>   [Outlook](outlook.md#team-mailboxes-needs-v030) for access by mailbox owner.
> - **Indexes** the subject and body. You can also search for senders, recipients
>   and sent dates, and opt into attachment text (needs v0.3.0).
> - **Leaves out** drafts, messages flagged as deleted and, by default, attachments.
> - **Needs** a login and a password. OAuth and STARTTLS are not supported.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles), all for the same login.

## Setup

1. Check that the server offers IMAP over TLS and accepts `LOGIN` with a login and a
   password in ASCII. If it uses a private certificate authority, name the CA bundle in
   `SSL_CERT_FILE` in the writer's environment.
2. Put the password into `FYRR_IMAP_PASSWORD` in the writer's environment. Use an app
   password if the server has them, and a read-only account if you can.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "imap-ops"
type = "imap"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
host = "imap.example.org"
username = "ops@example.org"
password = { env = "FYRR_IMAP_PASSWORD" }

[sources.scope]
mailbox = "INBOX"
```

- **`host`** must match the server's certificate. The port is 993. For another one, set
  `port` in `settings`.
- **`mailbox`** is the exact name of the folder, in ASCII or modified UTF-7. Names with
  double quotes or backslashes do not work. This option reads only that folder.
  Existing sources keep their document IDs and revisions.

Readers also get the replies and forwarded mail quoted in a message.

## Choose folders (needs v0.3.0)

Replace `mailbox` with `mailboxes` to discover folders on every run.

```toml
[sources.scope]
mailboxes = ["*"]
exclude = ["Private/*"]
```

To select just the inbox and folders below Projects, use
`mailboxes = ["INBOX", "Projects/*"]`. Use the names and separator the server
returns in `LIST`. Patterns are case-sensitive. `*` matches any number of
characters, including separators, and `?` matches one. Character classes are
unsupported. `exclude` wins. To omit the parent folder too, list it separately.

Discovery skips unselectable folders. It also skips folders marked `\Trash`,
`\Junk`, `\Drafts`, `\All`, `\Flagged` or `\Important` and every folder below
them, even if a mail client moved a whole folder into Trash without marking
its children. The last three marks can repeat mail
from other folders. Sent mail and archives stay in scope. If the server
returns none of the marks used to skip mail, `*` fails with
`imap_exclude_required`. Use explicit folders or set `exclude` to the actual
names of unwanted folders. Check the server's
[RFC 6154 marks](https://www.rfc-editor.org/rfc/rfc6154.html#section-2).
fyrr cannot identify unmarked trash, junk or drafts by name.

Every pattern must match a listed folder, including those in `exclude`.
A failed or empty list or an empty selection stops the read. A folder that
cannot be read keeps its indexed messages while other folders continue.
Two complete walks must miss a folder before fyrr removes its messages.
Renaming a folder changes its document IDs.

## Documents

Each message is one document.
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

For these fields, fyrr skips a header value over 32 KiB or a list with
more than 1,024 entries. It skips an individual mailbox over 1 KiB (name
included) or with a run of 64 commas, periods or semicolons.

With v0.3.0, fyrr quarantines messages with more than 4,096 MIME parts or
more than 16 levels of nesting. The message itself counts as one part
at level 1.

fyrr also quarantines a message if its subject exceeds 32 KiB or its
headers exceed the following limits for `Content-Type`, `Content-Disposition`,
`Content-Transfer-Encoding` and `MIME-Version`. The limits include
continuation lines.

- Header values can take up to 4 KiB each and 256 KiB across all parts.
- Semicolons and opening parentheses count together, up to 256 per value
  and 4,096 across all parts.
- The sum of the squared byte lengths of these values across all parts
  must not exceed 67,108,864.

| Field | Value |
| --- | --- |
| `source_type` | `imap-message` |
| `updated_at` | When the server received the message (`INTERNALDATE`, needs v0.3.0) |

If you set [`retention_days`](../configuration.md#how-retention_days-works),
v0.3.0 counts from receipt. Older messages can disappear from search after the upgrade.

The ID contains the login, the server and the folder, so readers can see them. When the
server creates the folder anew, its messages get new IDs. A message that cannot be decoded
or has an invalid `INTERNALDATE` goes into quarantine. The scan continues.

On every content run, fyrr checks each folder's `UIDVALIDITY`, message numbers
(UIDs) and flags. A UID identifies the same message while `UIDVALIDITY` holds.
After the first scan, only new or unknown UIDs need a body download. A change
of `UIDVALIDITY` makes every UID in that folder new. A full read (`--full`),
an old or missing cursor or a change to the scope or readers also triggers a
fresh read.

If a refresh reaches the request limit, run content sync again without
`--full`. Each run checks UIDs and flags in every folder it reaches. Downloads
resume in folder and UID order. A refused write cannot send the next run
back to the start. Once the walk finishes, the next run retries new messages
that the writer did not index.

During a reader change, fyrr tracks up to 16 missing messages per folder
individually. It retries any that return before deletion is confirmed.
If more messages disappear or the folder cannot be read, fyrr rechecks
the whole folder. If the retry list exceeds the cursor limit, the next
run repeats the refresh after the current pass finishes.

For a small refresh, the cursor also records individual revisions. If the
writer kept the old version of a message, the next run retries that
replacement. When the revisions no longer fit in the cursor, run
`--full` after fixing a rejected replacement to retry it.
The cursor remembers up to 16 unreadable messages separately. A full
read retries them too. Access checks still verify the content for each login.

Two walks in the same run confirm messages that disappeared or acquired
`\Deleted` or `\Draft`. Mail that arrives during a run is picked up by the next one.

## Search attachments (needs v0.3.0)

To find a message by words in its attachments, install the `documents` extra
in the writer's Python environment. Set `include_attachments = true` next to
`mailbox` or `mailboxes` under `[sources.scope]`. Run a content sync and, with synchronized
access, a permissions sync. Commit both together.

fyrr reads named UTF-8 `.txt` and `.md` files and
[PDF and Office files](README.md#pdf-and-office-files) (`.pdf`, `.docx`,
`.xlsx`, `.pptx`). A hit links to the message. Each record starts with the
MIME part number and filename, for example `Attachment 3 · report.docx`.
Two files with the same name have different numbers. A nested part can
have a number like `2.1`.

- Each download uses one read-only fetch for the message and all its parts.
  With `permissions = "sync"` and `include_attachments = true`, each access
  check extracts attachments again for each reader profile. If the folder
  has many PDF or Office files, you may need to raise
  [`--timeout`](../cli.md#sync-sources) on `writer sync`.
- fyrr considers up to eight named file parts in message order, including
  inline files. It skips attached messages and encrypted containers. It
  does not open external links.
- The [message size limit](#limits) bounds transfer decoding. The decoded files
  together must fit `writer.document_max_bytes`. At the first file that
  crosses this limit, extraction stops. The subject, body and attachment
  text together have the same limit. The body takes priority. A file whose
  text does not fit is skipped in full.
- Unsupported, empty, encrypted, damaged or timed-out files add no text.
  The message and its other readable files remain searchable. If the
  document parser cannot start, the sync fails. Check the `documents` extra.

The attachments share the message's readers. With `sync`, the primary
login and each reader must see the indexed revision, including the bytes
of the indexed attachments. A reader who loses mailbox access loses the
message and all its attachments after the next permissions sync and commit.
Replacing or removing a file updates the whole message on the next content
sync. Turning the option off removes attachment text the same way.

## Limits

- A message over 16 MiB with its attachments goes into quarantine.
- The limit is 100,000 documents (`document_limit`). With `mailboxes`, a read
  can make up to 10,000 IMAP requests after login (`request_limit`), including
  checks for reader profiles. The first import needs one download per message.
  [Split large sources](README.md#what-every-connector-does) by folder or use
  `mailbox` for one large folder.

## Synchronized access

Use this only when your server can give several people a password of their own **for the
same login**, and take one back without the others. Another login never matches, even when
it sees the same messages.

First [set up `sync`](access.md#set-it-up). Then add a profile for each person:

```toml
[[sources.settings.profiles]]
user_id = "alice"
username = "ops@example.org"
password = { env = "FYRR_IMAP_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:imap-ops:alice` to Alice.
Remember that such a password may open the whole mailbox, not only this folder.
