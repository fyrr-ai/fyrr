# IMAP connector

> **In short**
>
> - **Reads** the messages of one folder on an IMAP server, without marking them as read.
> - **Indexes** the subject and body. You can also search for senders, recipients
>   and sent dates (needs v0.3.0).
> - **Leaves out** drafts, messages flagged as deleted, attachments and subfolders.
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
  double quotes or backslashes do not work. Use one source for each folder.

Readers also get the replies and forwarded mail quoted in a message.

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

Mail that arrives during a run is picked up by the next one.

## Limits

- **Every scan downloads every message whole**, attachments included. Use a small folder.
- A message over 16 MiB with its attachments goes into quarantine.
- A folder can have up to 100,000 messages.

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
