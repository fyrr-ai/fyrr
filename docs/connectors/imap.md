# IMAP connector

> **In short**
>
> - **Reads** the messages of one folder on an IMAP server, without marking them as read.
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

Each message is one document. It holds the subject, or `(No subject)`, and the text of the
message. A message may have a plain and an HTML version: the plain one is read. Of several
texts in a row, such as one before and one after an attachment, only the first is read.

| Field | Value |
| --- | --- |
| `source_type` | `imap-message` |

The ID contains the login, the server and the folder, so readers can see them. When the
server creates the folder anew, its messages get new IDs. A message that cannot be decoded
goes into quarantine.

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
