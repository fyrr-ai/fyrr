# IMAP connector

One source reads the subject and inline body of messages in one IMAP
folder. It skips messages flagged as drafts or deleted. The connector uses
[EXAMINE and BODY.PEEK](https://www.rfc-editor.org/rfc/rfc3501.html#section-6.4.5)
to keep the folder read-only and preserve the unread state.

**Every fixed reader can read every indexed message**, including quoted
replies. Changing mail server permissions does not revoke fixed access. Use a
dedicated folder and a read-only account wherever possible. The login
and folder name appear in document IDs.

## Setup

1. Enable IMAP with implicit TLS on the mail server. Use a trusted hostname
   matching its certificate. The default port is 993. For a private CA, set
   `SSL_CERT_FILE` in the writer's environment to the trusted CA bundle.
2. Set `FYRR_IMAP_PASSWORD` in the writer's environment. Use an app password
   if required. The server must support IMAP `LOGIN` with ASCII credentials.
   OAuth-only accounts and STARTTLS are unsupported.
3. Set `mailbox` to the exact IMAP folder name in ASCII or modified UTF-7.
   Spaces are allowed. Double quotes and backslashes are unsupported.
   Subfolders require separate sources.

The base connector package includes IMAP. The optional `imap` extra adds
no dependencies. See
[shared configuration](README.md#shared-configuration) for sync intervals.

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

## Documents and deletions

Each `imap-message` uses the account, host, port, folder,
[UIDVALIDITY and UID](https://www.rfc-editor.org/rfc/rfc3501.html#section-2.3.1.1)
for identity. Recreating the folder with a new UIDVALIDITY produces new
IDs. The connector prefers plain text among MIME alternatives and extracts
text from HTML without fetching linked resources. It skips attachments,
named parts and nested messages. A missing subject becomes `(No subject)`.
If there is no inline text, only the subject is indexed.

If a complete fetch yields a message the connector cannot parse or decode,
it quarantines that message and keeps its ID in the listing. Other messages
still sync. A quarantined message cannot prove synchronized access, so a
permission sync and commit can revoke access to an older indexed copy.

The folder can be in use during a scan. Mail that arrives, is read or is
deleted meanwhile does not fail it. The next sync brings what this one missed.

Use a small folder. Each scan downloads whole messages, including bytes
of attachments and flagged messages. A message above 16 MiB including
attachments is quarantined, and each scan downloads its first 16 MiB.
A folder above 100,000 messages, a missing folder, an incomplete
fetch or an inconsistent UID list can fail the scan. Messages
removed from scope disappear after two complete scans miss them
and the writer commits. A failed scan cannot confirm deletion.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure the
[identity key and intervals](README.md#shared-configuration). Keep the
primary login and password. Add up to 64 profiles with unique, stable
user IDs. Use separate environment variables and distinct app passwords
for the primary connection and each reader.

```toml
[[sources.settings.profiles]]
user_id = "alice"
username = "ops@example.org"
password = { env = "FYRR_IMAP_ALICE" }
```

The login is part of the mailbox identity. Another login cannot match a
message, even with the same folder, UIDVALIDITY, UID and content. Use this
mode only if your server supports individually revocable credentials for
the same login. Verify who controls each credential before linking
`usr:profile:imap-ops:alice` to Alice in the directory. An app password may
give access to the entire account.

Permission and member runs make two passes and grant what both find. A reader must
see the same subject and rendered body as the primary and indexed revision.
Only readers with a match appear as members. Changed content needs fresh
proof. A missing password or failed personal scan excludes that reader
from the pass. An empty profile list grants nobody access. A successful
permission sync and commit can revoke access before deletion. A failed
primary read, reused credential or inconsistent grants can stop the run
and leave previous grants in effect.
