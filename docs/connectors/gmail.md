# Gmail connector

One source reads messages carrying one label in one Gmail account.
[Labels can differ within a thread](https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.messages/list).
The connector checks each message separately and skips drafts, spam and
trash. It never requests whole threads or downloads separate attachments.

**Every fixed reader can read every indexed message**, including quoted
replies and forwarded text in its body. Use a label intended for this
audience. In fixed mode, losing mailbox access does not revoke a reader
in fyrr.

## Setup

1. Enable the Gmail API and obtain an OAuth access token for the selected
   account with the [`gmail.readonly` scope](https://developers.google.com/workspace/gmail/api/auth/scopes).
   The token can read the entire mailbox. The connector applies the label
   restriction.
2. Set `FYRR_GMAIL_TOKEN` in the writer's environment. Supply a fresh token
   before expiry and restart the writer to pick it up. The connector does
   not refresh tokens. The default `settings.api_endpoint` is
   `https://gmail.googleapis.com`. Any replacement origin receives the token.
3. Set `account` to the primary email address from the
   [Gmail profile](https://developers.google.com/workspace/gmail/api/reference/rest/v1/users/getProfile).
   Copy the case-sensitive `id` from the
   [label list](https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.labels/list)
   into `label_id`. For the inbox use `INBOX`. The connector rejects `DRAFT`,
   `SPAM` and `TRASH` as source labels.

See [shared configuration](README.md#shared-configuration) for installation
and sync intervals.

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

## Documents and deletions

Each `gmail-message` contains the subject (or `(No subject)`) and one
inline body. The connector prefers plain text in multipart alternatives
and extracts text from HTML without loading linked resources. It skips
attachments and uses just the subject when no inline text is available.
The scan fails if a nonempty body is missing data, the base64url encoding
is invalid or the decoded byte count differs from the declared size.
If the complete body is not UTF-8 or its HTML leaves a hidden element
open, the connector quarantines that message and continues the scan.
Its ID stays in the listing, but the message is excluded from search
and synchronized grants.

Metadata includes a Gmail link and the message's
[`internalDate`](https://developers.google.com/workspace/gmail/api/reference/rest/v1/users.messages)
as `updated_at`. The root ID is `gmail:<lowercase account>:<message ID>`.

Use a small, dedicated label of at most about **1,000 messages**. Avoid a
busy `INBOX`. Gmail allows each user
[6,000 quota units per minute](https://developers.google.com/workspace/gmail/api/guides/quotas)
and a full message costs 60, so one pass reads about 100 messages per
minute. When the quota is used up, Gmail answers 403 with the reason
`userRateLimitExceeded` or `rateLimitExceeded`. With fixed readers the
connector [waits for it](README.md#shared-configuration). Any other 403
fails the scan.

A pass over 1,000 messages takes about 11 minutes. Reconciliation and a
content sync with a pending deletion make two passes. `fyrr writer sync` and
`fyrr writer serve` stop a worker after `--timeout`, by default 10 minutes,
enough to read about 900 messages in all passes together. A stopped run
starts again from the first message. Raise `--timeout` for a label of more
than about 200 messages.

Each pass with one token also has a limit of 10,000 HTTP requests,
including retries. It checks the account and label, lists IDs in pages of
up to 100 and reads each full message. An empty label still takes one list
request after the two checks.

The scan fails if it exceeds the request limit, the label is missing, the
account or message does not match, an ID repeats or a page is malformed. Pagination
follows the returned page tokens. The result count is an estimate. An empty
label needs an explicit zero estimate and no continuation. Content sync
deletes missing messages only after two scans agree on the remaining IDs.
Reconciliation also checks the listing twice.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration).
Keep the primary token. Add one profile per reader, each with a unique
stable ID, a separate environment variable and a distinct OAuth token.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GMAIL_ALICE" }
```

Link `usr:profile:gmail-ops:alice` to Alice in the directory. Every token must
read the **same mailbox** via `users/me`. The connector checks the primary
address from the profile before reading the label with each token. A reader's
own mailbox with an identically named label grants nothing.

The mailbox profile identifies the mailbox, not the person holding the token.
The operator must verify that the credential represents the linked reader's
own access. Never assign copies of the mailbox owner's credentials to readers.
If you cannot obtain reader-specific credentials, use fixed readers with
an explicitly approved audience.

With profiles, permissions and members each make two passes over the primary
and reader mailboxes. Both passes must agree. The connector does not wait for
a used-up quota here, and all tokens for one mailbox from one Google Cloud
project share it. Keep the label to about 10 messages with one reader profile
or 5 with three, so that a content sync, a permissions and a members run fit
into one minute. Each grant requires the same
message text and metadata for the reader, the primary token and the indexed
revision. A failed reader scan excludes that reader from the whole result.
Only readers with a matching message appear as members. An empty profile
list revokes all grants on the next successful permission sync. If the
primary scan fails, existing grants stay frozen. Even readers who lost
mailbox access can retain access in fyrr until a permission sync succeeds.
