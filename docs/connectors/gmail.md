# Gmail connector

> **In short**
>
> - **Reads** the messages with one label in one Gmail account.
> - **Indexes** the subject and body. You can also search for senders, recipients
>   and sent dates (needs v0.3.0).
> - **Leaves out** drafts, spam, trash and attachments.
> - **Needs** an OAuth access token with `gmail.readonly`. Such a token can read the whole
>   mailbox; the connector keeps to the label.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles), and suit only
>   very [small labels](#limits).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Make a label for the messages that fyrr may read. Keep it small, at most about 1,000
   messages.
2. Turn on the Gmail API, and get an OAuth access token for the account with the
   [`gmail.readonly`
   scope](https://developers.google.com/workspace/gmail/api/auth/scopes). Put it into
   `FYRR_GMAIL_TOKEN` in the writer's environment. The connector does not renew it:
   replace it before it expires, and restart the writer.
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

## Documents

Each message is one document with the ID `gmail:<account>:<message-id>`.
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

## Limits

Gmail allows each user [6,000 quota units a
minute](https://developers.google.com/workspace/gmail/api/guides/quotas), and one message
costs 60. So the connector reads about 100 messages a minute.

- **With `fixed`**, it waits for the quota. Reading 1,000 messages once takes about 11
  minutes, and some runs read them twice. A run is stopped after `--timeout`, by default
  10 minutes, and starts again from the first message. Raise `--timeout` for a label of
  more than about 200 messages.
- **With `sync`**, it cannot wait, because that would hold up the rights of the other
  readers. All tokens for one mailbox from one Google Cloud project share the quota. Keep
  the label to about 10 messages for one reader, or 5 for three.

## Synchronized access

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
