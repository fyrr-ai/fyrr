# Outlook connector

One source reads [messages in one Microsoft Graph mail folder](https://learn.microsoft.com/en-us/graph/api/user-list-messages?view=graph-rest-1.0).
It checks the folder ID and each message's `parentFolderId` under the same
explicit mailbox for every account. It does not traverse subfolders or fetch attachments,
calendar events or other messages in a conversation.

**Every fixed reader can read every indexed message**, including quoted
replies and forwarded content in its body. Use a folder intended for this
audience. Outlook permissions and changes to mailbox membership do not
control fixed access. Use [synchronized access](#synchronized-access)
to check each reader's mailbox access.

## Setup

1. Obtain a Graph access token with [Mail.Read](https://learn.microsoft.com/en-us/graph/permissions-reference#mailread)
   for the mailbox. For delegated access to shared mail use `Mail.Read.Shared`
   and grant the signed-in user access. Application `Mail.Read` can read all
   mailboxes by default. Restrict its access in Exchange. `Mail.ReadBasic`
   excludes message bodies.
2. Set `FYRR_OUTLOOK_TOKEN` in the writer's environment. Supply a fresh token
   before expiry and restart the writer to pick it up. The connector does
   not refresh tokens. The default `settings.api_endpoint` is
   `https://graph.microsoft.com`. Any replacement origin receives all tokens.
   Use HTTPS. Plain HTTP is restricted to loopback tests.
3. Set `mailbox_id` to the mailbox user's Microsoft Entra object UUID or
   the 16-digit hexadecimal ID of a personal Microsoft account. For your
   own mailbox, use the `id` returned by `GET /v1.0/me?$select=id` with
   delegated `User.Read` during setup. The connector always uses an explicit
   account ID.
   Copy the case-sensitive `id` from the [folder response](https://learn.microsoft.com/en-us/graph/api/mailfolder-get?view=graph-rest-1.0)
   into `folder_id`. For the inbox, request
   `GET /v1.0/users/{mailbox_id}/mailFolders/inbox?$select=id` and use the
   returned ID. Display names and aliases such as `inbox` cannot be compared
   to message parent IDs.

See [shared configuration](README.md#shared-configuration) for installation
and sync intervals.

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

## Documents and IDs

Each `outlook-message` contains the subject (or `(No subject)`) and body.
The connector requests plain text and extracts text if Graph returns HTML.
Metadata includes the Outlook web link and last modification time.
Sender and recipient fields are outside the projection.

The root ID is `outlook:<lowercase mailbox ID>:<immutable message ID>`.
Every page requests [immutable IDs](https://learn.microsoft.com/en-us/graph/outlook-immutable-id).
These preserve case and survive moves within the mailbox. Moving to an
archive mailbox or exporting and reimporting a message can change its ID.

## Visibility and deletion

The connector checks `isHidden` before listing a folder. A hidden folder
yields no messages. Each page requests up to 25 messages and expands
[legacy extended properties](https://learn.microsoft.com/en-us/graph/api/singlevaluelegacyextendedproperty-get?view=graph-rest-1.0).
The connector skips drafts, hidden items (`PidTagAttributeHidden`), private
items (`PidLidPrivate`) and messages with personal, private or confidential
sensitivity (`PidTagSensitivity`). Graph may leave out the collection if
a message has none of the requested properties. The connector therefore
also requests the message class
([`PidTagMessageClass`](https://learn.microsoft.com/en-us/office/client-developer/outlook/mapi/pidtagmessageclass-canonical-property)),
which every message must have. Its value does not affect visibility.
A collection without any of the three flags means none is set. A missing
or incomplete collection on a non-draft, a malformed flag or a folder
mismatch stops the scan. These checks do not enforce Microsoft Purview
sensitivity labels.

If mail arrives during a scan, Graph repeats a message on the next page. The
connector reads it once.

Messages that move out of scope, become hidden or are deleted leave the
index after two complete scans miss them and the writer
commits. A failed primary scan leaves prior grants in place.

## Synchronized access

Use the [delegated profile configuration](onedrive.md#delegated-access-checks)
with `type = "outlook"`, the mailbox and folder above, and the mail read
privileges in [Setup](#setup). Each delegated token must prove its enabled
Entra user ID via `GET /v1.0/me?$select=id,accountEnabled`. Map that user
to `usr:graph:<host>:<user-id>`. Use fixed readers for personal accounts.

Two permission scans must agree. Each reader needs a complete scan of the
same folder with the same message ID, `changeKey`, metadata and indexed text
as the primary account and the index. A new `changeKey` requires fresh proof
even if the text is unchanged. An incomplete or denied delegated read
excludes that reader. A successful permissions sync and commit can revoke
access before the next content sync.
