# Google Chat connector

> **In short**
>
> - **Reads** the text messages and replies in one named space that keeps its history.
> - **Leaves out** direct messages, group chats, private messages, cards, attachments and reactions.
> - **Needs** a user in the space, through delegation (needs v0.3.0) or a user token.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Turn on the Google Chat API, and get a user OAuth token with
   [`chat.spaces.readonly`](https://developers.google.com/workspace/chat/api/reference/rest/v1/spaces/get)
   and
   [`chat.messages.readonly`](https://developers.google.com/workspace/chat/api/reference/rest/v1/spaces.messages/list).
   The user must be in the space. Put the token into `FYRR_GOOGLE_CHAT_TOKEN` in the
   writer's environment.
2. Copy the ID that follows `spaces/` in the space's resource name. It must be a [named
   space](https://developers.google.com/workspace/chat/api/reference/rest/v1/spaces) with
   history turned on.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "team-chat"
type = "google-chat"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_GOOGLE_CHAT_TOKEN" }

[sources.scope]
space_id = "AAAAAAAAAAA"
```

Pasted tokens expire. To [replace the token](../cli.md#replace-a-google-access-token),
map `FYRR_GOOGLE_CHAT_TOKEN = "team-chat"` under `[writer.credentials]` and run
`fyrr writer credential --name team-chat --from-env FYRR_GOOGLE_CHAT_TOKEN`.

## Automatic renewal for content (needs v0.3.0)

Have a Workspace administrator grant
[domain-wide delegation](https://developers.google.com/workspace/chat/authenticate-authorize-chat-user)
for `https://www.googleapis.com/auth/chat.spaces.readonly` and
`https://www.googleapis.com/auth/chat.messages.readonly`. Set `subject` to the
address of a Workspace user in the space.

Put the [JSON key](https://developers.google.com/workspace/guides/create-credentials)
in `FYRR_GOOGLE_CHAT_KEY`. Under `[sources.settings]`, replace `access_token` with
`service_account = { env = "FYRR_GOOGLE_CHAT_KEY" }`. Add `subject = "member@example.org"`.
Keep the default API endpoint. The writer renews the token during the scan.

## Documents

Each message with text is one document with the ID `google-chat:<space-id>:<message-id>`.
It holds the space's name and the message.

| Field | Value |
| --- | --- |
| `source_type` | `google-chat-message` |
| `project` | The space ID |
| `updated_at` | When the message was last edited, or else sent |

- A message that is deleted or becomes private is removed with the next successful sync
  and commit.
- Messages from people whom the token's user has blocked can be included.
- The link of a search result leads to Google's API, not to the chat.

## Limits

- **Turning the space's history off stops every run.** Messages that fyrr already has stay
  searchable, and with `sync` nobody loses their rights any more until history is on
  again.
- A space can have up to 100,000 messages, counting the ones that are left out. Google
  Chat has a [quota for each minute](README.md#what-every-connector-does).

## Synchronized access

Even with a service account, [replace each personal token](../cli.md#replace-a-google-access-token) before it expires.

First [set up `sync`](access.md#set-it-up). Each person needs a user OAuth token of their
own, with the same two scopes:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GOOGLE_CHAT_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:team-chat:alice` to Alice.
