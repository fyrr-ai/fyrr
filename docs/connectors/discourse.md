# Discourse connector

> **In short**
>
> - **Reads** the opening post and the replies of the public topics you select on one
>   Discourse forum.
> - **Leaves out** hidden and deleted posts, whispers, moderation notes and attachments.
> - **Needs** no credential: it reads as an anonymous visitor.
> - **Rights with `sync`** come from [public pages](#synchronized-access).

## Setup

1. Choose topics that you can open while signed out.
2. Copy the topic ID from the URL. In
   `https://meta.discourse.org/t/fetch-all-posts-from-a-topic-using-the-api/260886/5` it is
   `260886`; the `5` is a post in the topic.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "forum"
type = "discourse"
permissions = "fixed"
readers = ["grp:research"]

[sources.settings]
api_endpoint = "https://meta.discourse.org"

[sources.scope]
topic_ids = [260886]
```

- **`api_endpoint`** is the HTTPS address of the forum, without a trailing slash.
- **`topic_ids`** holds 1 to 256 topics.

## Documents

Each post is one document with the ID `discourse:post:<id>`. It holds the topic's title and
the post's text, quotes included.

| Field | Value |
| --- | --- |
| `source_type` | `discourse-post` |
| `updated_at` | When the post last changed |

## Limits

**One topic that is not public stops the whole scan.** When a topic becomes private,
unlisted or deleted, take it out of `topic_ids`. With `fixed`, its old posts stay
searchable until the next successful sync and commit.

## Synchronized access

With `sync`, fyrr checks that anybody can read the posts, and you decide who finds them:

1. [Set up `sync`](access.md#set-it-up) in a new source: the encryption key, the mode and both
   intervals, without `readers`.
2. Add `usr:public:forum` to the `readers` of each API key, or to
   `identity.stdio_readers`, that may find them. The last part is the source's `id`. **For
   people who sign in, use `fixed` instead.** A directory snapshot can link this account
   to one person only: linked to several, it gives access to none of them.

All of them see the same posts. If one topic fails in both passes, nobody can read the source
until a later run succeeds.
