# Discourse connector

> **In short**
>
> - **Reads** posts and replies in selected topics, selected categories or a whole
>   Discourse forum, including one that requires login.
> - **Leaves out** private messages, hidden and deleted posts, whispers, moderation
>   notes and attachments.
> - **Needs** no credential for `discourse`, or a [read-only key](#forums-that-require-login)
>   for `discourse-api` (needs v0.3.0).
> - **Rights with `sync`** come from [public pages](#synchronized-access) with
>   `discourse`. The API key works only with `fixed`.

## Setup

For a public forum, use `discourse` without login fields.

1. Choose topics or [categories](#categories) that you can open while signed out.
2. For individual topics, copy the topic ID from the URL. In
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
- **`topic_ids`** holds 1 to 256 topics. Set exactly one of `topic_ids` and `categories`.

## Forums that require login

Use `discourse-api` with `permissions = "fixed"` (needs v0.3.0).
**Everybody in `readers` sees everything the account can open within the
selected scope.** fyrr does not check each reader's Discourse groups.
`fyrr config check --no-env` rejects `sync` for this provider.

1. Choose a dedicated account without administrator or moderator rights.
   Grant it access only to the categories you want to share.
2. Ask the forum administrator to [create an API key](https://meta.discourse.org/t/create-and-configure-an-api-key/230124).
   Choose **Single User**, select that account and set **Scope** to **Read-only**.
   Never use an administrator's key or an **All Users** key.
3. Put the key in the writer's environment. Only its variable name goes in
   `fyrr.toml`. Use the account's username for `api_username`.

```toml
[[sources]]
id = "internal-forum"
type = "discourse-api"
permissions = "fixed"
readers = ["grp:research"]

[sources.settings]
api_endpoint = "https://forum.example.org"
api_username = "forum_reader"
api_key = { env = "FYRR_DISCOURSE_KEY" }

[sources.scope]
categories = ["docs/internal"]
```

You can also select `topic_ids`. Both providers use the same post IDs with
either scope. Each authenticated walk sends `Api-Key` and `Api-Username` as
headers and checks the account and read-only scope at `/session/current.json`
and `/session/scopes.json`. Discourse does not report whether the key is
bound to one user in those responses. Check **Single User** when creating it.

## Categories

To pick up new topics on every run, replace the scope above with one of these
choices (needs v0.3.0).

```toml
[sources.scope]
categories = ["*"]  # all unrestricted categories
```

```toml
[sources.scope]
categories = ["support", "docs/internal"]
```

Use up to 256 unique paths. Copy the slugs between `/c/` and the category number
in the URL. For example, `/c/docs/internal/42` gives `docs/internal`. Copy each
segment exactly as it appears in the URL. Discourse can percent-encode non-ASCII
text (`%E6%B5%8B`) or use `<id>-category` for an empty slug (`5-category`).

- `["*"]` skips every category marked `read_restricted` and its entire
  subtree, even when the API user can read it. It includes unrestricted
  Uncategorized posts even when that category is absent from the list.
- Naming an unrestricted category includes its unrestricted subcategories.
  Name a restricted child by its full path, such as `docs/internal`.
- With `discourse-api`, naming a restricted category includes all its
  subcategories that the account can read, including restricted ones.
  With `discourse`, each restricted category must be named separately and
  visible while signed out.

If any path is unknown or a category lacks a valid `read_restricted` flag,
the scan fails.

Each walk reads the category tree and pages through all posts the forum lists,
even for a single category. At 50 posts per page, 18,000 posts take about 360
requests plus the category list and a final empty page. At Discourse's
[default limit](https://meta.discourse.org/t/available-settings-for-global-rate-limits-and-throttling/78612)
of 60 authenticated requests per minute, allow about six minutes per walk.

A post that leaves the selection, for example when its topic moves to a
restricted category, is removed only after two complete walks miss it.
A failed, truncated or unexpectedly empty listing deletes nothing.

## Documents

Each post is one document with the ID `discourse:post:<id>`. It holds the topic's title and
the post's text, quotes included.

| Field | Value |
| --- | --- |
| `source_type` | `discourse-post` |
| `updated_at` | When the post last changed |

## Login failures

An authenticated walk stops on a failed request. It follows no redirects,
never retries anonymously and confirms no deletions on failure.

| Code | What to check |
| --- | --- |
| `http_failure` | Discourse refused a request (including 401 or 403) or redirected it. Check the key, username and forum origin. |
| `discourse_login_invalid` | Check the key format, the signed-in username, staff status and read-only scope. |
| `response_invalid` | The server returned invalid JSON, for example an HTML login page. |
| `transport_failure` | The connection failed. Check connectivity to the forum. |

## Limits

An unreadable post or topic goes into quarantine (needs v0.3.0). The next run tries
it again even if it has not changed. The scan fails if every item goes into quarantine.
This includes posts whose text exceeds `writer.document_max_bytes` or that cannot
fit in `writer.commit.group_max_bytes` after encoding and allowing space for each chunk
and its vectors. A truncated or contradictory list also stops the scan, even for a
hidden topic.

With anonymous `topic_ids`, fyrr can still publish posts from other topics when a whole topic
is unavailable. It cannot tell which posts belong to that topic from their IDs alone,
so it waits to delete posts until it can list every topic. Remove private or deleted
topics from `topic_ids` to let deletions resume.

With `fixed`, readers keep the last good version. With `sync`, the next
[permissions run](access.md#what-readers-see-when-something-changes) hides it until
access to the current version is confirmed.

## Synchronized access

With `sync`, fyrr checks that anybody can read the posts, and you decide who finds them:

1. [Set up `sync`](access.md#set-it-up) in a new source: the encryption key, the mode and both
   intervals, without `readers`.
2. Add `usr:public:forum` to the `readers` of each API key, or to
   `identity.stdio_readers`, that may find them. The last part is the source's `id`. **For
   people who sign in, use `fixed` instead.** A directory snapshot can link this account
   to one person only: linked to several, it gives access to none of them.

All of them see the same posts.
