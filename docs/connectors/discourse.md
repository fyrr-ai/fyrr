# Discourse connector

Use `type = "discourse"` to index the opening post and replies in selected
public topics on one Discourse forum. The connector reads anonymously.
It never enumerates categories, follows links or downloads attachments.

## Setup

Choose topics you can open while signed out. Set `api_endpoint` to the
forum's HTTPS origin without a trailing slash. Enter 1 to 256 unique
positive integers in `topic_ids`. In a URL like
`https://meta.discourse.org/t/fetch-all-posts-from-a-topic-using-the-api/260886/5`,
`260886` identifies the topic and `5` identifies a post within it.

See [shared configuration](README.md#shared-configuration) for installation
and sync intervals.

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

## Readers and documents

**Every fixed reader can search every indexed post.** Use a forum that
serves public content to the writer's network. Requests carry no API key,
account credentials or session cookies.

Each regular post becomes a document keyed by its forum-wide post ID.
It includes the topic title, text extracted from the rendered HTML,
the post's update time and a link to the post. Quotes remain part of
the visible post. Hidden and deleted posts, whispers and moderation
actions are excluded.

## Scan limits

The connector takes the post IDs of a topic from the
[Discourse post stream](https://meta.discourse.org/t/260886) and fetches
remaining IDs in groups of up to 20. Each ID must occur exactly once
and belong to the requested topic. Gaps in post numbers are allowed.
A scan accepts up to 100,000 post IDs across all topics.

A private message, unlisted, deleted or inaccessible topic, incomplete
response or API error stops the scan. Earlier copies can remain searchable.
Content sync and reconciliation delete a post only after two
complete scans miss it. Remove a topic from the
scope if it is permanently inaccessible.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Explicitly link
`usr:public:forum` in the directory for the example source. This principal
represents an anonymous visitor and appears in the member snapshot only
when at least one post matches. Anyone linked to it can search every
confirmed public post in the source.

Two anonymous scans must agree on grants for the indexed revisions.
A changed post needs fresh proof. A failed anonymous read proves no
access, so two failures can revoke all public grants, even for topics
that are still accessible. If only one of the scans finds any post, the
run stops and can leave previous grants in force.
