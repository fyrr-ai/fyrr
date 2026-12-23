# Trello connector

> **In short**
>
> - Reads visible open cards on one open board.
> - Every fixed reader can search every indexed card.

## Setup

1. Obtain a [Trello API key and a token with read scope](https://developer.atlassian.com/cloud/trello/guides/rest-api/authorization/).
   Use an account with access to the intended board. Set both variables
   in the writer's environment. The connector sends both credentials in
   the authorization header and does not refresh them.
2. Copy the full board `id` from [the board resource](https://developer.atlassian.com/cloud/trello/guides/rest-api/object-definitions/).
   Use its 24 lowercase hexadecimal digits. A board URL contains a short link.
3. Choose fixed readers authorized to see all cards on the board. Changing
   board membership does not revoke fixed access in fyrr.

## Configuration

Install the `trello` extra as described in [shared configuration](README.md#shared-configuration).
`settings.api_endpoint` defaults to `https://api.trello.com`. Use only a trusted
HTTPS origin for overrides. It receives the service account and personal
credentials.

```toml
[[sources]]
id = "trello-delivery"
type = "trello"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
api_key = { env = "FYRR_TRELLO_KEY" }
token = { env = "FYRR_TRELLO_TOKEN" }

[sources.scope]
board_id = "5abbe4b7ddc1b351ef961414"
```

## Documents and limits

Each `trello-card` has the root ID `trello:card:<card-id>`. The card name
precedes its Markdown description. The API also creates cards without a name:
such a card is titled `Card <short link>`, or `Card <card-id>` if it has no
short link. The board ID becomes `project` and the last activity time becomes
`updated_at`. Comments, checklists, members and attachment contents are
excluded.

The [visible filter](https://developer.atlassian.com/cloud/trello/guides/rest-api/nested-resources/)
excludes cards in archived lists. Each pass reads the board and, if open,
its visible cards. The connector rejects responses of 1,000 cards or more
because it cannot confirm the list is complete. A pagination link, a partial
response, a duplicate card ID or a card from another board also fails the
scan. Deletion requires two complete scans that both miss the card and
a writer commit. A closed board counts as an empty set. A failed board read
can leave previously indexed content searchable.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the service
account credentials. Add up to 64 profiles with unique, stable user IDs.
Use a separate API key and read token for each account, including the service
account. Both environment references and values must be distinct.

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_key = { env = "FYRR_TRELLO_ALICE_KEY" }
token = { env = "FYRR_TRELLO_ALICE_TOKEN" }
```

Verify who owns each token before linking a profile to a directory user.
For this source, link `usr:profile:trello-delivery:alice` to Alice. An
incorrect link can expose cards to the wrong reader.

Permission and member runs check the service account and each available
profile twice. The grants must agree across passes. A reader gets only
cards whose indexed text and metadata match both the service account's
view and the published revision. Only readers with at least one match
appear as members.

A missing credential or failed personal scan excludes that reader from
the entire pass. An empty profile list grants nobody access. A successful
permission sync and commit can revoke access before content deletion.
A failed service account scan, conflicting credentials or inconsistent
grants can leave previous permissions in effect.
