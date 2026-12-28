# Shortcut (needs v0.3.0)

> **In short**
>
> - **Reads** the stories and epics of one workspace with their comments.
> - **Leaves out** archived items unless you ask for them, and tasks, files,
>   documents, iterations and objectives.
> - **Needs** a Shortcut API token for REST API v4 with only the `read` scope.
> - **Refuses `sync`**, because the API does not say who may read a story.
> - **Tested** against a simulation only. We have not checked a real workspace.
>   [Start with test data](README.md#all-connectors).

The connector uses [REST API v4](https://developer.shortcut.com/api/rest/v4).
Shortcut calls it a beta that may still change in incompatible ways. If an answer
has a form that the connector does not know, the sync fails and keeps what is
already indexed.

## Setup

1. Open [API Tokens](https://app.shortcut.com/settings/account/api-tokens) in
   Shortcut. Create a token for API v4 with only the `read` scope. A token for v3
   does not work. The start of a v4 token names its scopes: `sct_r_` can only read.
2. Put it into `FYRR_SHORTCUT_TOKEN` in the writer's environment.
3. Find the name of the workspace in the address of any story:
   `https://app.shortcut.com/<workspace>/story/123`.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "shortcut"
type = "shortcut"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
api_token = { env = "FYRR_SHORTCUT_TOKEN" }

[sources.scope]
workspace = "acme"
```

- Everybody in `readers` finds every story and epic that the token can see.
- Set `include_archived = true` under `[sources.scope]` to index archived items too.

## Documents

Each story and each epic is one document with the ID
`shortcut:<workspace>:story:<number>` or `shortcut:<workspace>:epic:<number>`. It
starts with the name and the description. Each comment follows as its own section
with a link to it. Deleted and blank comments are left out. The API lists comments
without their author and time.

| Field | Value |
| --- | --- |
| `source_type` | `shortcut-story` or `shortcut-epic` |
| `source_uri` | The link to the item in Shortcut |
| `project` | The workspace |
| `status` | The workflow state |
| `author` | The requester |
| `updated_at` | The last change of the item (`updated_at`) |

If an item with its comments is too large, it goes into
[quarantine](../architecture.md#terms).

## Changes, deletions and requests

| What | How the connector finds it |
| --- | --- |
| A new or changed story, or a comment on it | `GET /api/v4/<workspace>/stories` lists all stories with their comments. |
| A new or changed epic, or a comment on it | `GET /api/v4/<workspace>/epics` lists all epics with their comments. |
| A deleted or archived item | It is missing from two complete lists. |

- A sync reads both lists in full and publishes only what changed. It costs one request
  for the workspace and one for every 100 stories and every 100 epics. An unchanged
  workspace with 5,000 stories and 200 epics costs 53 requests.
- If a list shows only some comments of an item, the connector reads them from
  `/stories/<number>/comments` or `/epics/<number>/comments`. That adds one request for
  every 100 comments of this item to each content sync.
- If an item is missing, the connector reads both lists again before it deletes the item.
  The daily `reconcile` run always reads them twice.
- A list that ends early, has fewer items than it announces or belongs to another
  workspace fails the sync. So does an item or comment that lacks its ID, text, link
  or whether it is archived or deleted. Nothing is deleted then. If somebody deletes,
  archives or edits an item during the read, this sync can fail too, and the next one
  picks it up.
- Shortcut limits the requests per minute of each token and of all tokens of one member.
  The connector waits when it reaches a limit.
- The [common limits](README.md#what-every-connector-does) apply. A page of 100 items
  whose answer is too large fails the sync.

## Check with a real workspace

1. Create a free workspace. Add a story and an epic, and comment on both.
2. Run `fyrr writer sync shortcut && fyrr writer commit`. Search for a word from each
   comment and open the link of the hit.
3. Change one comment and archive the story. Sync and commit again. The new text is found,
   and the story is gone.
4. Sync once more. It reports no changes.
