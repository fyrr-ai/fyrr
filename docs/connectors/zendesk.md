# Zendesk connector

> **In short**
>
> - **Reads** public Help Center articles in one language, from all or selected sections,
>   or the public replies of selected support tickets.
> - **Leaves out** drafts, articles limited to certain users, internal notes, private tickets
>   and attachments.
> - **Needs** nothing for articles, and an agent's OAuth token for tickets.
> - **Rights with `sync`** come from public pages for articles, and from
>   [reader profiles](access.md#reader-profiles) for tickets.

Articles and tickets have different readers, so each needs a source of its own.

## Setup

### Help Center articles

1. Check that anonymous visitors can open the Help Center.
2. Open a section and look at its address. In `/hc/en-us/sections/123456-Getting-started`, the
   language is `en-us` and the section's ID is `123456`.
3. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "help-center"
type = "zendesk"
permissions = "fixed"
readers = ["grp:support"]

[sources.settings]
api_endpoint = "https://example.zendesk.com"

[sources.scope]
locale = "en-us"
sections = ["*"]
```

`sections = ["*"]` (needs v0.3.0) reads every public article in the chosen `locale`.
The next content sync picks up articles in new sections and subsections. A scan reads up
to 100 articles per request, so 5,000 articles take about 50 requests. If an article is
missing, a second scan confirms the deletion. A failed or incomplete scan deletes nothing.

To select 1 to 64 sections, replace `sections = ["*"]` with `section_ids = [123456, 789012]`.
List each subsection you want to include. **A wrong section ID gives no error**, because
Zendesk answers in the same way for a section that was deleted. Check that the articles arrive.

### Support tickets

1. Create an [OAuth token of an
   agent](https://developer.zendesk.com/api-reference/introduction/security-and-auth/)
   with the scope `tickets:read`. Put it into `FYRR_ZENDESK_ACCESS_TOKEN` in the writer's
   environment. The connector does not renew it.
2. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "support-tickets"
type = "zendesk"
permissions = "fixed"
readers = ["grp:ticket-reviewers"]

[sources.settings]
api_endpoint = "https://example.zendesk.com"
access_token = { env = "FYRR_ZENDESK_ACCESS_TOKEN" }

[sources.scope]
ticket_ids = [42, 43]
```

`ticket_ids` holds 1 to 64 tickets. The daily check reads public Help Center articles.
Ticket reads have only been tested with simulated responses.

**A public reply can contain a customer's data.** In Zendesk, *public* means that the
customer sees it, not that everybody may. With `fixed`, everybody in `readers` finds the
subjects, states and public replies of all the tickets.

## Documents

| | Article | Ticket | Public reply |
| --- | --- | --- | --- |
| ID | `zendesk:article:<locale>:<id>` | `zendesk:ticket:<id>` | `zendesk:ticket:<id>:comment:<id>` |
| Title | The article's title | Subject, or `Ticket #<id>` | The same as the ticket |
| Text | The article as plain text | Only the title | The reply |
| `source_type` | `zendesk-article` | `zendesk-ticket` | `zendesk-comment` |
| `project` | The section ID | The ticket ID | The ticket ID |
| `status` | Not set | The ticket's state | Not set |
| `updated_at` | When the article last changed | Not set | Not set |

An article keeps its ID when it moves to another selected section. A ticket's description
is not read, because it can hold an internal note. Its public replies are.

With `fixed`, readers find an article that became restricted, or a reply that was removed,
until two complete scans miss it.

## Synchronized access

### Articles with `sync`

With `sync`, fyrr checks that anybody can read the articles, and you decide who finds them:

1. [Set up `sync`](access.md#set-it-up) in a new source: the encryption key, the mode and both
   intervals, without `readers`.
2. Add `usr:public:help-center` to the `readers` of each API key, or to
   `identity.stdio_readers`, that may find them. The last part is the source's `id`. **For
   people who sign in, use `fixed` instead.** A directory snapshot can link this account
   to one person only: linked to several, it gives access to none of them.

All of them see the same articles. If the Help Center fails in both passes, nobody can read the
source until a later run succeeds.

### Tickets with `sync`

First [set up `sync`](access.md#set-it-up). Each person needs an agent's OAuth token of
their own, with `tickets:read`:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_ZENDESK_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:support-tickets:alice` to Alice.
Each ticket and each reply is checked separately.
