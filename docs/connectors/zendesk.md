# Zendesk connector

> **In short**
>
> - **Reads** public Help Center articles in one language, from all or selected sections,
>   or public replies from all or selected support tickets.
> - **Leaves out** drafts, articles limited to certain users, internal notes, private tickets
>   and attachments.
> - **Needs** nothing for articles, an agent's OAuth token for selected tickets, or an
>   administrator's token for all tickets.
> - **Rights with `sync`** come from public pages for articles, and from
>   [reader profiles](access.md#reader-profiles) for selected tickets. All tickets require `fixed`.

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

`ticket_ids` holds 1 to 64 tickets. The daily check reads a real public Help Center.
**Tickets have only been tested with simulated responses.** We have not read tickets
from a real Zendesk account.

### All support tickets

**Everybody in `readers` sees the subjects, states and public replies to all customers.**
In Zendesk, *public* means the customer can see the reply. It can contain personal data.
Limit `readers` to people allowed to read every customer's tickets.

Use the ticket configuration above with an administrator's OAuth token and
`permissions = "fixed"`. Replace the entire scope with the following table (needs v0.3.0).

```toml
[sources.scope]
tickets = ["*"]
# since_days = 30
```

An ordinary agent cannot run the [incremental ticket export](https://developer.zendesk.com/api-reference/ticketing/ticket-management/incremental_exports/).
In the full build, `fyrr config check` rejects `tickets = ["*"]` with `permissions = "sync"`.
The connector also rejects this combination before making a request.

The export includes closed and archived tickets and tickets handled by AI agents.
If you have more than 100,000 tickets, start with `since_days = 30` and shorten the period until the result fits.
This sets the initial export start time (1 to 365 days ago). Older tickets can enter
when updated. Tickets do not expire as they age. Changing the setting restarts the export.

With 100,000 public tickets and one page of comments each, the first import takes
100 export requests of 1,000 tickets plus 100,000 comment requests. At 400 requests
per minute that is about **4 hours 10 minutes** before network and indexing time.
The export itself allows 10 requests per minute. Each additional page of 100 comments
costs another request.

Run `fyrr writer sync support-tickets` repeatedly. The connector saves each finished
page and reserves one export request and one comment request per ticket for the next
page. At nine full pages per run, the example needs 12 runs. If a page takes longer
than the default 10 minutes, increase `--timeout`. After an interruption repeat the
command without `--full`. Commit with `fyrr writer commit` to publish the changes.

### When replies disappear

Zendesk leaves the most recent minute out of the export. Once a change appears, the
next content sync reads that ticket's comments again or removes a deleted ticket.
A commit publishes the result. A quiet run between scheduled checks makes one export
request and no comment requests.

We have not confirmed whether Zendesk always exports a ticket when a reply is redacted
or made private. After the initial export, the connector rechecks up to 1,000 indexed
tickets at a time. It starts a new group at most once every 15 minutes. A full
group normally adds 10 ticket lookups and, with one page per ticket, 1,000 comment
requests. Missing IDs need a second lookup.

If a page exceeds the [response limit](README.md#what-every-connector-does), the
connector retries from the same position with half as many tickets or comments.
It also splits large ticket lookups. Each attempt counts toward the 10,000 requests
per run. If a single comment exceeds the limit, the sync continues and the next
commit removes that ticket from search.

If the run uses up its requests, repeat the sync without `--full`. The connector
retries an unfinished export page from the same position with fewer tickets.
An unfinished scheduled check stays due. It resumes at the first unchecked ID.
Both can reread tickets. If even one ticket needs more requests than a full run
allows, the sync fails with `request_limit`.

If a single ticket exceeds the limit in an export or lookup, the run fails with
`response_limit` and keeps the last saved position. The error does not identify the
ticket. Until it fits, the export or scheduled check cannot get past it. Readers
may still find other deleted tickets and replies that have since become private.
Find the oversized ticket in Zendesk, reduce its size and repeat the sync and commit.

At 400 requests per minute, each group takes about 2.5 minutes. The scheduler waits
another 15 minutes by default (`intervals.content`) after each run finishes. For
100,000 tickets, 100 runs at about 17.5 minutes each take **about 29 hours**.
Slower or failed runs extend that window. Until the check and commit, readers may
still see the previous text.

## Documents

With `tickets = ["*"]`, one ticket is one `zendesk:ticket:<id>` document. Its first
section is the subject, followed by one section per nonempty public reply. A ticket
with no public comments is left out. The next commit removes the whole ticket if
the subject or a public reply contains a NUL character, the ticket exceeds the
writer's size limits, or a comments page exceeds the
[response limit](README.md#what-every-connector-does) even at one comment per page.
This keeps old replies out of search.
The ticket can return when the export includes it again and it fits the limits.

The table shows articles and `ticket_ids`.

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

With `fixed`, readers find a restricted article or a removed reply from `ticket_ids`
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

### Selected tickets with `sync`

First [set up `sync`](access.md#set-it-up). Each person needs an agent's OAuth token of
their own, with `tickets:read`:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_ZENDESK_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:support-tickets:alice` to Alice.
Each ticket and each reply is checked separately.
