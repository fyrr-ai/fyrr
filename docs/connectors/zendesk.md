# Zendesk connector

Use a separate source for public Help Center articles or selected Support
tickets. These sources have different audiences and credentials. Neither
downloads attachments or follows links.

## Help Center setup

Use the brand's Zendesk HTTPS origin without a trailing slash. Open a
section in the Help Center. For a URL ending in
`/hc/en-us/sections/123456-Getting-started`, use `en-us` and `123456`.
Choose 1–64 distinct positive section IDs. List subsections separately.
See [shared configuration](README.md#shared-configuration) for installation
and sync intervals.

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
section_ids = [123456, 789012]
```

## Visibility and updates

The connector calls [List Articles in Section by Locale](https://developer.zendesk.com/api-reference/help_center/help-center-api/articles/#list-articles-in-section-by-locale)
anonymously. The Help Center must allow anonymous access. No API token
is required. Drafts and articles restricted by either `user_segment_id`
or `user_segment_ids` are skipped. **Every fixed reader can read every
indexed article.** Zendesk account and group changes do not update these
grants.

Each scan reads up to 100 articles per request using [cursor pagination](https://developer.zendesk.com/documentation/api-basics/pagination/paginating-through-lists-using-cursor-pagination/).
The document key contains the locale and article ID, so a move between
selected sections keeps the same key. Metadata includes the article URL,
section ID as `project`, and update time.

Missing visibility information, a section or locale mismatch, or invalid
pagination fails the content scan. A previously indexed article can remain visible
after it becomes restricted or is removed. Deletion requires two complete
scans that both leave it out.

A section that Zendesk does not find (HTTP 404 with `RecordNotFound`) has no
articles, and the other sections go on. Its articles leave the index like
removed ones. A mistyped section ID gets the same answer, so check that a new
section's articles arrive. Any other failure stops the scan.

## Support tickets

Use the account's Zendesk HTTPS origin and an
[agent OAuth token](https://developer.zendesk.com/api-reference/introduction/security-and-auth/)
with `tickets:read`. Set `FYRR_ZENDESK_ACCESS_TOKEN` on the writer and
rotate it externally. Select 1–64 unique positive IDs with
[Show Multiple Tickets](https://developer.zendesk.com/api-reference/ticketing/tickets/tickets/#show-multiple-tickets).
Do not combine `ticket_ids` with `locale` or `section_ids`.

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

**Public replies can contain customer data.** In Zendesk, public refers
to the requester’s conversation. Grant every fixed reader permission to
see all selected ticket subjects, statuses and public replies. Rights
and redactions do not propagate until the corresponding changes are
successfully indexed and published.

Only tickets with `is_public=true` and a matching public comment produce
a `zendesk:ticket:<id>` document with the subject and status. A null
or blank subject uses `Ticket #<id>`. The connector ignores the description
because it can contain an internal note. The connector
pages through [List Comments](https://developer.zendesk.com/api-reference/ticketing/tickets/ticket_comments/#list-comments)
and indexes each nonempty public `plain_body` under
`zendesk:ticket:<id>:comment:<comment_id>`. Both documents link to the
ticket and use its ID as the project. Deleted and entirely private tickets
are skipped. A missing visibility flag, conflicting comment ID or a ticket
marked public without any public comment fails the scan. In fixed mode,
removed replies and tickets can remain searchable
until two complete scans miss them and the writer publishes
the deletion.

## Synchronized access

For either source, set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Sync members and
permissions and commit after changing a binding. Only principals with
matching documents appear in the member snapshot.

**Help Center.** Explicitly link `usr:public:help-center` in the directory
for the example source. This principal represents an anonymous visitor.
The connector ignores profiles and sends no token. Two anonymous scans
must agree on grants for the indexed revisions. A failed anonymous read
proves no access, so two failures can revoke all article grants.

**Support tickets.** Keep the primary token for content. Add up to 64
profiles with distinct, stable IDs and separate agent OAuth tokens with
`tickets:read`. Verify who owns each token. Use distinct environment
variables and token values for all accounts.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_ZENDESK_ALICE" }
```

Explicitly link `usr:profile:support-tickets:alice` to Alice in the directory.
With profiles configured, permission and member runs read the selected
tickets and comments twice as the primary account and each reader. Each
ticket and reply is checked separately. The rendered text and metadata
must match the indexed revision. A new revision needs fresh proof. A
missing personal token or failed or partial personal read excludes that
reader from the whole source for that pass. No profiles means no grants.

A successful permission run can revoke access before content deletion.
A primary ticket read failure, duplicate token values or inconsistent
grants between passes stop the run and can leave previous grants in force.
