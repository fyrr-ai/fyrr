# ServiceNow connector

> **In short**
>
> - **Reads** either the published articles of one knowledge base, or the incidents you list
>   and their comments.
> - **Leaves out** work notes, attachments and the extra fields of article templates.
> - **Needs** the OAuth access token of an integration user.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create an integration user and get an OAuth access token for it. Put the token into
   `FYRR_SERVICENOW_ACCESS_TOKEN` in the writer's environment.
2. Give the user read access to the rows and fields that you want to index:

   | What you index | Table | Fields |
   | --- | --- | --- |
   | Articles | `kb_knowledge` | `sys_id`, `kb_knowledge_base`, `active`, `workflow_state`, `valid_to`, `short_description`, `text` |
   | Incidents | `incident` | `sys_id`, `number`, `short_description`, `description`, `state`, `comments` |
   | Comments of incidents | `sys_journal_field` | `sys_id`, `name`, `element_id`, `element`, `value` |

3. Copy the `sys_id` of the knowledge base, or of each incident. It has 32 characters.
4. Add the source, then [try it and publish it](README.md#add-a-source).

Articles of one knowledge base:

```toml
[[sources]]
id = "support-knowledge"
type = "servicenow"
permissions = "fixed"
readers = ["grp:support"]

[sources.settings]
api_endpoint = "https://example.service-now.com"
access_token = { env = "FYRR_SERVICENOW_ACCESS_TOKEN" }

[sources.scope]
knowledge_base_id = "0123456789abcdef0123456789abcdef"
```

Incidents need a source of their own. Replace the last table; `incident_ids` holds 1 to 64
incidents:

```toml
[sources.scope]
incident_ids = ["0123456789abcdef0123456789abcdef"]
```

The connector does not renew the token: replace it before it expires.

## Documents

| | Article | Incident | Comment |
| --- | --- | --- | --- |
| ID | `servicenow:<sys_id>` | `servicenow:incident:<sys_id>` | `servicenow:comment:<sys_id>` |
| Title | Short description | Number and short description | Number of the incident |
| Text | The article as plain text | Description | The comment |
| `source_type` | `servicenow-article` | `servicenow-incident` | `servicenow-comment` |
| `project` | The knowledge base | The incident | The incident |
| `status` | `published` | The state, as ServiceNow stores it | Not set |

- **Articles** are indexed while they are active and published, up to and including their
  [Valid
  to](https://www.servicenow.com/docs/r/servicenow-platform/knowledge-management/article-validity.html)
  date in UTC. An article without that date is left out.
- **Comments** are the ones that the customer sees. Each is a document of its own and links to
  the incident.

## Limits

An article, incident or comment with unreadable text goes into quarantine (needs
v0.3.0). The same applies if its text exceeds `writer.document_max_bytes` or the
document cannot fit in `writer.commit.group_max_bytes` after encoding and allowing
space for each chunk and its vectors. The next run tries it again even if it has
not changed. For a quarantined incident, fyrr lists the comment IDs without
requesting the text and quarantines those comments too.

If every document goes into quarantine, the scan fails without deleting old documents.
Gaps in the list also stop the scan. ServiceNow counts rows before applying
access rules, so a short page cannot tell fyrr which rows are missing.
Give the integration user access to every row the source selects.

With `fixed`, readers keep the last good version. With `sync`, the next
[permissions run](access.md#what-readers-see-when-something-changes) hides it until
access to the current version is confirmed.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a personal OAuth token:

```toml
[[sources.settings.profiles]]
user_id = "11111111111111111111111111111111"
access_token = { env = "FYRR_SERVICENOW_ALICE_TOKEN" }
```

`user_id` is the `sys_id` of the person's row in `sys_user`.
[Connect](access.md#connect-accounts-to-people)
`usr:profile:support-knowledge:11111111111111111111111111111111` to the person.

**Verify this on your own instance first.** fyrr's tests use an imitation of ServiceNow for
this part:

1. The integration user and each person can read their own row in `sys_user`, with `sys_id` and
   `active`. The connector asks for it with
   `sys_id=javascript:gs.getUserID()^active=true` to learn whose token it has.
2. For articles, the [Knowledge API
   plugin](https://www.servicenow.com/docs/r/api-reference/rest-apis/knowledge-api.html)
   is on. The connector opens each article once more with
   `GET /api/sn_km_api/knowledge/articles/{sys_id}`, because only this call applies the
   user criteria of the knowledge base. The title and the text must be the same.
3. For incidents, each person may read the incident with all the fields above, and
   `sys_journal_field` shows them only the comments that they may see. Do not open the whole
   journal to make this work. If your instance shows an empty value in place of a restricted
   field, check that the journal has the same restriction of its own.

- **A person whose token meets a gap** in a list finds nothing.
- **The integration user cannot also be one of the profiles.** The run would fail.
- **Each article costs one more request** for a person, so a knowledge base may have about
  9,900 articles.
