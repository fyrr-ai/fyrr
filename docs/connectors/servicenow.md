# ServiceNow connector

Each source reads active, published articles from one knowledge base or
selected incidents and their comments through
the [ServiceNow Table API](https://www.servicenow.com/docs/r/api-reference/rest-apis/c_TableAPI.html).
It excludes work notes, attachments and custom article template fields.

## Setup

1. For articles, give an integration user read access to the matching `kb_knowledge` rows
   and their `sys_id`, `kb_knowledge_base`, `active`, `workflow_state`,
   `valid_to`, `short_description` and `text` fields. Supply an OAuth access
   token through `FYRR_SERVICENOW_ACCESS_TOKEN` on the writer. Rotate it
   externally when it expires. For synchronized sources with profiles,
   the integration user and each reader also need access to their own
   `sys_user` row, including `sys_id` and `active`.
2. Set `api_endpoint` to the trusted HTTPS instance origin that should
   receive the bearer token. Copy the knowledge base record's `sys_id`
   (32 lowercase hexadecimal characters) into `knowledge_base_id`.
3. Choose `fixed` readers authorized to see every record the integration
   user can read in this selection. ServiceNow ACLs and user criteria do
   not update fixed grants. Revoking a reader's ServiceNow access leaves
   their fixed grant in place.

## Configuration

Install the `servicenow` extra as described in
[shared configuration](README.md#shared-configuration).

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

## Incidents

For incidents, use a separate source ID and replace the knowledge base
scope with a list of 1 to 64 unique incident `sys_id` values.

```toml
[[sources]]
id = "support-incidents"
type = "servicenow"
permissions = "fixed"
readers = ["grp:incident-responders"]

[sources.settings]
api_endpoint = "https://example.service-now.com"
access_token = { env = "FYRR_SERVICENOW_ACCESS_TOKEN" }

[sources.scope]
incident_ids = ["0123456789abcdef0123456789abcdef"]
```

Grant the integration user read access to `incident` fields `sys_id`,
`number`, `short_description`, `description`, `state` and `comments`. The connector
checks that the comments field is present but never indexes it. For each returned
incident the connector also queries
[journal entries](https://www.servicenow.com/docs/r/xanadu/api-reference/web-services/retrieving-journal-entries.html)
in `sys_journal_field`. Limit access to the matching rows and fields
`sys_id`, `name`, `element_id`, `element` and `value`. Every entry must refer to
the selected incident and have `name=incident` and `element=comments`.
An unexpected work note or a mismatched parent fails the scan. For fixed
access, verify that every reader may see the full description and all comments.

Each incident has root ID `servicenow:incident:<sys_id>` and the raw state
as status. Each comment has its own `servicenow:comment:<sys_id>` root.
Both link to the incident and use its ID as the project.

## Documents and deletions

Each `servicenow-article` has root ID `servicenow:<sys_id>`, a link to the
article, the knowledge base ID as its project and status `published`.
The title comes from `short_description`. The connector extracts plain
text from the HTML in `text` without fetching linked resources.

The query requires the selected base, `active=true`, `workflow_state=published`
and a [Valid to date](https://www.servicenow.com/docs/r/servicenow-platform/knowledge-management/article-validity.html)
on or after the UTC date at the start of the scan. The connector checks
these values again on every returned row. The date filter excludes empty
dates. A returned row with a missing or inconsistent date fails the scan.

Pages contain up to 100 rows in ascending `sys_id` order. Each request asks
for the rows after the last `sys_id`, so records that join during the scan
do not fail it. Each page must match its own `X-Total-Count`, and a total
that shrinks fails the scan.
ServiceNow applies the page limit before
checking ACLs, so a short page can indicate inaccessible records. Such a
gap fails the scan. The response limit is
16 MiB per request. A scan allows up to 10,000 requests including retries.
Two complete scans must both miss a record before its deletion. Expired and
withdrawn articles can remain readable until a successful sync and commit.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
integration account separate. Add up to 64 profiles, each with a unique
`sys_user.sys_id` and a personal OAuth token. Use distinct environment
variables and values. Never assign an integration token to a profile.

```toml
[[sources.settings.profiles]]
user_id = "11111111111111111111111111111111"
access_token = { env = "FYRR_SERVICENOW_ALICE_TOKEN" }
```

Link `usr:profile:support-knowledge:11111111111111111111111111111111` to
the correct directory user. A wrong directory link can expose private data.

Verify these conditions on your instance before enabling synchronized access.
Tests use synthetic responses only.

- The Table API must evaluate `sys_id=javascript:gs.getUserID()^active=true`
  on `sys_user` and return exactly the caller's active row with `sys_id`
  and `active`. The primary account cannot be a configured reader.
- For articles, the reader must also pass the knowledge user criteria.
  The connector requests `GET /api/sn_km_api/knowledge/articles/{sys_id}`
  as that reader for each article. It requires a `result` object with the
  same `sys_id`, `short_description` and extracted text in `content`.
  Denied access, a different response shape or a different rendering
  excludes that reader from the scan. Enable the
  [Knowledge API plugin](https://www.servicenow.com/docs/r/api-reference/rest-apis/knowledge-api.html)
  before testing reader access. Each reader needs one identity request,
  the table listing and one more request per article. Even without retries,
  9,901 articles exceed the request budget and exclude that reader.
- For incidents, verify that Table API ACLs omit inaccessible fields and
  restrict journal rows to comments the user may read. Do not grant
  broad journal access to make this work. Each reader must retrieve the
  parent incident with the required fields and read the journal separately.
  The incident and each comment receive independent grants. An empty
  `comments` string passes the field presence check. If your instance
  masks restricted fields with empty strings, verify that journal ACLs
  independently enforce the same restrictions before enabling sync.

Permission and member runs make two passes and grant what both find. A document needs
matching text and metadata in the primary, personal and indexed revisions.
A replacement needs fresh proof. Only readers with a match appear as members.
A missing token, wrong personal identity or failed personal page excludes
that reader from the whole pass. This includes short pages after ACL
filtering. If all readers fail both passes, a successful permissions
commit removes all grants. No profiles means no grants. A successful
permission sync and commit can revoke access before content deletion.
A primary failure, reused token or unstable grant set can stop publication
and leave earlier grants in effect.
