# ServiceNow connector

> **In short**
>
> - **Reads** either the published articles of one knowledge base, or the incidents you list
>   and their comments.
> - **Leaves out** work notes, attachments and the extra fields of article templates.
> - **Needs** an integration user with a pasted access token or an
>   [OAuth app](#renew-the-content-token) (needs v0.3.0).
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create an integration user. [Set up an app](#renew-the-content-token) or put the user's
   OAuth access token in `FYRR_SERVICENOW_ACCESS_TOKEN` on the writer.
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

[Replace a pasted token](#replace-a-pasted-token) before it expires.

## Renew the content token

**Needs v0.3.0.** An OAuth app lets the writer finish long scans without storing
a new token. We tested this flow against a simulated ServiceNow instance.

1. Enable inbound [Client Credentials](https://www.servicenow.com/docs/r/platform-security/authentication/client-credentials.html)
   by setting `glide.oauth.inbound.client.credential.grant_type.enabled` to `true`.
   In **System OAuth → Application Registry**, create an OAuth API endpoint for
   external clients. Add **OAuth Application User** to the form and select the
   integration user.
2. Use the [default instance address](https://www.servicenow.com/docs/r/platform-user-interface/t_LoggingIn.html)
   for `api_endpoint`, such as `https://example.service-now.com`. Use HTTPS, one
   instance name and no port or path. Custom domains require a pasted token.
3. Put the client secret in `FYRR_SERVICENOW_SECRET` on the writer. Replace the
   `access_token` line in the example with the app's client ID and secret reference.

```toml
[sources.settings.app]
client_id = "your-client-id"
client_secret = { env = "FYRR_SERVICENOW_SECRET" }
```

The writer renews the token in memory before expiry and retries a refused read
once with a new token on HTTP 401. A second 401 stops the scan without deleting
documents or granting access. The writer can still commit updates read before
the failure. With `permissions = "sync"`, updated documents stay hidden until
a permissions run confirms access to the new versions.

Check `fyrr writer status --sources`.

- `servicenow_token_refused` means to check the instance, client ID, secret and
  OAuth Application User, or replace the pasted token.
- `servicenow_token_invalid` means to check that `/oauth_token.do` returns a
  bearer token and a positive integer `expires_in` in seconds.
- HTTP 403 means to check the integration user's read permissions.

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

First [set up `sync`](access.md#set-it-up). The app renews only the content token.
Give each reader a separate personal OAuth token from the same instance.
A refused personal token excludes that reader. Never reuse the app secret
or the integration user's token in a profile.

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

## Replace a pasted token

Keep the environment references in the source. With the [namespace and encryption
key](../cli.md#store-a-credential) ready, map each pasted token to a stored name.
Omit the content entry when using `app` and the personal entry with `fixed`.

```toml
[writer.credentials]
FYRR_SERVICENOW_ACCESS_TOKEN = "support-content"
FYRR_SERVICENOW_ALICE_TOKEN = "support-alice"
```

Put each new token in its variable and run the matching command before expiry.
Repeat with the same name to replace it for the next sync.

```sh
fyrr writer credential --name support-content --from-env FYRR_SERVICENOW_ACCESS_TOKEN
fyrr writer credential --name support-alice --from-env FYRR_SERVICENOW_ALICE_TOKEN
```
