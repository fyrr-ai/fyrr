# Jira Data Center connector

One source reads issues from a single Jira Data Center project through
[REST API v2 search](https://docs.atlassian.com/software/jira/docs/api/REST/9.12.0/#api/2/search).
For Jira Cloud use [jira](jira.md).

## Setup

Use a dedicated read-only account with Browse Projects permission. Store its
[personal access token](https://confluence.atlassian.com/enterprise/using-personal-access-tokens-1026032365.html)
in `FYRR_JIRA_DC_TOKEN`. Set the HTTPS origin and application context path
separately. Use a trusted origin, as it receives every configured token.
Omit `context_path` at the origin root. Otherwise use slash-prefixed segments
of ASCII letters, digits, underscores or hyphens, with no trailing slash.
Install the `jira-dc` extra as described in
[shared configuration](README.md#shared-configuration).

```toml
[[sources]]
id = "dc-issues"
type = "jira-dc"
permissions = "fixed"
readers = ["grp:team"]

[sources.settings]
api_endpoint = "https://issues.example.org"
context_path = "/jira"
api_token = { env = "FYRR_JIRA_DC_TOKEN" }

[sources.scope]
project_id = 42
```

## Visibility and limits

**Every fixed reader can read every indexed issue.** Select readers with
permission to browse the entire project. Jira membership changes do not
update these grants. The query asks Jira only for issues without a security
level (`level is EMPTY`), so issues with a level stay out even when a field
configuration hides the Security Level field. The connector also skips a
returned issue that shows a level. Jira answers both from its search index.
Until a new level reaches that index, for example on another node of a
cluster, Jira's own search and this connector still return the issue. Later
scans then remove it. If the field is hidden in every project a token can
browse, Jira can reject the query, and the scan with that token fails.

Each `jira-dc-issue` document contains the issue key, summary and description.
Metadata includes the issue link, numeric project ID, status and update time.
The root ID `jira-dc:issue:<numeric-id>` survives a project key change.
Comments, attachments and custom fields are excluded.

The query uses the configured numeric project ID and sorts by creation time.
It accepts up to 100,000 issues without a security level. Pages contain up to
51 issues. Each page repeats the last issue of the page before, and the scan
fails if that issue changed or moved. Issues created during the scan join
at the end and do not fail it, except in the second of the first page. A
total that shrinks, or that grows by an issue created before the scan, does:
Jira may still be filling its index. The scan compares the creation time with
the `Date` header of the first page, so a proxy must pass that header on, or
set it by a clock that agrees with Jira's. Search warnings, unexpected
response fields, missing totals, partial pages, duplicate IDs and project
mismatches also fail the scan. A deleted, moved or newly secured issue may
stay visible until two complete scans miss it and the writer publishes the
deletion.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the service
account token. Add up to 64 profiles with unique, stable user IDs and a
separate personal token and environment variable for each account.

```toml
[[sources.settings.profiles]]
user_id = "alice"
api_token = { env = "FYRR_JIRA_DC_ALICE" }
```

Verify who owns the token and explicitly link `usr:profile:dc-issues:alice`
to Alice in the directory. Assigning the wrong token can expose private
issues. Sync members and permissions and commit after changing a binding.

With profiles configured, permission and member runs read the project twice
as the service account and each configured reader. Both passes must agree
on grants. Each issue's rendered text and metadata must match across the
service account, reader and published revision. A missing personal token
or failed personal read, even on the last page, excludes that reader from
the entire project for that pass. Only readers with at least one match
appear in the member snapshot. A successful permission sync can revoke
access before content deletion. An empty profile list grants nobody access.

A service account read failure, inconsistent grants or duplicate token values
stop the run. Previously published grants can remain in effect.
