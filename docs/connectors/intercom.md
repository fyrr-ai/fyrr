# Intercom connector

One source reads the default-language public articles of a single Help Center
collection. Each article becomes a document with its title, description,
plain text extracted from HTML and a link to the Help Center.

## Setup

Use this connector only for a public Help Center. Confirm that articles
marked for everyone in this collection are available to signed-out visitors.
The connector cannot detect site-wide sign-in rules or external access gates.

Use an [access token](https://developers.intercom.com/docs/build-an-integration/learn-more/authentication/)
with read access to Help Center collections and articles. Store it in
`FYRR_INTERCOM_TOKEN`. Find the collection ID and workspace ID in the
[collection response](https://developers.intercom.com/docs/references/rest-api/api.intercom.io/help-center/retrievecollection).
See [shared configuration](README.md#shared-configuration) for installation.

```toml
[[sources]]
id = "intercom-help"
type = "intercom"
permissions = "fixed"
readers = ["grp:team"]

[sources.settings]
api_token = { env = "FYRR_INTERCOM_TOKEN" }
api_endpoint = "https://api.intercom.io"

[sources.scope]
workspace_id = "fyrr"
collection_id = 42
```

Only use a trusted origin. It receives the application token. Plain HTTP is
limited to loopback tests. For EU or Australian workspaces set the origin to `https://api.eu.intercom.io`
or `https://api.au.intercom.io` respectively.

## Visibility and limits

**Every fixed reader can search every indexed article.** The connector
checks the target collection, then scans the workspace
[article list](https://developers.intercom.com/docs/references/rest-api/api.intercom.io/articles/listarticles)
with API version `2.19`. Only articles listing the selected ID in `parent_ids`
qualify. Standalone articles without `parent_ids` are skipped. A malformed
list, including an explicit `null`, stops the scan. Each article must be published with `help_center_audience = "everyone"`,
an empty `audience_ids` list and no staged changes. A collection restriction
also excludes the article. Multilingual help centers that return audience
IDs only per locale do not qualify. The connector indexes only the top-level text.
It skips an article if the default translation contradicts its visibility,
text or URL. Other languages never supply text or grant access. Conversations,
contacts and internal articles are outside the scope.

Each `intercom-article` has root ID `intercom:<workspace_id>:article:<id>`.
The collection ID is its project. Article and collection links must use
the same HTTPS host. Scans read up to 100,000 workspace articles in pages
of 50. The response limit is 16 MiB per request. A scan allows up to 10,000 requests including retries.
Workspace mismatches, duplicate IDs, partial responses, inconsistent totals
and missing or unexpected continuations stop the scan. The connector builds
each page request on the configured origin.

With fixed readers, a change to the article audience takes effect after
two complete scans confirm removal and the writer commits the deletion.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Add up to 64
profiles with distinct, stable local IDs. For example, to authorize Alice
to search all qualifying public articles, add this table.

```toml
[[sources.settings.profiles]]
user_id = "alice"
```

Link `usr:profile:intercom-help:alice` to Alice in the directory. The
operator chooses these readers. The application token only reads the
workspace. It cannot establish a visitor's identity or membership in a
restricted audience. Profiles accept no tokens. No group or anonymous
grant is inferred.

Each permissions or members run with profiles checks public visibility
twice. Both passes must agree. Grants require the indexed revision to
match the current public version. A content replacement needs a fresh
permission proof. Only profiles with qualifying articles appear as members.
After restricting an article or removing a profile, sync permissions and
members and commit. Clearing all profiles revokes all grants on the next
successful permissions commit. Failed or inconsistent scans can leave
previous grants in effect.
