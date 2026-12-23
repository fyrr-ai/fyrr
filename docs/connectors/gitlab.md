# GitLab connector

One source reads the titles and descriptions of [issues](https://docs.gitlab.com/api/issues/#list-project-issues)
and [merge requests](https://docs.gitlab.com/api/merge_requests/#list-project-merge-requests)
in one GitLab project, across all states.

## Setup

Use a [project access token](https://docs.gitlab.com/user/project/settings/project_access_tokens/)
with the [`read_api` scope](https://docs.gitlab.com/security/tokens/access_token_scopes/)
and the Reporter role or higher. Verify that the token can list both issues
and merge requests. Store it in `FYRR_GITLAB_TOKEN`. Copy the project's
numeric ID from GitLab. See [shared configuration](README.md#shared-configuration)
for installation and sync intervals.

Install the `gitlab` extra and set the
[identity encryption key](README.md#shared-configuration) for this example.

```toml
[[sources]]
id = "platform"
type = "gitlab"
permissions = "sync"

[sources.intervals]
permissions = "15m"
members = "15m"

[sources.settings]
token = { env = "FYRR_GITLAB_TOKEN" }
api_endpoint = "https://gitlab.com"  # default, or your GitLab HTTPS origin

[sources.scope]
project_id = 42
```

Use the origin alone, without a path or trailing slash. The connector adds
`/api/v4` and sends the token in the `PRIVATE-TOKEN` header.

## Readers and visibility

With `permissions = "sync"`, only active Reporter, Developer,
Maintainer and Owner accounts in a private project qualify. The token must read
[project settings](https://docs.gitlab.com/api/projects/) and
[effective members](https://docs.gitlab.com/api/project_members/), including
inherited membership. The connector requests active memberships and checks
the returned account state and [role](https://docs.gitlab.com/user/permissions/).
Verify that `members/all?state=active` returns only active memberships.
If present, `membership_state` must also be `active`. Each account must
have `state = "active"`, `locked = false` and an explicit `expires_at`,
either null or a date after today in UTC. Missing or malformed values
exclude the account. Both lists require a private project with issues,
merge requests and the repository set to `enabled` or `private`.

New and changed documents start without readers. Each permissions or
members run reads the grants for the writer's current revisions twice
and publishes what both reads find. A successful permissions sync and commit revoke access
for missing or ineligible members, expired memberships, changed revisions
and hidden documents. Readers do not check expiry between syncs.
Each pass with eligible members reads the full issue and merge request
history. A change to `updated_at` alone creates a new revision that needs
fresh proof. A document that changes during a run, or that one pass misses
because a page boundary shifts, has no readers until the next run. Before
enabling sync on a busy project, check that complete runs finish within
your revocation window.

**A failed run leaves the previous grants in effect.** Monitor
[permission reads](../operations.md#alert-on-source-reads) and
[retire the source](../security.md#revocation) if access must stop sooner.

Map trusted GitLab identities to `usr:gitlab:<host>:<numeric-user-id>` using
the lowercase configured host including any explicit port. For example, account
42 on GitLab.com maps to `usr:gitlab:gitlab.com:42`. The connector does not use
email addresses, grant public access or model additional SSO and network
restrictions. Use this mode only where project roles determine document access.

For a fixed audience, set `permissions = "fixed"` and add
`readers = ["grp:platform"]` under `[[sources]]`. **Every fixed reader can read
both lists**, including merge requests from forks. Update fixed grants manually
when project membership changes.

The connector requests non-confidential issues and checks each issue's
`confidential` flag. It excludes records marked confidential or internal.
It never requests comments, internal notes, attachments, diffs or code.
If an indexed issue becomes confidential, the previous copy can remain
searchable until a successful sync confirms its absence.

## Documents and limits

Each issue or merge request has a stable key built from the project ID,
kind and GitLab record ID. Metadata includes its web URL, numeric project
ID, state and update time.

Each scan reads both lists in creation order, 100 records per page.
Preserve GitLab's [pagination headers](https://docs.gitlab.com/api/rest/#pagination),
including `X-Page` and `X-Next-Page` (empty on the last page). A project
mismatch, ambiguous visibility or inconsistent pagination fails the scan.
Issues and merge requests created during the scan join at the end and do not
fail it. A total that shrinks does.
Each list can contain up to 100,000 distinct records. The combined
document limit is 100,000 indexed records. Duplicate IDs within a list
abort the scan, including duplicates of hidden records. Deletion requires
two complete scans that both miss the document.
