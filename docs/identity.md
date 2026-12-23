# Identity and access configuration

> **In short**
>
> - The `[identity]` table: the stdio subject, the hashing and encryption
>   keys, and how long permission and directory reads stay valid.
> - `[identity.directory]` selects where [canonical users](architecture.md#terms) and groups come from;
>   `[identity.oidc]` holds the OIDC settings for HTTP MCP and
>   `[[identity.api_keys]]` declares keys with explicit grants.
> - Read it when you set up who may read: one user over stdio, or many users
>   over HTTP.

The rest of the configuration file is described in
[configuration](configuration.md), [tuning](tuning.md) and
[reader and writer settings](reader-writer.md); what these keys protect is
in the [security model](security.md).

## `[identity]`

| Key | Default | Meaning |
| --- | --- | --- |
| `stdio_user` | absent | The subject of the stdio MCP transport (one process, one identity). |
| `stdio_readers` | `[]` | Reader tokens (`usr:<id>`, `grp:<id>`) of the stdio subject. |
| `hashing_key` | required | Namespace HMAC key, `{ env = "VAR" }`; the same value on every writer and reader. Only hashed reader tokens and [principal](architecture.md#terms) keys enter the published artifacts and rows. After a change, the `readers` that the [write API](http-api.md#write-documents) stored before it match nobody until the documents are written again. |
| `encryption_key` | absent | 32 random bytes as 64 hexadecimal characters, `{ env = "VAR" }`; a separate secret from `hashing_key`. Encrypts persisted identity inputs (directory snapshots, membership, SCIM state, stored credentials). `config check` requires it with a `permissions = "sync"` source, a `snapshot` or `keycloak` directory, or writer administration. |
| `max_tokens_per_user` | `5000` | 1–8192. A subject with more reader tokens gets `authorization_unavailable`; other subjects are unaffected. |
| `max_state_bytes` | `16MiB` | 1 MiB to 256 MiB. The most the encrypted SCIM state may hold, as JSON; see [directory sizes](#directory-sizes). |
| `max_snapshot_bytes` | `16MiB` | 1 MiB to 256 MiB. The most a directory snapshot may hold, as it is written; see [directory sizes](#directory-sizes). |
| `oidc` | absent | OIDC settings for HTTP MCP, see below. |
| `api_keys` | `[]` | `[[identity.api_keys]]` tables: bearer keys for HTTP MCP, see below. |
| `directory` | see below | Canonical directory. |

### `[[identity.api_keys]]`

An API key lets a client without an identity provider use `[reader.http]`.
The operator declares what each key may read, as `stdio_user` and
`stdio_readers` do for stdio. [HTTP login and users](http-users.md#api-keys)
walks through it.

| Key | Default | Meaning |
| --- | --- | --- |
| `name` | required | Unique ID like a source ID (`[a-z0-9][a-z0-9_-]{0,62}`). It names the key in this file; the artifacts hold only its hash. |
| `key` | required | `{ env = "VAR" }`: the secret, `fyrr_key_` followed by at least 43 characters from `[A-Za-z0-9_-]`. Generate it with `echo "fyrr_key_$(openssl rand -hex 32)"`. Every key needs its own value of at most 16 KiB including the prefix. |
| `readers` | `[]` | Required with the `read` role: at least one reader token (`usr:<id>`, `grp:<id>`) the key acts with, as `stdio_readers`, including source-scoped tokens for `permissions = "sync"` sources. A key without the `read` role needs none. |
| `roles` | `["read"]` | What the key may do over HTTP: `read` (search and fetch, over `/mcp` and the [JSON API](http-api.md)), `write`, `list` and `admin`. At least one. A route whose role the key lacks answers `403 forbidden`. `admin` allows `DELETE /v1/namespaces/{namespace}` on the writer's administration listener, which [deletes the namespace](http-api.md#deleting-a-namespace) and its data; the name must be repeated in the JSON body (`{"namespace":"NAME"}`). It also allows `PATCH /v1/namespaces/{namespace}` there with `{"read_only":true}`, which [freezes the namespace](http-api.md#freezing-a-namespace) (`false` thaws it). `list` or `admin` allows `GET /v1/namespaces/{namespace}` on the reader, the [namespace report](http-api.md#namespace-report), and `GET /v1/namespaces`, the [namespace list](http-api.md#listing-namespaces), which shows the names under the key's `namespace_prefix` only. `admin` with `read` allows `POST /v1/namespaces/{namespace}/recall`, the [recall report](http-api.md#recall) of the vector index. Only `read`, `list` and `admin` have reader routes today; the other roles are granted so that later routes need no new key. |
| `namespace_prefix` | absent | The key acts only in namespaces whose name starts with this (at most 63 characters from `[a-z0-9-]`). In any other namespace it answers `403 forbidden`. |

Only the **writer** reads the secret, so the reader needs no key in its
environment. Every host that publishes identity needs every key's variable:
a host without one publishes identity without that key's binding. `config
check` reports a variable that is unset, a secret of the wrong shape and two
keys with the same secret; `config check --no-env` skips that. The writer
skips a key whose secret is missing or malformed and publishes every other
key; two keys with the same secret stop its commit.

`fyrr writer keys` publishes the keys of the configuration, each as a keyed
hash with its roles and prefix, in one object under the storage root
(`api-keys.json`, above `namespaces/`) by compare-and-swap; it writes nothing
when the object is current. It is a required step: a reader that declares
keys refuses every API key (`503 storage_unavailable`) until it can read the
object, and refuses a key that is not in it (`401`). The object is the
deployment's whole key set, so run the command from a configuration that
declares every key, on a host that has all their variables; a key whose
variable is unset or malformed fails the run. The hash in it names no
namespace, so the namespaces of a deployment share one `hashing_key`.

What a key may read still comes from `readers` in each namespace's identity,
published by `writer commit` (a key is bound only where it holds `read` and
its prefix matches the namespace name), so declare the key in the
configuration of every namespace where it reads. A reader reads the object
at startup, on each version check, on `SIGHUP`, on `POST /admin/refresh`
and when a stale copy wakes the refresh loop. An admitted key making a
[strong read](http-api.md#consistency) also checks the object. If overlapping
reads return different keys or grants, the reader drops its copy and tries
one fresh `GET` to resolve the conflict. It refuses every key (`503`) while
the copy is missing or older than two intervals.

The [write API](http-api.md#write-documents) and the namespace routes
of the writer's administration listener answer a request from a read of the
object that started after the request arrived: they refuse a removed key and
take a new one at the next request. One read runs at a time, and the requests
that arrive meanwhile share the next one. They refuse every key
(`503 unavailable`) while the object cannot be read. A namespace route judges
the key before it takes any of the listener's capacity, so a request with a key
that is not published never holds back SCIM or the operator's routes.

`reader serve` over HTTP needs `[identity.oidc]`, an API key or both, and
refuses to start without them; `config check` warns about it. The writer does
not need either, so removing the last key still publishes and revokes it.

### `[identity.directory]`

| Key | Default | Meaning |
| --- | --- | --- |
| `provider` | `none` | `none`, `snapshot`, `keycloak` or `scim`. |
| `sync_interval` | `15m` | Pull interval of `writer serve` for the `keycloak` and `snapshot` providers. SCIM pushes need none. |
| `credentials` | absent | `{ env = "VAR" }`: a Keycloak admin bearer token, a Keycloak client secret when `client_id` is set, or the SCIM [provider](architecture.md#terms) credential. |
| `endpoint` | absent | Keycloak base URL: HTTPS, or HTTP to a loopback address such as `127.0.0.1`. HTTP to a name such as `localhost` is refused. |
| `realm` | absent | Keycloak requires a nonempty realm of at most 256 bytes. |
| `client_id` | absent | Optional Keycloak service-account client. |
| `issuer` | absent | Issuer under which the directory binds OIDC subjects; required for SCIM. For Keycloak use HTTPS or, as for `endpoint`, HTTP to a loopback address. A Keycloak directory without it uses `<endpoint>/realms/<realm>`. |
| `verified_domains` | `[]` | Corporate e-mail domains accepted for canonical users; required for SCIM and Keycloak. Slack and Jira sources without `settings.corporate_domains` use the same list. |
| `snapshot_file` | absent | A complete directory snapshot file for `provider = "snapshot"`. |
| `max_clock_skew` | `10m` | How far the clock of the machine that builds `snapshot_file` may run ahead of the writer's. At most `24h`. A copy behind a recovery gate takes the file for a directory read after the copy only when its `built_at` is later than the latest of the copy (`copied_at`), its rights (`rights_as_of`) and the directory it carried, by more than this ([Backup and copy](operations.md#backup-and-copy)). |

The reader holds no directory clock: a published directory read is served
until a newer publication replaces it. An unchanged pull publishes nothing. A
pull that started before the published read, by its host's clock, is refused as
stale (`directory_snapshot_stale`).

Keycloak directory snapshots are bounded to 100,000 users, 100,000 groups
and 1,000,000 combined user/group membership edges, and to
`identity.max_snapshot_bytes`, which binds first at the default (see
[directory sizes](#directory-sizes)). A pull of U users and G groups makes
about 2U + G + U/100 + 7 requests: the user and group counts before and after
the read, the pages of users and of top-level groups, one read of each group's
children, and one membership page followed by a count per user. A user in 100
groups or more has its membership pages read between two counts of them instead,
which must agree. Up to 16 users, or the children of up to 16
groups, are read at once; each user's own reads stay in order, and the first
user that fails, in user order, fails the pull. A request that times out, loses
its connection or is answered 5xx or 429 is tried 3 more times, after 0.25 s,
0.5 s and 1 s (or `Retry-After`, capped at 30 s, when sent), before it fails
the pull. The whole pull, retries included, uses `--timeout` (default `10m`).

Keycloak counts the organization groups of a user and does not list them. When
the list holds fewer groups than the count, the pull reads both once more. If
nothing changed, the user gets the listed groups. Otherwise the pull fails with
`directory_pull_incomplete`.

Keycloak also lists users of a federated directory such as LDAP that it does
not store and leaves out of the count. When the user list and the count differ,
the pull reads the list once more and keeps the users that have the same ID in
both reads. With *Import Users* off, these include the federated users. A user
whom Keycloak cannot store has another ID in each read and is left out. If the
two reads do not name the same users, a page of the second does not continue the
one before, or the kept users that Keycloak stores are not as many as it counted,
the pull fails with `directory_pull_incomplete`.
While Keycloak cannot reach the federated directory, it does not list users that
it does not store, and lists the others as disabled unless they are in its user
cache. A pull in that time can take their access away: they get
`authorization_unavailable` until a later pull finds them again.

An address in `verified_domains` that several enabled accounts have verified
(the realm setting *Duplicate emails*) maps to none of them. Their requests get
`503 authorization_unavailable`, and the other users are published. Once a
single enabled account has the address, the next pull maps it again.

Keycloak counts can detect a short page but cannot give all requests a
common point in time. If a group moves from user A to user B after the
writer checks A and before it reads B, the publication can grant the group
to both users until the next successful pull. See
[source revocation timing](security.md#source-polling).

If membership must come from one revision, use the `snapshot` provider
with a consistent export from the source. Finish writing the file before
replacing `snapshot_file` atomically, and install exports in source order.
An older file installed last can restore a revoked grant. The writer does
not use `built_at` to order files.

With `client_id`, the writer uses the service account to request a new
access token once the positive `expires_in` lifetime returned by Keycloak
has elapsed (measured from the start of the token request, minus a bounded
safety margin for lifetimes longer than one second). Concurrent pages share
that exchange. A request that returns `401` after expiry can retry once. An
earlier `401` or any `403` fails the pull. The original `--timeout` covers all
exchanges.

A token supplied directly or issued without a usable lifetime must last
for the whole read. A failed pull publishes no directory snapshot.

### Other directory providers

- `scim`: pushes users and groups to `[writer.serve.admin]`, binding subjects
  under `identity.directory.issuer` (which must match the OIDC issuer).
  At most 100,000 live users and groups combined; bodies at most 1 MiB.
  PUT, PATCH and DELETE require `If-Match: <meta.version>` (428 if missing,
  412 if stale). Lists support `startIndex`, `count` up to 1,000 and `eq`
  filters on `userName` (users only), `displayName`, `id` or `externalId`.
  A PATCH `remove` of `members` or `emails` with a `value` array removes the
  entries whose `value` it names, whatever their other keys. A name that is not
  in the list is no error, nor is an absent list. Member names compare without
  regard to ASCII case, emails as the directory compares addresses (Unicode
  lower case, spaces around them ignored). Without `value`, or with a null one,
  it removes the whole list. Each entry needs a `value` that is a non-empty
  string of at most 4,096 bytes. An entry without one, an empty array and any
  other `value` answer `400` and change nothing.
  Projections, sorting and bulk operations are unsupported. Map `subjects`
  (`issuer`, `subject`) in the custom user extension
  `urn:fyrr:params:scim:schemas:extension:identity:2.0:User` and support
  conditional writes.
  The reader token of a group is `grp:scim:<id>`; the answer to
  `POST /scim/v2/Groups` gives the `id`. A group that is created again gets a
  new one, also in a copy of the namespace: change the token wherever `readers`
  names it.
  If a commit, a write turn, a maintenance step or another change holds
  the namespace lease, a change returns `503` with `Retry-After: 1` at
  once and publishes nothing. The provider should retry after one second.
  To preserve order, finish retrying a change before sending the next one.
  A read that finds no namespace and a change refused because
  `writer.serve.committer = false` return `503` without that header.
  A change that cannot read the head while taking the lease follows the
  write API's storage error rule and includes the header, even if the
  head is missing.
  A change has 30 seconds to read what is published and write its state,
  snapshot and identity; past them it answers `503` and publishes nothing,
  which a provider retries. The head write that publishes a change is not
  under that deadline: once sent, it is awaited. When it fails, the release
  of the lease reads the stored head and writes it back under the version it
  read, after which the failed write can no longer land: a head with the new
  identity answers the change as published, one with the identity it read
  answers `503`. A release that fails answers `500` and logs
  `writer_service event=scim_failed status=500 code=outcome_unknown`: the
  change may be published, so check the resource before repeating it.
- `snapshot`: pulls a complete hashed directory snapshot from `snapshot_file`
  (`schemas/directory-snapshot.schema.json`); subject bindings name issuers.
  `fyrr writer sync --directory` publishes the file at once. A pull publishes
  whatever the file holds when it reads it, without SCIM state, and dates it
  by when it read it. The file's `built_at` decides one thing only: whether
  the pull clears the `directory` read of a copy's recovery gate, which needs
  a file built after the copy. Write the instant the file was built there; a
  file with a constant `built_at` keeps that gate closed until the file is
  built again. A file of another `namespace` or
  `hashing`, or one that breaks the schema, is refused
  (`directory_snapshot_invalid`).

### Directory sizes

Two byte bounds hold a directory, besides the counts above:

- `identity.max_snapshot_bytes` bounds the directory snapshot: its users,
  groups and memberships as written.
- `identity.max_state_bytes` bounds the encrypted SCIM state: the users and
  groups with the attributes the provider pushed.

How many users and memberships fit the default bounds is not yet measured:
no committed results file records it. A user grows with each membership and
each attribute it carries, so a directory with many memberships per user
reaches the snapshot bound before the counts above.
Keycloak stops a pull whose counts cannot fit before it reads the users
(`directory_pull_limit`), and a pull, a snapshot file or a SCIM change over a
bound publishes nothing. SCIM returns HTTP 413 without a `scimType` field.
For a PATCH, the request body and the resulting resource each have a 1 MiB
limit. A filtered edit can temporarily exceed that size if a later operation
in the same PATCH reduces the result. All operations succeed or fail together.
Every SCIM change seals and writes the whole state again, so each change
takes longer as the state grows toward a large bound. A SCIM
directory needs both bounds: its snapshot grows with it. A bound lowered under
what is stored refuses further SCIM changes until it is raised again; what is
stored still reads, and other identity publications go on.

### `[identity.oidc]`

| Key | Default | Meaning |
| --- | --- | --- |
| `issuer` | required | Exact `iss` of accepted tokens. With a `keycloak` directory it defaults to the directory issuer. With a `keycloak` or `scim` directory it must equal that issuer, which binds every subject; `config check` refuses a mismatch. |
| `audience` | required | The token's `aud`, a string or an array, must contain it. |
| `jwks_url` | required | Operator-pinned key endpoint; token headers never choose a URL. With `keycloak = true` it defaults to `<issuer>/protocol/openid-connect/certs`. |
| `scope` | `fyrr:read` | Required scope. |
| `keycloak` | `false` | Accept Keycloak's `JWT`/`Bearer` access-token profile instead of `at+jwt`. On by default when `issuer` comes from a Keycloak directory. |

The derived values come from the configuration file only, never from a
token, and an explicit key always wins. `fyrr config show` prints the
effective values.
