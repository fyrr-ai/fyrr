# HTTP login and users

> **In short**
>
> - One `fyrr reader serve` can answer many people and agents at one URL. Each request says
>   who is asking, and fyrr shows only what they may read.
> - **Agents** use an [API key](#api-keys). You need no identity provider for that.
> - **People** sign in at your identity provider. With Keycloak, follow
>   [the six steps](#sign-in-with-keycloak).
> - The [reference](#reference) at the end has the exact rules for tokens, also for other
>   identity providers.

## Choose between keys and sign-in

| | API key | Sign-in (OIDC) |
| --- | --- | --- |
| Made for | Agents and services: one key for each role | People: everybody with their own rights |
| You need | Nothing else | An identity provider, and a [directory](identity.md#identitydirectory) of its people |
| What the caller may read | The `readers` that you write down for the key | What the person, their groups and their accounts at the sources may read |
| Access ends | When you [revoke the key](#revoke-a-key) | When the person is disabled in the directory, and fyrr has read it again |

You can use both at the same time. A bearer that starts with `fyrr_key_` is an API key, and
everything else is an access token.

Readers and writers share only the storage. The [security model](security.md) explains the
rules behind all this.

## API keys

For one host, start the [team server](team-server.md) with HTTPS and a key per person.

A key is a secret that you give to one agent role, with the reader tokens that this role may
use.

1. **Create the secret**, and keep it in your secret store:

   ```sh
   echo "fyrr_key_$(openssl rand -hex 32)"
   ```

2. **Declare the key** in the [configuration](identity.md#identityapi_keys):

   ```toml
   [[identity.api_keys]]
   name = "bugfix-agents"                    # your name for it
   key = { env = "FYRR_API_KEY_BUGFIX" }
   readers = ["grp:engineering"]             # what it may read

   [reader.http]
   listen = "127.0.0.1:8080"
   public_url = "https://fyrr.example.com/mcp"
   ```

   **For a temporary client** (needs v0.3.0), add `expires_at = "2027-06-01T00:00:00Z"`
   to the key before `[reader.http]`. Use a quoted timestamp with a time zone. At that
   instant both reader and writer return `401 unauthorized` without another publication.
   An end time in the past is valid and the key is refused immediately.

   To let the client read just two sources, add `sources = ["handbook", "github"]`
   to the key (needs v0.3.0). This only narrows what its [roles and readers](identity.md#identityapi_keys)
   allow. Publish changes to either limit with `fyrr writer keys`.

   Set `FYRR_API_KEY_BUGFIX` wherever you run `fyrr writer serve`, `fyrr writer commit`,
   `fyrr writer keys` or `fyrr writer sync --directory`. A changed directory also
   republishes what keys may read.

3. **Publish the key.** If `fyrr writer serve` already runs, restart it first: it reads the
   file only when it starts. Then run both commands:

   ```sh
   fyrr writer commit     # what the key may read in this namespace
   fyrr writer keys       # which keys exist in the whole deployment
   ```

   **`fyrr writer keys` replaces the whole set.** A key that is missing from this file stops
   working, also one for another namespace. A running reader accepts a new key after its next
   version check.

4. **Start the reader** behind a proxy that terminates TLS, as in
   [step 3 below](#3-start-the-writer-and-the-reader). Its file needs
   `identity.hashing_key` and at least one `[[identity.api_keys]]` block. Without a block,
   a private reader with OIDC rejects API keys with `401`. With neither keys nor OIDC,
   a private reader refuses to start.

   A reader does not need the secrets of the keys. So check its file with
   `fyrr config check --no-env`, which does not look at variables. It does need the variable
   of `identity.hashing_key`: without it, the reader does not start.

   **Never expose the listener without TLS.** The secret would cross the network in clear text.

5. **Connect a client** that has the secret in its environment:

   ```sh
   claude mcp add --transport http fyrr https://fyrr.example.com/mcp \
     --header 'Authorization: Bearer ${FYRR_API_KEY_BUGFIX}'
   codex mcp add fyrr --url https://fyrr.example.com/mcp \
     --bearer-token-env-var FYRR_API_KEY_BUGFIX
   ```

   Keep the single quotes. Claude Code then stores the name of the variable instead of the
   secret, and reads the variable when it connects. It stores it in `~/.claude.json`, or in
   `.mcp.json` with `--scope project`.

A key can do more than read: see [roles](identity.md#roles).

### Revoke a key

1. Remove the key from the configuration on every host that publishes.
2. End the key, with all its roles:

   ```sh
   fyrr writer keys
   ```

   **A commit alone is not enough.** The key could no longer read, but it could still write,
   list and delete as far as its roles allow.
3. Let every reader check at once: send it `SIGHUP`, or call
   [`POST /admin/refresh`](#http-boundary) if you set `reader.http.operator_credential`.
   Without this, a reader refuses the key at the latest two `reader.version_check_interval`
   after `writer keys`, 60 seconds by default.
4. Restart every `fyrr writer serve`, then run `fyrr writer commit`. This removes the
   `readers` of the key from the namespace.

**If you only change the `readers` of a key,** step 4 is what counts, the restart included.

### If a key does not work

| Answer | What it means | What to do |
| --- | --- | --- |
| `401 unauthorized` | The key is unknown, malformed, expired or removed, or this namespace does not know it | Check `expires_at`, set the key's variable, run `fyrr writer commit` and `fyrr writer keys`, and compare the secret. Over the JSON API, also check the [name of the namespace](http-api.md#namespaces-that-do-not-exist) |
| The same, for every key | The reader has another `identity.hashing_key` than the writer | Use the same value on both |
| `403 forbidden` | The key lacks the role or its prefix or source list excludes this operation | Change the [key](identity.md#roles) and publish it again |
| `503 storage_unavailable` | The reader cannot read storage, the namespace, or the published keys (`fyrr writer keys` never ran) | Check storage access and the namespace, run `fyrr writer keys`, and check that the reader may read `api-keys.json` |
| `503 authorization_unavailable`, for every caller | The reader cannot verify the published identity | Check that the published policy and identity are intact |
| The same, for one key | The key holds more reader tokens than `max_tokens_per_user` allows | Give it fewer `readers`, or raise the [limit](identity.md#identity) on the reader |
| `429 rate_limited` | The key sent more requests in a minute than `user_requests_per_minute` allows, 120 by default | Raise it in [`[reader.http]`](reader-writer.md#request-limits), or give each agent role its own key |
| A search finds nothing | The `readers` of the key may read no document that matches | Check the key’s `sources` and compare its `readers` with those of the [source](connectors/access.md) |

**A commit does not fail on a missing variable.** It leaves the key out and publishes the
rest, so that key gets `401`. It warns on stderr and lists the key in `api_keys_left_out`.
`fyrr config check` finds the variable before.

## Sign-in with Keycloak

For a new server, [the Compose example](team-login.md) imports a realm for Google
Workspace, Microsoft Entra ID, [LDAP or Active Directory](team-login.md#ldap-or-active-directory).
We tested login, group removal, account locking and deletion, and an
[outage](team-login.md#ldap-changes-and-outages) with disposable OpenLDAP.
We did not test Active Directory or its nested groups live.
For an existing realm, follow the steps below.

You create three objects in Keycloak and write about ten lines of configuration. A writer
reads the people, and a reader answers them behind a TLS proxy. Every user then connects
their own MCP client to one URL. People, groups and disabled accounts follow Keycloak on a
schedule.

### 1. Prepare Keycloak

In the realm where your users sign in, create:

1. **A client for the directory, `fyrr-directory`.** fyrr reads the people and groups with
   it. A confidential OpenID Connect client with *Client authentication* on and only
   *Service accounts roles* enabled. Under *Service account roles*, give it the role
   `view-users` of the client `realm-management`. Copy its secret from *Credentials*.
2. **A client scope, `fyrr:read`.** It marks the tokens that are meant for fyrr. Type OpenID
   Connect, with *Include in token scope* on. Under *Mappers*, add an *Audience* mapper with
   *Included Custom Audience* `fyrr` and *Add to access token* on.
3. **A client for signing in, `fyrr-mcp`.** The MCP clients of your users sign them in
   with it. A public OpenID Connect client with *Client authentication* off, only
   *Standard flow* enabled, and PKCE with `S256`.
   - *Valid redirect URIs*: `http://localhost/callback` for Claude Code, and
     `http://127.0.0.1/callback` for Codex. For a callback with an ID, use the
     exact address that Codex prints. Keycloak accepts every port for these two hosts.
     Add the address of any other client that your users have.
   - *Client scopes*: add `fyrr:read` as a **Default** scope.

Access tokens then carry `fyrr` in `aud` and `fyrr:read` in `scope`. Other audiences, such as
`account`, may stay.

**Every user needs an e-mail address** that Keycloak marks as verified, in one of your
corporate domains.

### 2. Configure fyrr

Add this to the [configuration](configuration.md):

```toml
[identity]
hashing_key = { env = "FYRR_IDENTITY_KEY" }        # the same on every host
encryption_key = { env = "FYRR_ENCRYPTION_KEY" }   # 64 hexadecimal characters

[identity.directory]
provider = "keycloak"
endpoint = "https://sso.example.com"
realm = "acme"
client_id = "fyrr-directory"
credentials = { env = "FYRR_DIRECTORY_CLIENT_SECRET" }
verified_domains = ["example.com"]

[identity.oidc]
audience = "fyrr"

[reader.http]
listen = "127.0.0.1:8080"
public_url = "https://fyrr.example.com/mcp"
```

fyrr derives the rest: the issuer is the realm (`https://sso.example.com/realms/acme`), the
signing keys come from its `protocol/openid-connect/certs`, and tokens in the form of Keycloak
are accepted. Check the file and look at the derived values:

```sh
fyrr config check
fyrr config show | grep identity.oidc
```

**Rate limits (needs v0.3.0).** By default, each person can send 120 requests
a minute and one reader accepts 1,200 in all. Only set `group_requests_per_minute`
if members should share a limit. It applies to every published group, even a
whole company. Earlier versions default to 120 per group. See
[request limits](reader-writer.md#request-limits).

### 3. Start the writer and the reader

**The writer** creates the namespace once, then keeps running. It reads the sources and the
directory on schedule. [Scheduling](deployment.md#scheduling) shows cron instead:

```sh
fyrr writer namespace create
fyrr writer serve
```

It reads Keycloak every `identity.directory.sync_interval` (15 minutes) and publishes what
changed. A user is known to fyrr when their account is enabled and their verified address is in
`verified_domains`. [Who gets in](identity.md#keycloak) has the exceptions.

**The reader** runs on its host behind a proxy that terminates TLS and passes the public `Host`
header:

```sh
fyrr reader serve
```

```nginx
server {
    listen 443 ssl;
    server_name fyrr.example.com;
    # ssl_certificate and ssl_certificate_key as usual
    location / {
        proxy_pass http://127.0.0.1:8080;
        proxy_set_header Host $host;
        proxy_buffering off;
        proxy_read_timeout 310s;
    }
}
```

The listener speaks plain HTTP. Clients must not reach it directly.

### 4. Grant access

Signed-in users see nothing until a source lets them. Each user holds two kinds of
[reader tokens](identity.md#reader-tokens):

- `usr:` and their e-mail address in lower case
- `grp:keycloak:` and the group ID, for each of their groups. The ID is the UUID in the address
  bar when you open the group in Keycloak.

**A source with fixed readers** lists them:

```toml
[[sources]]
id = "handbook"
type = "local-files"
permissions = "fixed"
readers = ["grp:keycloak:11111111-2222-3333-4444-555555555555", "usr:ada@example.com"]

[sources.scope]
paths = ["/srv/handbook"]
```

Restart `fyrr writer serve` after you add a source or change its `readers`. It then reads and
publishes the source on schedule. To do it at once, run
`fyrr writer sync handbook && fyrr writer commit`.

**A synchronized source** must know which account belongs to which user:

- **Google Drive, Slack and Jira Cloud** find out by verified corporate e-mail. You do nothing.
  Slack and Jira Cloud use `verified_domains`, unless you set their `corporate_domains`. Google
  Drive uses its Workspace domain.
- **[Self-managed GitLab](connectors/gitlab.md#match-by-company-e-mail-needs-v030)** can
  match by company e-mail after you check e-mail confirmation and set
  `settings.corporate_domains`. It defaults to `[]` (needs v0.3.0).
- **Every other connector** needs [links between accounts and
  people](identity.md#link-source-accounts-to-people). With v0.3.0, use `links_file`
  with Keycloak, SCIM or a snapshot. A link wins over verified e-mail. Removing it
  allows matching by e-mail again. To refuse an account, link it to two different people.

### 5. Connect an MCP client

Set `oauth_client_id = "fyrr-mcp"` in [`[reader.http]`](reader-writer.md#readerhttp).
Then each user runs one line, which also signs them in to Claude Code and Codex
(needs v0.3.0):

```sh
fyrr init --server https://fyrr.example.com
```

Without the fyrr binary, or with an older server, each user adds the reader with the
client `fyrr-mcp` from step 1, then signs in:

```sh
claude mcp add --scope user --transport http --client-id fyrr-mcp fyrr https://fyrr.example.com/mcp
codex mcp add fyrr --url https://fyrr.example.com/mcp --oauth-client-id fyrr-mcp
```

The ID is needed because Keycloak, as it is installed, does not let unknown clients
register themselves. The client finds the issuer and scope by following the
`WWW-Authenticate` header of a `401`. On 0.2 it points to
`/.well-known/oauth-protected-resource`. With path-specific discovery (needs v0.3.0),
a request to `/mcp` points to `/.well-known/oauth-protected-resource/mcp` instead.
[Connect an agent](connect.md) has the next steps and other clients.

To test without a client, send a search with the access token of a user:

```sh
curl https://fyrr.example.com/mcp \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Accept: application/json, text/event-stream" \
  -H "Content-Type: application/json" \
  -H "MCP-Protocol-Version: 2025-11-25" \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"query":"backup"}}}'
```

### 6. Troubleshooting

| What you see | Usual cause | What to do |
| --- | --- | --- |
| The client cannot sign in, or says that it cannot register | It does not name a client that Keycloak knows | Add the reader again with the client ID `fyrr-mcp` ([step 5](#5-connect-an-mcp-client)) |
| Keycloak shows an error about `redirect_uri` | The address of this MCP client is not among the *Valid redirect URIs* of `fyrr-mcp` | Add it there. Codex prints its address when you add the reader |
| `401 unauthorized` | The token breaks a [rule](#tokens): most often its audience or scope, or it expired or comes from another realm | Decode it and compare `iss`, `aud`, `scope` and `typ`. If `fyrr` is not in `aud`, check that `fyrr:read` is a *Default* scope of `fyrr-mcp` and that its *Audience* mapper adds to the access token |
| `429 rate_limited` for many people | A shared allowance is exhausted | Check `limit=group` or `limit=reader` in the [reader log](reader-writer.md#request-limits) (needs v0.3.0) |
| `503 authorization_unavailable` for one user | fyrr does not know the user yet, the account is disabled, or it has no verified address in `verified_domains` | Correct the account, then run `fyrr writer sync --directory`. `fyrr writer status` shows the published directory |
| The same for a user whom fyrr knows | The user holds more reader tokens than `max_tokens_per_user` allows, for example from many groups | Remove the user from some groups, or raise the [limit](identity.md#identity) on the reader |
| The same for two users with one address | The realm allows *Duplicate emails*. An address that several enabled accounts have verified belongs to nobody | Give each account its own address. Disabling the others lets the last one sign in, but does not link its accounts at the sources |
| The same for a user from LDAP whose address looks right | Keycloak does not mark the address as verified | Turn on *Trust Email* only for company-controlled addresses, or let an administrator verify them |
| The same for a user from LDAP whom Keycloak lists | Keycloak cannot store the user, for example because two people in LDAP have one address, or a local account has it. While one import fails, other new people from LDAP can be missing too | Give each their own address. A sign-in or *Sync all users* on the LDAP provider stores the others, and the next read finds them |
| LDAP sign-in fails and searches return `503 authorization_unavailable` | Keycloak cannot reach the directory | Check the connection, certificate and search bases under **User federation**. Retry after the [next directory read](team-login.md#ldap-changes-and-outages) |
| LDAP sign-in fails but an existing token can still return `200` after access was removed | The directory rejects the bind account, so removals cannot take effect | Correct the bind password under **User federation → company** and check access after the next successful directory read |
| `503 authorization_unavailable` for everybody | The reader could not fetch the signing keys | Check that the reader reaches `identity.oidc.jwks_url` |
| `403 host_mismatch`, and `http refused code=host_mismatch` in the reader's log | The proxy does not pass the public `Host` | Set `proxy_set_header Host $host` |
| `403 invalid_argument` | The request has an `Origin` header | Do not call `/mcp` from a web page. The reader refuses all browsers |
| `config check` names `identity.oidc.issuer` | It differs from the issuer of the directory | Leave `issuer` out. fyrr then takes the one of the directory |

## Reference

### Tokens

fyrr serves a request with an access token only if all of this holds:

| Part of the token | Rule |
| --- | --- |
| Size | At most 16 KiB |
| Signature | RS256, by a key from `identity.oidc.jwks_url` whose `kid` is in the header. fyrr ignores header fields that name another key, such as `jku` |
| `typ` in the header | `at+jwt` (RFC 9068). With `identity.oidc.keycloak = true`: `JWT`, and a claim `typ` of `Bearer` |
| `iss` | Exactly `identity.oidc.issuer` |
| `aud` | A string or an array that contains `identity.oidc.audience` |
| `scope` | Separated by spaces, and contains `identity.oidc.scope` (`fyrr:read`) |
| `exp`, `nbf` | `exp` is in the future. `nbf`, if there, is not. No tolerance |
| `sub` | 1–512 bytes |

With an [Entra ID or Okta profile](identity.md#sign-in-with-microsoft-entra-id-or-okta)
(needs v0.3.0), two rules change. Entra requires `typ: JWT` in the header and
a space-separated `scp` string. Okta requires an absent header `typ` and a
`scp` array of strings. Both require the configured scope in `scp` and use the
immutable `oid` or `uid` for the lookup. The token must still have a bounded `sub`.

A token that breaks a rule gets `401 unauthorized` with a `WWW-Authenticate` header. If the
token is valid, but its issuer and user ID name no active person in the published directory, the
answer is `503 authorization_unavailable`.

### Signing keys

The reader fetches the keys (JWKS) from `identity.oidc.jwks_url`:

- **How often:** when a request needs them, at most once every 5 seconds. A token with an
  unknown `kid` also makes it fetch them.
- **How long it trusts them:** for 5 minutes after a successful fetch. So a key that you
  withdraw can still be accepted for up to 5 minutes.
- **Limits:** 16 keys, 256 KiB, 3 seconds. Redirects are not followed.

**What a key must look like:** RSA with exponent 65537 (`AQAB`) and 2048 to 4096 bits, and
a `kid` of its own in printable ASCII without spaces, at most 128 bytes. `alg`, `use` and
`key_ops` may be missing. If they are there, they must be `RS256`, `sig` and a list with
`verify`.

- **The whole set is refused** when one of these holds. The previous set then stays trusted
  until its 5 minutes are over.
  - The set breaks a limit.
  - A `kid` is missing, empty, too long or used twice.
  - No key in it is usable by type, exponent, length (`n` of 342 to 683 base64url characters)
    and metadata.
- **A single key that is not usable** does not spoil the others. A token that names it gets
  `401`.
- **While a fetch runs,** requests go on with the current keys. Once these are older than 5
  minutes, requests wait for the fetch, within their deadline. If it fails, they are refused.
- **Without a usable key,** `/readyz` and every token whose header is well formed get
  `503 authorization_unavailable`. A malformed header gets `401`.
- **After you correct the set,** the reader finds it at the next request once its keys are 5
  minutes old. A health check of `/readyz` is such a request. One with an unknown `kid` makes
  it look sooner.

### HTTP boundary

What the reader checks before it answers. [Limits](http-api.md#limits) has the numbers for
connections, sizes, deadlines and requests per minute.

- **`Host`** must be the host and port of `public_url`, on every route except `/readyz`.
  Otherwise the answer is `403 host_mismatch`.
- **`Origin`** is refused on every route, so browsers cannot call the reader.
- **The bearer is checked twice** on `/mcp` and the `/v1/` routes:
  1. **Before the body is read,** only against what is in memory. The reader answers `401`
     at once to a missing or malformed bearer, to an API key that is not in its copy of the
     published keys, and to a token that fails with a known signing key.
  2. **When the body has arrived,** completely: again for expiry and removal, then for the
     role, the namespace, the person and the rate. This is also when the reader fetches
     missing keys, within the deadline of the request.

| Route | What it does |
| --- | --- |
| `/mcp` | [MCP](mcp-tools.md) for the configured namespace |
| `/v1/…` | The [HTTP JSON API](http-api.md), for the namespace in the path. People who sign in reach only the namespace that the reader is configured for |
| `GET /readyz` | `200` when the reader can serve, else `503` |
| `POST /admin/refresh` | Makes the reader look for a new version at once |

**`GET /readyz`** makes no storage request, so use it for health checks:

- It is `503` once a version check has failed, or when the last good one is two intervals old.
  With API keys as the only way in, it also needs a current copy of the published keys. Without
  one it answers `503 authorization_unavailable`, while other requests get
  `503 storage_unavailable`.
- With the public `Host`, the body names the version that is served. With any other `Host`, as
  health probes send it, the body is empty.
- Until the first content is published, the reader answers every request with
  `503 {"error":"publication_unavailable"}`, under any `Host`. It looks again at every version
  check.

**`POST /admin/refresh`** needs `Authorization: Bearer` with the value of
`reader.http.operator_credential`. Without that setting the route does not exist (`404`).
More than one call in 5 seconds gets `429` with `Retry-After: 5`. You need it only when a
change must not wait: readers find new versions on their own every
`reader.version_check_interval`.

### Other directories

With another identity provider, set `issuer`, `audience` and `jwks_url` in
[`[identity.oidc]`](identity.md#identityoidc), and tell fyrr who the people are with a
[SCIM directory](identity.md#other-directory-providers) or a
[directory snapshot](identity.md#build-a-directory-snapshot).

SCIM uses the writer's administration listener, which also serves `/admin/status` and the
[write API](http-write.md). SCIM and the operator have separate credentials. A
listener that is not on loopback needs TLS in front of it and `tls_terminated = true`
([administration listener](reader-writer.md#the-administration-listener)).
