# Identity and access configuration

> **In short**
>
> - These are the `[identity…]` settings: who calls fyrr, how they prove it, and which
>   documents they may read.
> - Pick [how people reach fyrr](#choose-how-people-reach-fyrr) first. Each way needs other
>   settings.
> - Keep [`hashing_key`](#the-two-keys) the same on every host and for the life of the
>   namespace.
> - [HTTP login and users](http-users.md) sets up API keys and Keycloak step by step.

## Choose how people reach fyrr

| How people reach fyrr | Who is calling | What you set |
| --- | --- | --- |
| Over stdio: the MCP client starts `fyrr reader serve` | One person per process | `stdio_user` and `stdio_readers` in [`[identity]`](#identity) |
| Over HTTP with an API key | One agent role per key | [`[[identity.api_keys]]`](#identityapi_keys) |
| Over HTTP by signing in | Every person with their own account | [`[identity.oidc]`](#identityoidc) and a [directory](#identitydirectory) that knows the people |

API keys and sign-in work side by side. A reader with `[reader.http]` does not start
without at least one of them, unless [`public_read`](reader-writer.md#readerhttp) is on.
`config check` warns when both are missing. The writer needs neither, so you can remove
the last key and still publish that change.

### Reader tokens

A *reader token* is the right to read as somebody: `usr:<id>` for a person, `grp:<id>` for
a group. A document lists the tokens that may read it. A caller reads the documents that
list at least one of the caller's tokens.

| Who | Their reader token |
| --- | --- |
| A person from a directory | `usr:` and the e-mail address in lower case: `usr:ada@example.com` |
| A Keycloak group | `grp:keycloak:` and the group's ID in Keycloak |
| A SCIM group | `grp:scim:` and the `id` that fyrr returned when the group was created |
| A person or group that you define yourself | Any name you choose: `usr:me`, `grp:engineering` |
| An account at a synchronized source | Its form is on the [page of the connector](connectors/README.md), for example `usr:github.com:12345` |

You write them in the `readers` of a [source with fixed readers](configuration.md#sources),
in `stdio_readers`, and in the `readers` of an API key.

**A token in `stdio_readers` or of an API key counts in every source.** It also opens what a
`sync` source shares with an account or group of that name. For each `sync` source it counts
once more toward `max_tokens_per_user`.

## `[identity]`

| Key | Default | Meaning |
| --- | --- | --- |
| `stdio_user` | absent | The person a stdio reader acts for. Capital letters and spaces around the name are ignored. |
| `stdio_readers` | `[]` | The reader tokens of that person (`usr:<id>`, `grp:<id>`). See [one person over stdio](#one-person-over-stdio). |
| `hashing_key` | required | `{ env = "VAR" }`: the secret for the hashes of people and groups. See [the two keys](#the-two-keys). |
| `encryption_key` | absent | `{ env = "VAR" }`: the secret for stored people, groups and credentials. See [the two keys](#the-two-keys). |
| `max_tokens_per_user` | `5000` | 1–8192. A caller with more reader tokens gets `authorization_unavailable`. Other callers are unaffected. |
| `max_state_bytes` | `16MiB` | 1 MiB to 256 MiB. The most that the encrypted SCIM state may hold, as JSON. See [directory sizes](#directory-sizes). |
| `max_snapshot_bytes` | `16MiB` | 1 MiB to 256 MiB. The most that a directory snapshot may hold, as it is written. See [directory sizes](#directory-sizes). |
| `oidc` | absent | Sign-in over HTTP. See [`[identity.oidc]`](#identityoidc). |
| `api_keys` | `[]` | Keys for HTTP callers. See [`[[identity.api_keys]]`](#identityapi_keys). |
| `directory` | see below | Where people and groups come from. See [`[identity.directory]`](#identitydirectory). |

### One person over stdio

```toml
[identity]
stdio_user = "ada@example.com"
stdio_readers = ["usr:ada@example.com", "grp:engineering"]
hashing_key = { env = "FYRR_IDENTITY_KEY" }
```

- **Without a directory**, the person holds what `stdio_readers` lists. If `stdio_user` is
  their e-mail address, synchronized Google Drive, Slack and Jira Cloud sources that confirm
  this address add the person's account and groups. Slack and Jira Cloud then need
  `settings.corporate_domains`. [Self-managed GitLab](connectors/gitlab.md#match-by-company-e-mail-needs-v030)
  can also match the address after you check e-mail confirmation and set
  `settings.corporate_domains` (needs v0.3.0).
- **With a directory**, `stdio_user` must be the e-mail address of an active person in it.
  They hold `stdio_readers`, their own token, their groups and their linked accounts. If
  `stdio_user` is not active in the directory, stdio requests fail with
  `authorization_unavailable`, whatever `stdio_readers` says. **`stdio_readers` also counts
  when this person signs in over HTTP.**
- **For any other synchronized source**, add the person's account at the source to
  `stdio_readers` ([connect accounts to
  people](connectors/access.md#connect-accounts-to-people)).

To publish a change, restart a running `fyrr writer serve`, then run `fyrr writer commit`.

### The two keys

Create each with `openssl rand -hex 32`. Use two different secrets, and keep both.

| | `hashing_key` | `encryption_key` |
| --- | --- | --- |
| What it does | Published files hold people and groups only as keyed hashes (HMAC-SHA256), never by name | Encrypts what the writer stores for itself: directory snapshots, membership lists, SCIM state and credentials |
| Who needs its value | Every writer and every reader, the same value on all | The writer |
| When you need it | Always | With a `permissions = "sync"` source, a `snapshot` or `keycloak` directory, or `[writer.serve.admin]`, which SCIM uses. `config check` tells you |
| Format | Any text | 64 hexadecimal characters, which are 32 random bytes |

Do not change them in place:

- **Keep the original `hashing_key` on every host.** With another key, people can get
  `503 authorization_unavailable` and API keys can get `401`. Documents with synchronized
  readers or written through the [write API](http-write.md) can disappear from searches.
  Even a full sync skips unchanged documents.
  - **From v0.3.0**, `writer commit` and `writer serve` refuse a different key with
    `hashing_key_mismatch` before publishing. A `writer sync` of a source with
    `permissions = "sync"` checks the key before preparing documents or permissions.
    Readers with the original key keep working.
    The [first commit after an upgrade from 0.2](upgrades.md#upgrade-step-by-step)
    stores a check value for the key and cannot detect a change made at the same time.
    Until then, even a v0.3.0 worker cannot detect a wrong key during `writer sync`.
  - **After a refusal**, restore the original value on every host. If an older worker
    already prepared batches with the wrong key, **do not commit them**. Follow the
    recovery instructions below. Otherwise, restart the writer service or retry the
    refused command. If you ran `fyrr writer keys` with the wrong key, publish the API
    keys again with the original one.
  - **To recover from batches prepared with the wrong key or a first upgrade that used it**,
    restore a [backup](backup.md#copy-a-backup-back) from before the change with the
    original key or rebuild in a new location.
  - **To replace the key**, build every namespace of the deployment again under a new
    `storage.uri`, then point the readers there. In the old location, `fyrr writer keys` with the
    new key takes the API keys away from the namespaces that still use the old one.
- **A new `encryption_key`** makes stored snapshots unreadable for the writer. To replace
  it, [copy the namespace](backup.md#change-the-encryption-key).

## `[[identity.api_keys]]`

An API key lets a client call fyrr over HTTP without an identity provider. You state in the
configuration what each key may read and do:

```toml
[[identity.api_keys]]
name = "bugfix-agents"
key = { env = "FYRR_API_KEY_BUGFIX" }
readers = ["grp:engineering"]
```

[HTTP login and users](http-users.md#api-keys) shows how to create, connect and revoke one.

| Key | Default | Meaning |
| --- | --- | --- |
| `name` | required | Unique ID in the form of a source ID (`[a-z0-9][a-z0-9_-]{0,62}`). It names the key in this file. Storage holds only its hash. |
| `key` | required | `{ env = "VAR" }`: the secret. It is `fyrr_key_` and at least 43 characters from `[A-Za-z0-9_-]`, at most 16 KiB in all. Every key needs its own. |
| `readers` | `[]` | The [reader tokens](#reader-tokens) that the key acts with. A key with the role `read` needs at least one, other keys need none. |
| `roles` | `["read"]` | What the key may do: `read`, `write`, `list`, `admin`. At least one. See [roles](#roles). |
| `namespace_prefix` | absent | Limits the key to namespaces whose name starts with this: at most 63 characters from `[a-z0-9-]`. Elsewhere it gets `403 forbidden`. |
| `expires_at` | absent | Refuse the key at and after this RFC 3339 timestamp, for example `"2027-06-01T00:00:00Z"` (needs v0.3.0). |
| `sources` | absent | Restrict reads to these source IDs, for example `["handbook", "github"]` (needs v0.3.0). Supply at least one. Use `"_api"` for documents written over HTTP. |

The source list applies in each namespace. A document must still pass the key's
`readers` check. Other sources give no hits, records, filters or counts, even when
a query requests them explicitly. A source-limited key cannot read a namespace
report, freeze or delete a namespace. Writing documents also requires `"_api"` in the list.

Create a secret with `echo "fyrr_key_$(openssl rand -hex 32)"`.

### Roles

| Role | What the key may do |
| --- | --- |
| `read` | Search and fetch what its `readers` may read, over `/mcp` and the [JSON API](http-api.md) |
| `write` | [Write documents](http-write.md). Changes by filter and conditions need `admin` too. [Large sectioned upserts](http-write.md#sections-needs-v030) need `admin` and no `sources` restriction |
| `list` | See the [report of a namespace](http-api.md#namespace-report) and the [list of namespaces](http-api.md#listing-namespaces), limited to its `namespace_prefix` |
| `admin` | What `list` may do. Also [freeze](http-api.md#freezing-a-namespace) and [delete](http-api.md#deleting-a-namespace) a namespace. With `read` too: search [diagnostics](http-search.md#executed-search-path) and the [recall](http-search.md#recall) of the vector index |

A key without the role that a route needs gets `403 forbidden`.
[Routes](http-api.md#routes) lists the role of each route.

### Publish the keys

Two commands publish two different things. A new key can read after both:

| Command | What it publishes | Where |
| --- | --- | --- |
| `fyrr writer keys` | Which keys exist, with their roles, prefixes, expiry times and source limits, for the whole deployment | `api-keys.json` under the storage root |
| `fyrr writer commit` | What each key may read in this namespace | The identity of the namespace |

- **`writer keys` replaces the whole set.** Run it from a configuration that declares every
  key of the deployment, on a host that has all their variables. One variable that is unset
  or malformed fails the run. It writes nothing when the set is current.
- **Declare a key in the configuration of every namespace where it reads.** A commit gives
  it readers only if it has the role `read` and its prefix fits the namespace.
- **All namespaces of a deployment share one `hashing_key`**, because they share the set of
  keys.
- **Only the writer needs the secrets.** A reader needs no key's variable, but its file must
  declare at least one key. Without one, a private reader refuses every key with `401`, or
  does not start if it has no OIDC either.
- **Set the variable of every key wherever you commit or run `fyrr writer sync --directory`.**
  Both leave out a key whose secret is missing or malformed, and publish the others. The key
  then reads nothing. They warn about it on stderr and list it in `api_keys_left_out` of
  their output, and so does `fyrr writer serve`.
- **Two keys with the same secret** stop the commit.
- **`config check` finds** unset variables, malformed secrets and duplicates. With `--no-env`
  it does not look at the variables.

[If a key does not work](http-users.md#if-a-key-does-not-work) lists what each answer means.
[Security](security.md#api-keys) says how soon a removed key stops working.

## `[identity.oidc]`

People sign in at your identity provider, and their MCP client sends the access token with
each request. fyrr checks the token against these settings and looks the person up in the
[directory](#identitydirectory).

| Key | Default | Meaning |
| --- | --- | --- |
| `issuer` | required | The exact `iss` of accepted tokens. With a Keycloak directory it defaults to the issuer of the directory. |
| `audience` | required | The token's `aud`, a string or an array, must contain it. |
| `jwks_url` | required | Where the reader fetches the signing keys. With `keycloak = true` it defaults to `<issuer>/protocol/openid-connect/certs`. |
| `scope` | `fyrr:read` | The scope that a token must have. |
| `keycloak` | `false` | Accepts Keycloak's `JWT`/`Bearer` access tokens instead of `at+jwt`. On by default when `issuer` comes from a Keycloak directory. |
| `profile` | absent | Use `entra` or `okta` for [direct sign-in](#sign-in-with-microsoft-entra-id-or-okta). Incompatible with `keycloak = true` (needs v0.3.0). |
| `bind_external_id` | `false` | Bind a SCIM user without `subjects` by the profile's immutable ID in `externalId` (needs v0.3.0). |
| `authorization_server` | absent | Login server advertised to clients. Defaults to `issuer` (needs v0.3.0). |
| `advertised_scope` | absent | Scope in discovery and the authentication challenge. Defaults to `scope` (needs v0.3.0). |

- **With a Keycloak or SCIM directory**, `issuer` must equal the issuer of the directory,
  which binds every person. `config check` refuses a difference.
- **No setting is taken from a token.** All defaults come from this file, and a key you set
  always wins. A token never chooses the URL of the signing keys. `fyrr config show` prints
  the values in effect.
- [Tokens](http-users.md#tokens) lists every rule that a token must meet.

## `[identity.directory]`

The directory is the list of people and their groups. You need one when people sign in, or
when fyrr must know which account at a source belongs to whom.

| Key | Default | Meaning |
| --- | --- | --- |
| `provider` | `none` | `none`, `keycloak`, `scim` or `snapshot`. See [choose a provider](#choose-a-provider). |
| `sync_interval` | `15m` | How often `writer serve` reads a `keycloak` or `snapshot` directory. Also checks `links_file` with any provider, including SCIM (needs v0.3.0). |
| `verified_domains` | `[]` | Your corporate e-mail domains, required for Keycloak and SCIM. Only people with an address in them get access. |
| `credentials` | absent | `{ env = "VAR" }`: for Keycloak the client secret, or an admin bearer token without `client_id`. For SCIM the token that your identity provider sends. |
| `endpoint` | absent | Base URL of Keycloak: HTTPS, or HTTP to a loopback address such as `127.0.0.1`. HTTP to a name such as `localhost` is refused. |
| `realm` | absent | The Keycloak realm, required for Keycloak: at most 256 bytes. |
| `client_id` | absent | The Keycloak client whose service account reads the directory. |
| `issuer` | absent | The issuer that people sign in with, required for SCIM. For Keycloak it defaults to `<endpoint>/realms/<realm>`, and the URL rule of `endpoint` applies. |
| `links_file` | absent | Path of the [account links file](#link-source-accounts-to-people) on the writer host (needs v0.3.0). |
| `snapshot_file` | absent | Path of the [directory snapshot](#build-a-directory-snapshot), required for `snapshot`. |
| `max_clock_skew` | `10m` | At most `24h`: how far the clock of the machine that builds `snapshot_file` may run ahead of the writer's. |

Slack and Jira sources without `settings.corporate_domains` use `verified_domains` too.

### Choose a provider

| Provider | Choose it when | How changes arrive |
| --- | --- | --- |
| `none` | You use stdio or API keys only | Nothing is read |
| `keycloak` | People sign in with Keycloak | The writer reads people and groups every `sync_interval` |
| `scim` | Your identity provider can push people and groups over SCIM 2.0 | The provider pushes them to the writer |
| `snapshot` | You have another list of people | You build a file. The writer reads it every `sync_interval` |

To read a `keycloak` or `snapshot` directory at once, run `fyrr writer sync --directory`.

**If the provider read fails**, the last published directory stays in force, however old
it is. People who left can keep their access until a later read succeeds.
A failure of the [links file](#link-source-accounts-to-people) alone still allows
revocations. [Watch for failed reads](operations.md#causes-of-a-failed-directory-pull).

### Link source accounts to people

This needs v0.3.0. You can keep `permissions = "sync"` even when the source has no
verified e-mail addresses. Set `intervals.members` on the source. On the writer
host, run `fyrr writer unlinked-accounts`. It lists active accounts with no
match in the published membership data. It requires a terminal and refuses
redirection. `writer status --sources` shows only counts.

Add `links_file = "/etc/fyrr/links.json"` to your existing `[identity.directory]`.
Put the `source` and `account` from the command in the file, with the person's
primary directory e-mail. Copy the account exactly, without a `usr:` prefix.

```json
[
  {"source": "asana-ops", "account": "profile:asana-ops:alice", "person": "alice@example.com"}
]
```

Protect this file like the writer configuration. Replace it atomically. The writer
hashes the account and lowercased person before sealing the links in the directory.
The file replaces all links, including any in `snapshot_file`. Use `[]` to remove
all links. Publish that change before you stop using the file.

- An explicit link takes precedence over verified corporate e-mail. Remove it
  and a unique verified match can give access again.
- To refuse an account even with matching e-mail, list it with two different
  people. Neither gets access through that account.
- `fyrr writer serve` checks the file every `sync_interval` (default 15 minutes),
  including with SCIM. A pull publishes users, groups and links together.
  After the first publication, SCIM pushes keep the published links. To apply
  the file now, run `fyrr writer sync --directory`. A successful pull publishes the change
  immediately. A new reader sees it at startup. Allow up to two
  `reader.version_check_interval` periods (60 seconds by default) for a running
  reader to refuse a search that depended on the removed link.
- `directory_links_invalid` means the file is missing, unreadable or invalid.
  Check the path, permissions, JSON and `identity.max_snapshot_bytes`. Keycloak
  and snapshot pulls keep the published links and apply only revocations, such as
  disabling a user or removing a group member. New grants wait for a valid file.
  Fix the file and run the pull again.
- The first directory publication requires a readable, valid file. This also
  applies after a namespace copy. The first SCIM push returns `503` if it cannot
  load the file. During recovery the timer waits for provisioning or confirmation
  before publishing links. `writer namespace recovery confirm --directory` reads
  the file again, even for an empty SCIM directory.

### Keycloak

For Google Workspace or Microsoft Entra ID, see the [team server realm and offboarding steps](team-login.md).
[HTTP login and users](http-users.md#1-prepare-keycloak) has the steps. This section
explains who gets in, and why a read can fail.

**Who gets in.** A person needs an enabled account and a verified e-mail address in
`verified_domains`.

- **Two enabled accounts with the same verified address** (the realm setting *Duplicate
  emails*): the address belongs to neither. Their requests get
  `503 authorization_unavailable`, and everybody else is published. Once a single enabled
  account has the address, the next read maps it again.
- **Organization groups are left out.** Keycloak counts them but does not list them. The
  person gets the groups that are listed.
- **People from LDAP or another federated directory** are included, also with *Import Users*
  off. A person whom Keycloak cannot store is left out.
- **While Keycloak cannot reach the federated directory**, it leaves out the people it does
  not store. It lists the others as disabled, unless they are in its user cache. A read in
  that time can take their access away. They get `authorization_unavailable` until a later
  read finds them again.

**How much a read asks for.** With U users and G groups, a read makes about
2U + G + U/100 + 7 requests, for up to 16 users or groups at once. The whole read, retries
included, must finish within `--timeout` (default `10m`). A request that times out, loses its
connection or gets a `5xx` or `429` is tried 3 more times. fyrr waits 0.25 s, 0.5 s and 1 s
before them, or as long as the `Retry-After` of Keycloak says, at most 30 s.

**With `client_id`**, the writer requests a new access token when the old one expires. A
`401` after the expiry is tried once more. An earlier `401` and any `403` fail the read. A
token that you supply yourself, or one without a usable lifetime, must last for the whole
read.

**A group that moves during a read** can count twice. Keycloak cannot show all people at one
point in time. If a group moves from Ada to Bob after the writer read Ada and before it reads
Bob, both hold the group until the next successful read
([source polling](security.md#source-polling)). If that is not acceptable, export one
consistent revision and publish it as a [snapshot](#build-a-directory-snapshot).

### Other directory providers

#### SCIM

Your identity provider pushes people and groups to `/scim/v2` on the writer's
[administration listener](reader-writer.md#the-administration-listener):

```toml
[identity]
hashing_key = { env = "FYRR_IDENTITY_KEY" }
encryption_key = { env = "FYRR_ENCRYPTION_KEY" }

[identity.directory]
provider = "scim"
issuer = "https://sso.example.com"
credentials = { env = "FYRR_SCIM_TOKEN" }
verified_domains = ["example.com"]

[writer.serve.admin]
listen = "127.0.0.1:8081"
operator_token = { env = "FYRR_OPERATOR_TOKEN" }
```

What the identity provider must do:

- **Say how the person signs in.** Map the pairs of `issuer` and `subject` to `subjects` in
  the user extension `urn:fyrr:params:scim:schemas:extension:identity:2.0:User`. The issuer
  must be `identity.directory.issuer`. For [Entra ID and Okta](#sign-in-with-microsoft-entra-id-or-okta),
  you can use `externalId` instead.
- **Send `active: false` to disable a person.** Without `active`, a `PUT` keeps what the person
  has, and a new person is active. Disabling a person needs no commit. A new reader process
  sees the change at once. A running MCP session sees it at the next
  [version check](reader-writer.md#fresh-results), normally within
  `reader.version_check_interval` (30 s by default), at most two intervals later.
- **Send a corporate e-mail address.** fyrr takes the primary address, else the first one,
  else `userName`. A person whose address is not in `verified_domains` gets no access.
- **Send `If-Match: <meta.version>` when possible.** A stale version gets `412`.
  In 0.2, `PUT`, `PATCH` and `DELETE` require this header (`428` if missing).
  With v0.3.0 you can omit it. The writer still holds the lease during the change,
  but a late request can undo a newer one, even a deactivation.
- **Send changes one after another.** Finish the retries of one change before you send the
  next, or their order is lost.

**The reader token of a group** is `grp:scim:<id>`. The answer to `POST /scim/v2/Groups`
gives the `id`. A group that is created again gets a new `id`, also in a copy of the
namespace. Change the token wherever `readers` names it.

**Lists** take `startIndex`, `count` up to 1,000, and `eq` filters on `userName` (users
only), `displayName`, `id` or `externalId`. Sorting and bulk operations are not supported.
With v0.3.0, you can also find users by `emails.value` or `emails[type eq "work"].value`.
Also with v0.3.0, a name that contains `"` or `\` is found with these escaped as in JSON.
If another name equals the text as you sent it, that one is found instead.
To omit the member list, add `excludedAttributes=members` to a group list or a single
group read. Other projections are not supported.

**Removing members or e-mail addresses with `PATCH`:**

- With a `value` array, `remove` takes out the entries whose `value` it names. Other fields
  of an entry are ignored. An entry that is not in the list is no error, nor is a list that
  does not exist.
- Without `value`, or with `null`, it removes the whole list.
- Names of members compare without regard to ASCII case. Addresses compare in Unicode lower
  case, without the spaces around them.

| Answer | What it means | What to do |
| --- | --- | --- |
| `400` | The request is not valid. In a `remove`, for example, `value` is an empty array, or an entry has no `value`, an empty one or one over 4,096 bytes. Nothing changed | Correct the request |
| `409` with `scimType` `uniqueness` | Another person has the same user name or address | Correct the person |
| `409` with `scimType` `invalidValue` | The namespace holds the directory of another provider, which SCIM cannot take over. The log says `code=directory_of_another_provider` | Use a new namespace |
| `412` | The resource changed since you read it | Read it again, then repeat with its `meta.version` |
| `413` | The body is over 1 MiB, or the directory is over [its size](#directory-sizes) | Send less, or raise the limit |
| `503` with `Retry-After: 1` | Another change, a commit, a write or maintenance is busy, or the state of the namespace could not be read. Nothing was published | Try again after one second. If it goes on, check that the namespace exists |
| `503` without it | A read found no namespace | Create the namespace |
| The same | This writer has `writer.serve.committer = false` and takes no changes | Send changes to the writer that commits |
| The same | The namespace is read-only, or a newer fyrr release has written it | [Make it writable](http-api.md#freezing-a-namespace), or upgrade the writer |
| `500` | The change may or may not be published. The log says `event=scim_failed status=500 code=outcome_unknown` | Read the resource before you repeat the change |

A change has 30 seconds to read and write what it publishes. With v0.3.0, that time
includes waiting for a busy namespace. The writer then checks `If-Match` and applies
the change to the latest published users and groups. If time runs out, it answers
`503` and publishes nothing. Once the final write starts, the answer waits for
storage, however long that takes. If your client times out while waiting, the outcome
is unknown because the queued change can still finish.

##### Provision from Microsoft Entra ID or Okta

This setup needs v0.3.0. Provisioning and [sign-in](#sign-in-with-microsoft-entra-id-or-okta)
have been checked against documented requests and token shapes only. Tests
with a live Entra tenant, an Okta developer org, Claude and ChatGPT are still open.

1. Run the writer that commits with the SCIM settings above. Put an HTTPS proxy
   in front of `[writer.serve.admin]` and forward only `/scim/v2/` and its paths.
   Pass the `Authorization` header through. Keep the operator routes private.
   The Helm chart has no Service for this listener. Use a proxy in the writer pod
   or add a private Service and set `tls_terminated = true` on a non-loopback
   listener behind the proxy.
2. Use `https://<your-host>/scim/v2` as the base URL and the value of
   `FYRR_SCIM_TOKEN` as the bearer token. Keep `FYRR_OPERATOR_TOKEN` private.
   - **[Microsoft Entra ID](https://learn.microsoft.com/en-us/entra/identity/app-provisioning/use-scim-to-provision-users-and-groups)**.
     Add a non-gallery enterprise application. In automatic provisioning, enter
     the Tenant URL and Secret Token. Match `userPrincipalName` to `userName`,
     map `objectId` to `externalId` (replace the example's `mailNickname`),
     map `mail` to `emails[type eq "work"].value` and keep the mapping from
     `IsSoftDeleted` to its inverse, `active`. Include the work address on creation.
     Without a work entry in `emails`, that filter finds no match and a `PATCH`
     to that path returns `400 noTarget`. Send the full `emails` array first.
     Match groups by `displayName` and send `members`.
   - **[Okta](https://developer.okta.com/docs/api/openapi/okta-scim/guides/scim-20/)**.
     Enable SCIM 2.0 with HTTP Header authentication. Match on `userName`.
     Map the app username to `userName` and the primary email to the work
     address. Check that `externalId` on creation holds the Okta user ID
     ([`user.getInternalProperty("id")`](https://developer.okta.com/docs/reference/okta-expression-language/)).
     Enable user creation, updates and deactivation. Use Push Groups
     for group names and membership.
3. Test the connection and assign one user in a verified domain. Check that the
   provider can find the user again, update the name and set `active` to false.

The writer accepts booleans and the strings `"true"` and `"false"` in any case
for `active`. It discards unused standard user attributes such as `roles`, `locale`,
`password` and the enterprise extension. Unknown attribute names get `400`.

##### Sign in with Microsoft Entra ID or Okta

Use the same provider for provisioning and sign-in (needs v0.3.0). Add one of
the following tables to the writer and reader **before provisioning**. Replace
the placeholders and set `identity.directory.issuer` to the same `issuer`.
Keep the [HTTP reader](http-users.md) behind HTTPS at its public `/mcp` URL.

**Microsoft Entra ID.** Register the API for one tenant and request version 2
access tokens. Under *Expose an API*, register the exact public MCP URL,
including `/mcp`, as an Application ID URI. Otherwise a client that sends
`resource` can get [`AADSTS9010010`](https://claude.com/docs/connectors/building/troubleshooting.md).
Expose the delegated scope `mcp.access` and grant the client permission to it.
Use the API application's client ID as the audience. The
[login server and full scope](https://learn.microsoft.com/en-us/entra/agent-id/secure-mcp-server-with-entra-id)
are what the client needs. The [access token](https://learn.microsoft.com/en-us/entra/identity-platform/access-token-claims-reference)
carries the v2 issuer and the short scope.

```toml
[identity.oidc]
profile = "entra"
bind_external_id = true
issuer = "https://login.microsoftonline.com/<tenant-id>/v2.0"
jwks_url = "https://login.microsoftonline.com/<tenant-id>/discovery/v2.0/keys"
audience = "<api-client-id>"
scope = "mcp.access"
authorization_server = "https://login.microsoftonline.com/<tenant-id>/oauth21/2026-08"
advertised_scope = "https://mcp.example.com/mcp/mcp.access"
```

**Okta.** Use a [custom authorization server](https://developer.okta.com/docs/api/openapi/okta-oauth/guides/overview/)
with a dedicated API audience. Create the scope and allow it for the client
and assigned users in an access policy. Use the server's issuer and signing keys.

```toml
[identity.oidc]
profile = "okta"
bind_external_id = true
issuer = "https://<your-okta-domain>/oauth2/default"
jwks_url = "https://<your-okta-domain>/oauth2/default/v1/keys"
audience = "https://mcp.example.com/mcp"
scope = "fyrr:read"
```

**Check the connection.** Open `/.well-known/oauth-protected-resource` on
the reader's public host. Check `authorization_servers` and `scopes_supported`.
Open the advertised server's discovery document (append
`/.well-known/openid-configuration`). For [ChatGPT](https://developers.openai.com/plugins/build/auth.md),
`code_challenge_methods_supported` must include `S256`. Register the client's
redirect URI with the provider and use authorization code with PKCE.

Sign in as the assigned user and search for a document they can read.
A `401` means to check the [access token](http-users.md#tokens). For a `503`
affecting one person, check their active status, verified domain and mapping.
The profile matches the issuer and the Entra `oid` (GUID) or Okta `uid`
(20 letters or digits starting with `00u`). Explicit `subjects` take priority
and must contain that ID. Otherwise the writer uses `externalId` when enabled.
A `PUT` that omits it keeps the ID. Remove it with `PATCH` or disable the user
to revoke access. A login or email can be reassigned and cannot identify the user.

#### Snapshot file

`snapshot_file` holds the complete directory, in the format of
`schemas/directory-snapshot.schema.json`. The [next section](#build-a-directory-snapshot)
builds one. Two rules for whoever replaces it:

- **Replace the file in one step.** Write a new file completely, then rename it over the old
  one.
- **Install exports in the order in which they were made.** The writer publishes what the
  file holds when it reads it, and does not compare `built_at`. An older file installed last
  can bring back a right that was revoked.

`built_at` must be the time when the file was built. The writer refuses a file that is dated
more than `max_clock_skew` ahead of its own clock. A copy of a namespace also needs a file
that was [built after the copy](backup.md#snapshot-files). Until then, it serves none of the
rights that it carried.

### Build a directory snapshot

A snapshot names people, their groups, and which account at a synchronized source belongs to
whom. All names in it are hashed with `hashing_key`. This script needs only Python 3.11 or
newer:

```python
import datetime, hashlib, hmac, json, os

NAMESPACE = "company"                           # namespace.name
ISSUER = "https://sso.example.com/realms/acme"  # identity.oidc.issuer
KEY = os.environ["FYRR_IDENTITY_KEY"].encode()  # the value of identity.hashing_key

PEOPLE = {
    "alice@example.com": {
        "subject": "5f0c1c1e-alice",            # `sub` in her access token
        "groups": ["engineering"],              # she gets grp:engineering
        "accounts": {"asana-ops": "profile:asana-ops:alice"},  # source ID: her account
    },
}


def hashed(kind, value):
    parts = [part.encode() for part in ("fyrr-hmac-2", NAMESPACE, kind, value)]
    message = b"".join(len(part).to_bytes(8, "big") + part for part in parts)
    return f"{kind}:{hmac.new(KEY, message, hashlib.sha256).hexdigest()}"


users, groups, links = [], {}, []
for person, entry in PEOPLE.items():
    key = hashed("key", person)
    subjects = []
    if "subject" in entry:
        subject = f"oidc:{len(ISSUER.encode())}:{ISSUER}{entry['subject']}"
        subjects.append(hashed("key", subject))
    users.append({"key": key, "token": hashed("tok", "usr:" + person),
                  "active": entry.get("active", True), "subjects": subjects})
    for group in entry["groups"]:
        groups.setdefault(hashed("tok", "grp:" + group), []).append(key)
    for source, account in entry["accounts"].items():
        links.append({"source": source, "user": hashed("key", account), "principal": key})

snapshot = {
    "schema_version": "1.1",
    "namespace": NAMESPACE,
    "provider": "people-file",
    "built_at": datetime.datetime.now(datetime.UTC).isoformat(),
    "hashing": {"algorithm": "hmac-sha256", "key_id": "namespace-v1"},
    "users": users,
    "groups": [{"token": token, "members": members} for token, members in groups.items()],
    "links": links,
}
with open("directory.json.new", "w") as file:
    json.dump(snapshot, file)
os.replace("directory.json.new", "directory.json")
```

Point fyrr at the file:

```toml
[identity.directory]
provider = "snapshot"
snapshot_file = "/etc/fyrr/directory.json"
```

Then publish it, now and after every change:

```sh
fyrr writer sync --directory
```

What goes into `PEOPLE`:

- **The person** is their e-mail address in lower case. Their reader token is `usr:` and this
  address.
- **`subject`** is what a person needs to sign in over HTTP. Leave it out for
  people who only use stdio.
- **`accounts`** connects accounts at `sync` sources. The key is the `id` of the source. The
  value is the account without its `usr:`, in the form that the page of the connector shows.
- **When somebody leaves**, remove them, or add `"active": False` to their entry. Either
  ends their access.

How links behave:

- A link counts for one source. Repeat it for each source.
- A link that names two people grants nobody.
- A link wins over the match by verified corporate e-mail.
- **The source needs `intervals.members`.** Without it, people who are linked through a
  directory find nothing, and `config check` warns
  ([sources](configuration.md#sources)).

### Directory sizes

| Limit | Value | Applies to |
| --- | --- | --- |
| Users, groups | 100,000 of each | Keycloak and snapshot |
| Links | 100,000 | Every directory |
| Users and groups together | 100,000 | SCIM |
| Memberships | 1,000,000, and 100,000 in one group | Every directory |
| `identity.max_snapshot_bytes` | `16MiB` | The snapshot of every directory, including hashed links. The same limit applies separately to the links file |
| `identity.max_state_bytes` | `16MiB` | The encrypted SCIM state: users and groups with the attributes that were pushed |

**The byte limits are usually reached first** when people have many memberships, because
every membership adds to them. How many people fit into the defaults is not measured.

- **Over a limit, nothing is published.** Keycloak stops before it reads the users when their
  number cannot fit (`directory_pull_limit`). SCIM answers `413` without a `scimType`.
- **With SCIM, raise both byte limits together**, because the snapshot grows with the state.
- **Each SCIM change writes the whole state again**, so changes get slower as it grows.
- **A SCIM request and the resource it results in** may each hold 1 MiB. Inside one `PATCH`,
  a step may exceed that if a later step makes the resource smaller. All steps succeed or
  fail together.
- **If you lower a limit below what is stored**, further SCIM changes are refused until you
  raise it again. What is stored still works, and other changes of identity go on.

### When a directory is not published

`fyrr writer sync --directory` prints the code, and `fyrr writer serve` logs it:

| Code | What it means | What to do |
| --- | --- | --- |
| `directory_pull_failed` | Keycloak refused, or did not answer as expected | Look up the [cause](operations.md#causes-of-a-failed-directory-pull) in the log |
| `directory_pull_incomplete` | People, groups or their counts did not agree, also at a second look | None at first: the next read can succeed. If it repeats, look for a cause under [Keycloak](#keycloak) |
| `directory_pull_timeout` | The read took longer than `--timeout` | Raise it |
| `directory_pull_limit` | The directory is over a [limit](#directory-sizes) | Raise `identity.max_snapshot_bytes`, or publish fewer people |
| `directory_pull_unsupported` | The provider is `none`, or `scim` without `links_file` | Leave out `--directory` |
| `directory_links_invalid` | The [links file](#link-source-accounts-to-people) could not be loaded. Users and groups can still change | Fix the file and pull again |
| `directory_snapshot_unavailable` | `snapshot_file` is missing or cannot be read | Check the path and its permissions |
| `directory_snapshot_invalid` | The file breaks the schema, is for another `namespace` or `hashing`, or its `built_at` is more than `max_clock_skew` ahead | Build it again, and check the clocks of both machines |
| `directory_snapshot_stale` | The read started before the published one, by the clock of its host | Synchronize the clocks of the writer hosts |
