# Company sign-in with Keycloak

Use Google Workspace, Microsoft Entra ID or [your directory](#ldap-or-active-directory)
to search the [team server](team-server.md). Members of the `team` group
can read the sample handbook. Only members of the
Keycloak group `finance` can also find `payroll/salaries.md`.

Start with sample files and a fresh Compose project. This single-host example
uses Keycloak's [development database](https://www.keycloak.org/server/db).
Before production, use a supported external database, back it up and restrict
[administration access](https://www.keycloak.org/server/reverseproxy).

## Prepare two addresses

Use Linux amd64, Docker Compose 2.24.4 or later, Bash and OpenSSL. Point
`fyrr.example.com` and `sso.example.com` at the server in public DNS and allow
inbound TCP 443. Substitute your names throughout. Caddy gets public
certificates for both. The writer and reader reach Keycloak through Caddy
at the same HTTPS name as users. Plain HTTP between containers fails
fyrr's [URL check](identity.md#identitydirectory).

From a [checkout](https://github.com/fyrr-ai/fyrr) of fyrr, copy the example
and its sample files. Check that the Compose project name `fyrr-login` is unused.

```bash
mkdir -m 700 "$HOME/fyrr-login" &&
  cp -R examples/team-server examples/quickstart "$HOME/fyrr-login/"
cd "$HOME/fyrr-login/team-server"
export FYRR_HOST=fyrr.example.com SSO_HOST=sso.example.com COMPANY_DOMAIN=example.com
```

## Register one company login

For Google and Microsoft, use the exact web redirect address
`https://sso.example.com/realms/team/broker/company/endpoint`.
The [realm](../examples/team-server/team-realm.json) trusts the
provider's email addresses. Only admit employees whose email your company
controls. Restrict app assignment to them, including in tenants with guests.

### Google Workspace

1. In a Google Cloud project in your organization, open **Google Auth Platform**.
   Set up branding and choose **Internal** under **Audience**.
2. In **Clients**, create a [Web application](https://developers.google.com/identity/protocols/oauth2/web-server).
   Add the redirect address above under **Authorized redirect URIs**. Save
   the client ID and secret.
3. Set `COMPANY_DOMAIN` to the Workspace hosted domain. Run this once.

```bash
IDP=google ./setup-keycloak
```

### Microsoft Entra ID

1. In **App registrations**, [register an application](https://learn.microsoft.com/en-us/entra/identity-platform/quickstart-register-app).
   Choose accounts in this organizational directory only. Select **Web**
   and enter the redirect address above.
2. Check that **API permissions** includes delegated Microsoft Graph
   `User.Read`. Under **Certificates & secrets**, create a client secret.
   Save its **Value**, the **Application (client) ID** and **Directory (tenant) ID**.
3. Use the directory ID below. Set `COMPANY_DOMAIN` to the email domain.

```bash
IDP=microsoft TENANT_ID=11111111-2222-3333-4444-555555555555 ./setup-keycloak
```

### LDAP or Active Directory

People enter their directory password in Keycloak. Only Keycloak talks to
LDAP. You need `jq` and an account with **read-only** access to people,
their account status and group membership. Restrict both search bases to
employees and groups you trust. Keycloak treats `mail` as verified. Your
company must control it and give each person a unique address.

Keycloak verifies the certificate and host name. For a private CA,
export `LDAP_CA` with the path to its PEM certificate before setup.
Keycloak adds it to its
[truststore](https://www.keycloak.org/server/keycloak-truststore).
For StartTLS, replace the first export below with
`export LDAP_URL=ldap://ldap.example.com:389 LDAP_STARTTLS=true`.
Plain LDAP is refused.

```bash
export LDAP_URL=ldaps://ldap.example.com:636
export LDAP_USERS_DN='ou=People,dc=example,dc=com'
export LDAP_GROUPS_DN='ou=Groups,dc=example,dc=com'
export LDAP_BIND_DN='cn=fyrr,ou=Services,dc=example,dc=com'
IDP=ldap ./setup-keycloak
```

- **OpenLDAP** uses `inetOrgPerson` with `uid`, `givenName`, `sn` and `mail`.
  Groups are `groupOfNames` with member DNs in `member`. The user filter
  excludes accounts with `pwdAccountLockedTime`. Check that your password
  policy sets it and the bind account can see it. A password change alone
  does not revoke a token.
- **Active Directory** needs `export LDAP_VENDOR=ad` before setup. Sign in
  with `sAMAccountName`. The [mapper](../examples/team-server/ldap.jq)
  uses `objectGUID` and reads the disabled flag in `userAccountControl` on
  each lookup. It searches `group` entries recursively with
  `LDAP_MATCHING_RULE_IN_CHAIN`, so membership through a nested group
  counts. Include the parent groups in the group search base.

Use unique group names (`cn`) across the search base. The mapper matches
them to top-level Keycloak groups. The sample expects `team` and `finance`.
LDAP users get no default group. Manage membership in the directory only.

## Start the server

The [setup script](../examples/team-server/setup-keycloak) replaces the
sample key grants in `fyrr.toml`, generates secrets and selects the
[Compose overlay](../examples/team-server/keycloak.yaml) in `.env`. For LDAP,
fill `LDAP_BIND_PASSWORD` in that file. For Google or Microsoft, fill
`IDP_CLIENT_ID` and `IDP_CLIENT_SECRET`. Enclose the values in single
quotes. In `LDAP_BIND_PASSWORD`, write `"` as `\"` and `\` as `\\`.
Keep the file private and back it up with the index.

```bash
docker compose config --quiet
docker compose up --wait
```

If Caddy stays unhealthy, check DNS, port 443 and `docker compose logs caddy keycloak`.
Open `https://sso.example.com/admin/` as `bootstrap` with
`KC_BOOTSTRAP_ADMIN_PASSWORD` from `.env`. Create a permanent administrator,
test it and remove the temporary one. Switch to **team**. Keycloak
[skips existing realms](https://www.keycloak.org/server/importExport).
After import, change credentials in **User federation → company** for LDAP
or **Identity providers → company** for Google and Microsoft.

For LDAP, Keycloak imports users before the first writer starts. To grant
a different group access, open **Groups** in **team**. If the group is
missing, open **User federation → company → Mappers → groups** and sync
LDAP groups to Keycloak. Open the group and copy its UUID from the address
bar. Prefix it with `grp:keycloak:` in that source’s `readers` in `fyrr.toml`.
For example, the sample payroll source uses the following grant.

```toml
readers = ["grp:keycloak:e3512596-f9d7-4964-bc51-4391200755df"]
```

After changing `readers`, run `docker compose up -d --force-recreate --no-deps writer`
and check both result sets after the next source sync.

The `fyrr-directory` service account has `realm-management`'s `view-users`
role. Only the writer uses it. The public `fyrr-mcp` client uses PKCE
(S256). Its default scope `fyrr:read` adds the audience `fyrr`.
After import, `keycloak-init` uses the temporary administrator to hide
`offline_access` from discovery. It keeps Keycloak’s built-in scopes and
does not grant `offline_access` to `fyrr-mcp`. On later starts it skips
sign-in if the scope is already hidden.

Before upgrading an existing **team** realm, open **Client scopes →
offline_access → Settings**. Turn off **Include in OpenID Provider Metadata**
and save. If you already removed `bootstrap`, this lets the reader start
without it.
This changes discovery for the whole realm. When Keycloak advertises
`offline_access`, Claude Code, Codex and OpenCode request it and get `invalid_scope`.

## Add a key for a script

A nightly job can search alongside people who sign in. Its API key has
only the rights in its own `readers`. It inherits no person's group
memberships. This example grants access to the sample handbook only.
For other sources, copy the appropriate group ID from their `readers`.

Keep API keys in a private `.env.keys` file and back it up with `.env`.
The writer reads every variable in `.env.keys`, so keep the credentials
of Keycloak and your sign-in provider in `.env`. Credentials of
[connectors](team-server.md#add-a-source) belong in `.env.keys`. Run this
once in the server directory.

```bash
(umask 077; echo "NIGHTLY_KEY=fyrr_key_$(openssl rand -hex 32)" >> .env.keys)
cat >> fyrr.toml <<'TOML'

# BEGIN nightly
[[identity.api_keys]]
name = "nightly"
key = { env = "NIGHTLY_KEY" }
readers = ["grp:keycloak:19249955-246b-4acd-9747-9cdf802dfb3c"]
# END nightly
TOML
docker compose up --wait --force-recreate --no-deps writer reader
```

Recreate the reader for the first key so it starts checking published
keys. For later additions, recreate just the writer. It publishes the
complete key list at startup and the grants at its next commit. Give the
job only `NIGHTLY_KEY` through a secret manager and use it as a
[bearer token](http-users.md#api-keys).

To revoke the key, remove both entries and recreate just the writer,
even for the last key. The reader should return `401` for the old key
within two five-second checks after successful publication. If publication
fails, the old key can still work. See [revocation](security.md#api-keys).

```bash
sed -i '/^# BEGIN nightly$/,/^# END nightly$/d' fyrr.toml
sed -i '/^NIGHTLY_KEY=/d' .env.keys
docker compose up --wait --force-recreate --no-deps writer
docker compose logs writer
```

## Try Claude Code first

With a v0.3.0 reader, send colleagues the [setup page](connect.md#the-team-setup-page)
at `https://fyrr.example.com/`. The example enables it and shows the public
client ID `fyrr-mcp`. The pinned 0.2 image serves no page. Use the command below.

```bash
claude mcp add --scope user --transport http --client-id fyrr-mcp fyrr-team https://fyrr.example.com/mcp
```

Open `/mcp`, authenticate with the company provider and ask for the backup
procedure. The [Claude Code callback](https://code.claude.com/docs/en/mcp)
is `http://localhost/callback` with a port chosen at login. Choose a second
person who belongs to `finance` in LDAP. For Google or Microsoft, have
them sign in once, then add them to **Users → Groups → Join group →
finance** in the team realm. Ask each person to search for salaries.

Use `https://fyrr.example.com/mcp` and client ID `fyrr-mcp` without a secret.
Hosted clients need to reach both HTTPS addresses. Claude’s custom connector
requires HTTPS on port 443. Use a URL without a custom port.

For an existing **team** realm, add the OpenCode and VS Code redirects
below by hand under
**Clients → fyrr-mcp → Valid redirect URIs**. Keep the existing entries.
Keycloak accepts the client’s chosen loopback port when you omit it here.

| Client | Setup and allowed redirect |
| --- | --- |
| [Claude](https://support.claude.com/en/articles/11175166-get-started-with-custom-connectors-using-remote-mcp) | Add a custom connector with **Your own OAuth client**. Use `https://claude.ai/api/mcp/auth_callback`. |
| [ChatGPT](https://developers.openai.com/plugins/build/auth) | Select OAuth with a public client. The realm allows `https://chatgpt.com/connector_platform_oauth_redirect`. If the app shows a callback ID, add that exact URI to the client in Keycloak. |
| [Cursor IDE](https://forum.cursor.com/t/oauth-redirect-uri-changed-from-cursor-to-http-localhost-for-streamable-http-mcp/165019) | Set `url` and `"auth": {"CLIENT_ID": "fyrr-mcp"}` in the [MCP entry](connect.md#cursor). Use `http://localhost:8787/callback`. |
| [Codex](https://developers.openai.com/codex/mcp) | Use [the Codex command](http-users.md#5-connect-an-mcp-client). Check the printed callback against `http://127.0.0.1/callback` or `http://127.0.0.1/callback/*` for an ID. |
| OpenCode | After adding the server, run `opencode mcp auth fyrr-team`. Allow `http://127.0.0.1/mcp/oauth/callback`. |
| VS Code | Start `fyrr-team` from **MCP: List Servers**. Allow `http://127.0.0.1/` and `https://vscode.dev/redirect`. |

## First answer and removal

A brokered account usually appears in Keycloak only at first sign-in.
The writer pulls the directory every `30s`. Allow another `5s` for batching,
the time to commit and up to two `5s` reader checks. Retry a first
`503 authorization_unavailable`. If it persists, check **Enabled**, **Email
verified**, the domain and [directory errors](http-users.md#6-troubleshooting).

### LDAP changes and outages

Remove group membership in the directory. To end access for existing
tokens, lock the account in OpenLDAP, disable it in Active Directory
or delete it in either directory.
Keycloak reads membership and account status without a user cache.
No administrator action in Keycloak is needed.

The [test](../scripts/check-team-login) used OpenLDAP, a private CA,
three directory users and five documents. In [one LDAPS run](assets/team-ldap-run.json)
we kept the original access tokens and made these changes.

- **Remove a user from `finance`.** Payroll disappeared after 20 seconds.
  The handbook stayed visible.
- **Lock that user and delete another.** The reader refused both tokens after 59 seconds
  with `503 authorization_unavailable`. The first pull reported
  `directory_pull_incomplete` and the next published the removal.
- **Stop LDAP.** Keycloak showed an authentication error (HTTP 400) and
  issued no login code. The reader refused the remaining user's
  existing token after 31 seconds with the same `503`.

Times depend on the directory and sync schedule. Until an update succeeds,
previous grants can still work. Check the LDAP connection in **User
federation → company** and retry after the next pull. For urgent removal,
[block access immediately](security.md#end-access-at-once).

We ran the same checks over LDAPS and StartTLS with direct OpenLDAP
group membership. We did not run Active Directory or test nested groups
and Windows account flags live.

### Google and Microsoft

**Disabling someone at Google or Microsoft alone leaves their Keycloak
account active.** Block them there, then disable their account in **team →
Users** in Keycloak and sign them out of active sessions. Keep the account
disabled to prevent another first login. The same pull and publication
delays apply. A failed pull leaves the last grants in force. For urgent
removal, [block access immediately](security.md#end-access-at-once).

**How long a sign-in lasts.** The sample realm keeps it for 10 hours, also
after a pause, so each person signs in about once per working day in each
client. Someone who is disabled only at Google or Microsoft can therefore
keep access until those 10 hours end. To shorten this time, lower **Realm
settings → Sessions → SSO Session Idle** and **SSO Session Max** in Keycloak.
An existing realm keeps its own values.

In [one local run](assets/team-login-run.json), first search results took
24 seconds from account creation and sign-in. An existing token was refused
after 30 seconds from disabling the account. These are observations on five
documents. The [test](../scripts/check-team-login) imported the realm,
signed in two local users with authorization codes and PKCE, pulled their
directory, checked both result sets and retried the disabled user's token.
It used Caddy HTTPS for login and search, and shared loopback for the
directory and signing keys. We did not test a live Google Workspace or
Microsoft Entra tenant, public certificate issuance or the AI clients themselves.
