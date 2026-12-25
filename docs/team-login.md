# Company sign-in with Keycloak

Use Google Workspace or Microsoft Entra ID to search the [team server](team-server.md).
Every eligible person can read the sample handbook. Only members of the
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

From a checkout, copy the example and its sample files. Check that the
Compose project name `fyrr-login` is unused.

```bash
mkdir -m 700 "$HOME/fyrr-login" &&
  cp -R examples/team-server examples/quickstart "$HOME/fyrr-login/"
cd "$HOME/fyrr-login/team-server"
export FYRR_HOST=fyrr.example.com SSO_HOST=sso.example.com COMPANY_DOMAIN=example.com
```

## Register one company login

Use the exact web redirect address
`https://sso.example.com/realms/team/broker/company/endpoint` for either
provider. The [realm](../examples/team-server/team-realm.json) trusts the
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

## Start the server

The [setup script](../examples/team-server/setup-keycloak) replaces the
sample key grants in `fyrr.toml`, generates secrets and selects the
[Compose overlay](../examples/team-server/keycloak.yaml) in `.env`. Fill
`IDP_CLIENT_ID` and `IDP_CLIENT_SECRET` in that file with the provider's
values in single quotes. Keep it private and back it up with the index.

```bash
docker compose config --quiet
docker compose up --wait
```

If Caddy stays unhealthy, check DNS, port 443 and `docker compose logs caddy keycloak`.
Open `https://sso.example.com/admin/` as `bootstrap` with
`KC_BOOTSTRAP_ADMIN_PASSWORD` from `.env`. Create a permanent administrator,
test it and remove the temporary one. Switch to **team**. Keycloak
[skips existing realms](https://www.keycloak.org/server/importExport).
Change provider credentials in **Identity providers → company** after import.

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

## Try Claude Code first

With a v0.3.0 reader, send colleagues the [setup page](connect.md#the-team-setup-page)
at `https://fyrr.example.com/`. The example enables it and shows the public
client ID `fyrr-mcp`. The pinned 0.2 image serves no page. Use the command below.

```bash
claude mcp add --scope user --transport http --client-id fyrr-mcp fyrr https://fyrr.example.com/mcp
```

Open `/mcp`, authenticate with the company provider and ask for the backup
procedure. The [Claude Code callback](https://code.claude.com/docs/en/mcp)
is `http://localhost/callback` with a port chosen at login. For a second
person, sign in once, then add them to **Users → Groups → Join group →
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
| OpenCode | After adding the server, run `opencode mcp auth fyrr`. Allow `http://127.0.0.1/mcp/oauth/callback`. |
| VS Code | Start `fyrr` from **MCP: List Servers**. Allow `http://127.0.0.1/` and `https://vscode.dev/redirect`. |

## First answer and removal

A brokered account usually appears in Keycloak only at first sign-in.
The writer pulls the directory every `30s`. Allow another `5s` for batching,
the time to commit and up to two `5s` reader checks. Retry a first
`503 authorization_unavailable`. If it persists, check **Enabled**, **Email
verified**, the domain and [directory errors](http-users.md#6-troubleshooting).

**Disabling someone at Google or Microsoft alone leaves their Keycloak
account active.** Block them there, then disable their account in **team →
Users** in Keycloak and sign them out of active sessions. Keep the account
disabled to prevent another first login. The same pull and publication
delays apply. A failed pull leaves the last grants in force. For urgent
removal, [block access immediately](security.md#end-access-at-once).

In [one local run](assets/team-login-run.json), first search results took
24 seconds from account creation and sign-in. An existing token was refused
after 30 seconds from disabling the account. These are observations on five
documents. The [test](../scripts/check-team-login) imported the realm,
signed in two local users with authorization codes and PKCE, pulled their
directory, checked both result sets and retried the disabled user's token.
It used Caddy HTTPS for login and search, and shared loopback for the
directory and signing keys. We did not test a live Google Workspace or
Microsoft Entra tenant, public certificate issuance or the AI clients themselves.
