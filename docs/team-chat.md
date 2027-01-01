# Team chat with Open WebUI

Ask about the handbook in a browser. The [Compose overlay](../examples/team-server/open-webui.yaml)
adds [Open WebUI](https://github.com/open-webui/open-webui) behind the team
server's Caddy proxy. Choose one setup for a fresh chat volume.

- **Shared key** gives every chat the same handbook access.
- **Company login** lets each person search with their own rights. Use it
  if some people may read payroll and others may not.

Open WebUI is a separate product with its [own license](https://github.com/open-webui/open-webui/blob/v0.14.3/LICENSE).
**The model receives the question and the passages that fyrr returns.**
With a hosted model those leave your company. Use a local model for private
data and protect the chat volume, which holds conversation history.

**Choose a chat administrator who may read everything in fyrr.** The
overlay blocks the usual administrator views of other people's chats
and bulk exports. An administrator can still read every conversation
and use each signed-in person's fyrr access, for example by installing
an Open WebUI [Function](https://docs.openwebui.com/getting-started/quick-start/connect-a-provider/starting-with-functions/).

## Prepare the chat

Start either the [API key server](team-server.md#give-the-team-an-address)
or the [Keycloak server](team-login.md). Use public DNS and HTTPS on port
443 for both. Point a new name, such as `chat.example.com`, at the same
host. Keep access restricted to the administrator during setup.

In the copied `team-server` directory, create a private file for Open WebUI.
After creating it, set the URL and key for an OpenAI-compatible model with tool calling.
Use an address reachable from the container. Keep `WEBUI_SECRET_KEY` across
restarts. The writer reads `.env`, so put model credentials only in `.env.chat`.

```bash
(
  umask 077
  set -C
  cat > .env.chat <<EOF
WEBUI_SECRET_KEY=$(openssl rand -hex 32)
OPENAI_API_BASE_URL=https://model.example.com/v1
OPENAI_API_KEY=
EOF
)
```

Replace the example addresses below. Run only the block for your server.

## Shared key

The [team server](team-server.md) already has an `ADA_KEY` for the handbook.
The overlay passes it to Open WebUI as a Bearer token. Sign-ups are closed.
Use the generated administrator password from `.env.chat` to sign in, then
add accounts for your team. Never share the administrator password.

```bash
cat >> .env <<'EOF'
COMPOSE_FILE=compose.yaml:open-webui.yaml
CHAT_HOST=chat.example.com
CHAT_AUTH=bearer
EOF
echo WEBUI_ADMIN_EMAIL=admin@example.com >> .env.chat
echo "WEBUI_ADMIN_PASSWORD=$(openssl rand -hex 20)" >> .env.chat
docker compose up --wait
```

## Company login

1. In Keycloak, open **team → Clients → fyrr-mcp**. Add
   `https://chat.example.com/oauth/oidc/callback` to **Valid redirect URIs**
   and save. Keep the existing addresses.
2. In the Keycloak project's `.env`, extend the existing Compose file list.
   The public client uses PKCE. It needs no client secret.

```bash
sed -i '/^COMPOSE_FILE=/s/$/:open-webui.yaml/' .env
echo CHAT_HOST=chat.example.com >> .env
cat >> .env.chat <<'EOF'
OPENID_PROVIDER_URL=https://sso.example.com/realms/team/.well-known/openid-configuration
OPENID_REDIRECT_URI=https://chat.example.com/oauth/oidc/callback
OAUTH_CLIENT_ID=fyrr-mcp
OAUTH_CODE_CHALLENGE_METHOD=S256
ENABLE_OAUTH_SIGNUP=true
ENABLE_PASSWORD_AUTH=false
ENABLE_LOGIN_FORM=false
DEFAULT_USER_ROLE=user
EOF
docker compose up --wait
```

3. Sign in first at `https://chat.example.com` through Keycloak. The first
   account becomes administrator. Later accounts get the user role.
4. Under **Settings → Integrations**, check the [MCP connection](https://docs.openwebui.com/features/tools/mcp/).
   The overlay selects **MCP (Streamable HTTP)**, URL
   `https://fyrr.example.com/mcp`, ID `fyrr` and **OAuth** (`system_oauth`).
   This forwards the user's Open WebUI login token. The OAuth 2.1 options
   start a separate login. Keep `fyrr:read` in Open WebUI's own
   `OAUTH_SCOPES` alongside `openid email profile`. Sign in again after
   changing scopes. When your Keycloak session ends, sign in again to
   use the fyrr tools.

## Ask a question

In [Settings → Models](https://docs.openwebui.com/features/models/model-settings/),
save the base model and grant your team read access. Otherwise only the
administrator may see it. In a new chat select the model, open **+ → Tools**
and enable **fyrr**. Ask *What are the salary bands? Show the source file.*

Check the `fyrr_search` result. In the sample, only a member of `finance`
should find `payroll/salaries.md`. Its `source_uri` is a local file path.
The sample provides no clickable web link to that file. For a web source,
ask the model to cite the returned `source_uri` and check it against the tool result.

Remove the person from **finance** in Keycloak. Allow up to two minutes
on a healthy sample server, then repeat in a **new chat**. A previous
answer can still contain the text. If payroll still appears, check the
[directory pull](team-login.md#first-answer-and-removal) and confirm that
the connection uses OAuth. Never reuse the shared-key chat volume for
company login.

Open WebUI [saves connections](https://docs.openwebui.com/reference/env-configuration/)
on first start. If you change `OPENAI_API_BASE_URL` in `.env.chat`, also
update **Settings → Connections**. If you rotate `ADA_KEY` in `.env`,
update the Bearer token under **Settings → Integrations → fyrr**.

## What we tested

Both tests used Open WebUI 0.14.3, Keycloak 26.7.5 and fyrr 0.2.0.

### Automated access check

The [stand-in model](../scripts/team-chat-model.py) always calls search
and echoes its results. The [automated check](../scripts/check-team-chat)
found all four tools and searched with the shared key. The test used curl
with browser session binding off in the test container only.

Two local Keycloak users asked the same question. Only the finance member
received the payroll file. In [one run](assets/team-chat-run.json) it
disappeared from new results 30 seconds after group removal.

### Local model trial

**Qwen3.5-4B searched in all six chats and gave a final answer in five.**
We ran Unsloth's `Q4_K_M` GGUF (revision `e87f176479d0`) locally on CPU
with llama.cpp build 13409, reasoning off, temperature 0 and a 16,384-token
context.

We used the Open WebUI chat completions API without a browser. To repeat
the trial, use the [sample folders](../examples/quickstart) and two Keycloak
accounts, one in `finance`. Enable all four fyrr tools. Ask each question
in a fresh chat per account, with no custom prompt or forced tool call.

| Question | Searches outside finance | Searches in finance |
| --- | ---: | ---: |
| How do I restore a backup? Show the source file. | 1 | 1 |
| On what day do checkout releases go out, and who must sign off first? Show the source file. | 1 | 1 |
| What are the salary bands? Show the source file. | 4 | 2 |

We counted 10 recorded `fyrr_search` calls with results, including retries.
A citation alone did not count. All four handbook answers were correct and
named the source file. Only the finance member found `payroll/salaries.md`
and correctly reported that it lists no amounts. The other salary chat ran
out of context after its fourth search.

Of 21 follow-up `fyrr_fetch` attempts, 17 failed, including calls stopped
as duplicates. Six chats are too few to predict how often a model will search.
