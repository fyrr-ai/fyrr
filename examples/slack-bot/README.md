# Search fyrr in Slack

Try `/fyrr backup schedule` in a channel. Only you see up to three matching
passages, with links for web sources. Use `/fyrr dm backup schedule` to search
again in a direct message, or message the bot directly. Share results yourself
only with people allowed to read them. No language model runs.

[Ephemeral delivery](https://docs.slack.dev/reference/methods/chat.postEphemeral/)
can fail silently. If Slack reports a failure the bot tries a DM. Slack receives
your question and results. DMs can persist under your workspace retention policy.

## Set up one workspace

1. Create a Slack app with bot scopes `commands`, `chat:write`, `im:write` and
   `im:history`. Enable messages in App Home. Install it and invite the bot to
   the channels where you want ephemeral replies.
2. Run as a dedicated account. Have your secret manager set `SLACK_BOT_TOKEN`
   and `SLACK_SIGNING_SECRET`. Set `SLACK_TEAM_ID` to the workspace ID,
   `FYRR_READER` to your HTTPS reader origin without `/mcp`, `FYRR_NAMESPACE`
   to the namespace and `FYRR_TOKENS` to a private directory outside the
   checkout on encrypted local storage. From the repository root run

   ```sh
   uv run --locked --project clients/python python examples/slack-bot/slack_bot.py
   ```

3. Proxy HTTPS POSTs to `127.0.0.1:8088`. Preserve the raw body and Slack
   signature headers. Disable request logging and set time and size limits.
   Use this HTTPS URL for the `/fyrr` command and Event Subscriptions.
   Subscribe to the `message.im` bot event. Reinstall if Slack requests it.
4. Verify each person's workspace, Slack member ID and reader identity out
   of band. As the service account, replace `U123` with that ID and enter
   their personal [reader access token](../../docs/http-users.md) or unique
   read-only key at the hidden prompt. Never send tokens through Slack.

   ```sh
   uv run --locked --project clients/python python examples/slack-bot/slack_bot.py link U123
   ```

The bot reads a 0600 file per workspace and member in a 0700 directory on
each request. It stores no refresh token. On expiry or 401, sign in again
and repeat the link step to replace the token. Use `/fyrr logout` to unlink.
If no answer arrives even by DM, check the proxy, app scopes and service log.

## Withdraw a credential

Stop the service first. Restart only with replacement credentials.

- A Slack bot token can read bot DMs including past answers and post as the
  bot. [Revoke it](https://docs.slack.dev/reference/methods/auth.revoke/)
  and reinstall for a new token. It grants no reader access by itself.
- A [signing secret](https://docs.slack.dev/authentication/verifying-requests-from-slack/)
  can forge requests as any linked member. Replies still go to that member.
  With both Slack secrets an attacker could read all linked users' results.
  Regenerate the signing secret in the app settings.
- A copied token can read everything its owner can access through the reader,
  even outside this namespace. A stolen store exposes all linked accounts.
  Revoke affected OAuth tokens and sessions at the identity provider or
  [revoke the keys](../../docs/http-users.md#revoke-a-key). Already issued
  JWTs may work until expiry. Remove the affected `TEAM-USER` files or replace
  the whole store and relink with fresh tokens. Unlinking cannot revoke copies
  or erase previously delivered DMs.

[Tests](../../clients/python/tests/test_slack_bot.py) use the real fyrr reader
and a simulated Slack API. A live Slack workspace and Claude's own Slack app
have not been tested.
