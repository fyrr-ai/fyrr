# Compare alternatives

Choose fyrr if you want several agents to search the same index and each
person to see only the documents they may read. You run the index, connect
your agents to an [HTTP reader](http-users.md) and supply the chat interface.

The first row asks whether a free production setup can follow each person's
access at the source. Company login tells the service who is asking.
Where free access could not be confirmed, the table gives the paid plan or
the provider's conditions. Dates show when we checked each source. Seat prices
assume monthly billing.
The last column lists work to budget for if you build your own index.

| Decision | fyrr 0.2.1 | [Onyx][onyx] 2026-12-26 | [PipesHub][pipes] 2026-12-26 | [Glean][glean] 2026-12-26 | [Claude][claude] & [ChatGPT][chatgpt] built-in connectors 2026-12-26 | An index you build yourself |
| --- | --- | --- | --- | --- | --- | --- |
| Rights per person in the free edition | Yes. Use [synced rights](connectors/access.md) and a separate login per person. | [Permission sync][onyx-connectors] requires [paid Enterprise or Cloud][onyx-billing]. 2026-12-26 | [Paid Business key for production on `main`][pipes]. See the version change below. 2026-12-26 | [Paid service][glean-price]. [SharePoint search follows user rights][glean-sharepoint]. 2026-12-26 | [Claude Free follows Google Drive access][claude]. [ChatGPT follows Drive access where the plan supports it][chatgpt]. 2026-12-26 | Map accounts, filter results and handle revoked access. |
| Company login | [OpenID Connect with Keycloak](http-users.md#sign-in-with-keycloak) | [Community includes OIDC and SAML][onyx-price]. 2026-12-26 | [SAML with paid Business][pipes]. 2026-12-26 | [Single sign-on required][glean-login]. 2026-12-26 | Single sign-on with paid [Claude Team][claude-price] and [ChatGPT Business][chatgpt-login]. 2026-12-26 | Connect your identity provider. |
| Sources | [57 connectors](connectors/README.md#all-connectors), including local files and Jira Cloud | [Google Drive, Jira, Slack and others][onyx-connectors]. 2026-12-26 | [Google Drive, Jira, Slack and others][pipes]. 2026-12-26 | [105 connectors, including Google Drive, Jira and Slack][glean-connectors]. 2026-12-26 | Google Drive, Slack and others in [Claude][claude-connectors] and [ChatGPT][chatgpt-apps]. 2026-12-26 | Write and maintain each import. |
| Where the data lives | [Local disk or S3](architecture.md#the-two-halves). Check [where text goes](network.md). | [Your infrastructure when self-hosted][onyx-deploy]. 2026-12-26 | [Self-hosted index or PipesHub Cloud][pipes-docs]. 2026-12-26 | [Glean's cloud or your AWS or Google Cloud account][glean-hosting]. 2026-12-26 | Retrieved Google data can stay with the chat at [Anthropic][claude] or [OpenAI][chatgpt-data]. 2026-12-26 | Choose storage for text, indexes and backups. |
| What has to run | [Writer, reader and embedding model](local-cache.md) for local search by meaning | [Onyx Standard with OpenSearch, workers and model servers][onyx-deploy] for indexing. 2026-12-26 | [Docker Compose for self-hosting][pipes]. 2026-12-26 | [Glean runs the service in either cloud][glean-hosting]. 2026-12-26 | Connect a Google account in [Claude][claude] or [ChatGPT][chatgpt]. 2026-12-26 | Run imports, indexing and a query service. |
| User interface | Your [MCP client](connect.md) or [HTTP application](http-api.md) | [Chat and search][onyx]. 2026-12-26 | [Search and answers with citations][pipes]. 2026-12-26 | [Browser, desktop app or Slack][glean]. 2026-12-26 | Ask in [Claude][claude] or [ChatGPT][chatgpt] chat. 2026-12-26 | Build a client or expose an API. |
| Licence | [Apache-2.0](../LICENSE) | [MIT core, Onyx Enterprise License in `ee`][onyx-licence]. 2026-12-26 | [Apache-2.0 core, PipesHub Enterprise License in `ee`][pipes]. 2026-12-26 | [Commercial subscription, e.g. Enterprise Flex][glean-terms]. 2026-12-26 | Business use under [Anthropic's][claude-terms] and [OpenAI's][chatgpt-terms] service terms. 2026-12-26 | Check the licences of your components. |
| Price | [No licence fee](../README.md#license). Budget for compute, storage and models. | [Community free, Enterprise by quote][onyx-price]. [New Cloud sign-ups are temporarily closed][onyx-deploy]. 2026-12-26 | [Community free, hosted Pro 25 USD per user per month][pipes-price]. No Business price listed. 2026-12-26 | [Full Consumption charges for usage and models, plus hosting if Glean hosts][glean-price]. 2026-12-26 | Standard seats on [Claude Team][claude-price] and [ChatGPT Business][chatgpt-price] each cost 25 USD per month. 2026-12-26 | Budget for engineering time, infrastructure and upkeep. |

## Recent changes

- On 21 October 2026, [Onyx announced it was joining Zoom][onyx-zoom].
  Onyx moved its docs into the main repository and [archived the separate
  documentation repository][onyx-archive] on 28 October. Checked 2026-12-26.
- [PipesHub v1.3.0][pipes-release] described permission-aware search under
  Apache-2.0. On 24 December 2026, [PipesHub enabled licence enforcement on
  `main`][pipes-change]. Its [current source tree][pipes] puts permission sync
  and SAML behind a Business key for production. Check which version you plan
  to deploy. Checked 2026-12-26.

## When to choose something else

- **You need a built-in chat interface.** Start with the connectors
  in the chat app your team already uses. With fyrr you connect a separate
  client such as [Open WebUI](team-chat.md).
- **You need Microsoft 365 for a whole company.** Look for a service that can
  index the whole tenant with its permissions. For SharePoint and Teams, fyrr
  needs a [delegated token per person](connectors/access.md#microsoft-accounts)
  to sync rights, with [at most 64 profiles per source](connectors/access.md#reader-profiles).
  Both connectors have [simulated tests only](connectors/README.md#all-connectors).
- **Your source is missing.** Check [what each connector reads](connectors/README.md#all-connectors).
  If your content is outside that scope, choose a tool that covers it unless
  you want to [maintain a connector](connectors/authoring.md).

## Try fyrr alongside what you already use

If you run Onyx, [move one source at a time](move-from-onyx.md). The guide
lists the matching connectors and what you can bring over as JSON Lines.

1. Keep your existing search running. Pick a small project with test data.
   When you [add it to a separate index](connectors/README.md#add-a-source),
   use a read-only credential and choose [synced permissions](connectors/access.md#set-it-up)
   before the first sync. fyrr reads the source and writes to its own storage.
   It leaves the original documents and permissions unchanged.
2. Pick a private decision that only the first of two test users can open.
   Have both sign in through [HTTP](http-users.md). Keep storage credentials
   on the server. [Direct storage access exposes every document](security.md#trust-boundaries).
3. Ask both users to search for “Who approved the release?” in both systems.
   Compare the links they get. Only the first user should find the decision.
   If both see it, stop and check the account mapping and whether you gave
   both users a shared key.
4. Revoke the first user's access to the test document at the source. Repeat
   the search and time how long the document stays visible. In fyrr,
   [revocation](security.md#revocation) takes a successful permissions read,
   a commit and a reader refresh. If a read fails, the last published rights
   stay in force.

[onyx]: https://docs.onyx.app/welcome
[onyx-connectors]: https://docs.onyx.app/admins/connectors/overview
[onyx-billing]: https://docs.onyx.app/admins/billing/troubleshooting
[onyx-price]: https://onyx.app/pricing
[onyx-deploy]: https://docs.onyx.app/deployment/overview
[onyx-licence]: https://github.com/onyx-dot-app/onyx/blob/main/LICENSE
[onyx-zoom]: https://onyx.app/blog/onyx-joins-zoom
[onyx-archive]: https://github.com/onyx-dot-app/documentation
[pipes]: https://github.com/pipeshub-ai/pipeshub-ai
[pipes-docs]: https://docs.pipeshub.com/introduction
[pipes-price]: https://pipeshub.com/pricing
[pipes-release]: https://raw.githubusercontent.com/pipeshub-ai/pipeshub-ai/v1.3.0/README.md
[pipes-change]: https://github.com/pipeshub-ai/pipeshub-ai/commit/7e5ddae54fb2dc83ffec1f0616b538fb8a62b329
[glean]: https://docs.glean.com/user-guide/about/what-is-glean
[glean-price]: https://docs.glean.com/glean-full-consumption-pricing
[glean-connectors]: https://docs.glean.com/connectors
[glean-sharepoint]: https://docs.glean.com/connectors/native/sharepoint/about
[glean-login]: https://docs.glean.com/get-started/setup/configure-sso
[glean-hosting]: https://docs.glean.com/get-started/prepare/about-deployment
[glean-terms]: https://get.glean.com/rs/626-JWX-444/images/Glean-FlexCredit-Terms.pdf#page=1
[claude]: https://support.claude.com/en/articles/10166901-use-google-workspace-connectors
[claude-connectors]: https://support.claude.com/en/articles/11176164-use-connectors-to-extend-claude-s-capabilities
[claude-price]: https://claude.com/pricing
[claude-terms]: https://www.anthropic.com/legal/commercial-terms
[chatgpt]: https://help.openai.com/en/articles/10929079-google-drive-app-and-setup-in-chatgpt
[chatgpt-apps]: https://help.openai.com/en/articles/11487775-connected-apps-in-chatgpt
[chatgpt-data]: https://help.openai.com/en/articles/10408842-google-app-data-controls-faq
[chatgpt-login]: https://help.openai.com/en/articles/11489188-setting-up-single-sign-on-sso-for-chatgpt-business
[chatgpt-price]: https://help.openai.com/en/articles/8542115-chatgpt-business-general-faq
[chatgpt-terms]: https://openai.com/policies/services-agreement/
