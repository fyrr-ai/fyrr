# Where data goes

**The fyrr binaries and bundled connectors send no telemetry and make no update
check.** The `telemetry` field of a search response goes back to the caller.
Logs and metrics stay with you unless you forward or scrape them.
`reader.version_check_interval` checks the index in your storage for a new publication.

To keep the text on one machine, use [the offline setup](#run-offline) with a local
folder, local storage and the included model. A hosted agent can still send the
results it reads to its own model provider.

## Outbound connections

Only the services you use need access. A search reads the index, without going back
to the source. The [connector table](#connector-destinations) lists source hosts.

| Who opens the connection | Destination | What goes there | What controls it |
| --- | --- | --- | --- |
| Writer and reader | S3 or your compatible endpoint | Signed requests with bucket, object keys and ranges. The writer also sends document text, metadata, vectors, indexes, permissions and control files. | [`storage.uri`, `region` and `endpoint`](configuration.md#storage), `AWS_ENDPOINT_URL_S3`. `file://` stays local. |
| S3 credential client | `sts.<region>.amazonaws.com` or `AWS_ENDPOINT_URL_STS` | Web identity token, role ARN and session name | `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN` |
| S3 credential client | ECS at `169.254.170.2` or [EKS Pod Identity](https://docs.aws.amazon.com/eks/latest/userguide/pod-identities.html#pod-id-considerations) at `169.254.170.23` or `[fd00:ec2::23]` | Credential path and, for EKS, authorization token | `AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, `AWS_CONTAINER_CREDENTIALS_FULL_URI`, `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` |
| S3 credential client | EC2 metadata at `169.254.169.254` or `AWS_METADATA_ENDPOINT` | Session token request and role lookup | [Credential order](configuration.md#s3-credentials). Set `AWS_EC2_METADATA_DISABLED=true` outside EC2. |
| Writer | [Pre-index service](configuration.md#mask-text-before-indexing-needs-v030) (needs v0.3.0) | Original document sections and optional bearer token. No redirects. | `sources.pre_index.endpoint`, `api_key` |
| Writer | Embedding service | **Document chunks and string attributes** used to fill missing vectors, including writes through the API (`from` selects the attribute). Model catalog requests or a short verification input. | [`embedding.endpoint`](configuration.md#embedding), `model`, `roles.document`, `api_key` |
| Reader | Embedding service | **Each query text** that needs a vector. Both clients send the model, optional prefix, input type, dimensions and bearer key. | `embedding.endpoint`, `reader_live = true`, `roles.query`. Supply vectors to avoid embedding those inputs. |
| Reader | Reranker | **Query and text of authorized candidates**, even when the response only returns metadata. A request may substitute `rerank.query` or a string `rerank.attribute`. Also model and optional bearer key. | [`namespace.rerank.endpoint`](tuning.md#namespacererank), `candidates`, `text_chars` (whole record by default). Omit the table at creation or use `rerank.enabled = false` on a search to skip the call. |
| HTTP reader | Identity provider's signing keys | GET for the public key set. The caller's access token is verified locally. | [`identity.oidc.jwks_url`](identity.md#identityoidc), by default derived from the Keycloak issuer |
| Writer | Keycloak token and Admin APIs | Client ID and secret for a token, or a supplied bearer token. Realm, paging parameters and user IDs for membership reads. | [`identity.directory`](identity.md#identitydirectory) provider, endpoint, realm, client ID and credentials. SCIM receives pushes. |
| Writer's Python worker | Source API or server below | Source credentials, scope, paths, filters, object and account IDs, cursors and permission lookups | Each [`[[sources]]`](configuration.md#sources) type, settings and scope. Installed third-party providers can make their own connections. |
| [`fyrr remember`, `send` and `recall`](cli.md#fyrr-remember) (needs v0.3.0) | Trusted runner | Worker bearer token, command, reference, recipient and any finding text, reason and evidence references. No redirects. | `FYRR_HANDOFF`, `FYRR_HANDOFF_KEY`. Numeric loopback HTTP bypasses proxies. |
| Python and TypeScript clients | Your reader and writer | Authorization header, queries, filters, documents and changes sent by the application | `reader_url` and `writer_url` in Python, `readerUrl` and `writerUrl` in TypeScript |
| HTTP clients and host resolver | Proxy and DNS resolver | Target host and port, proxy credentials if set, host names for resolution. A proxy sees plain HTTP and any TLS it terminates. | [Proxy environment](#company-ca-and-proxy) and host or container DNS |
| Docker and local cache setup | `ghcr.io`, `huggingface.co` and their download hosts | Image and model requests. Only the download job fetches the model. It has no notes mount. | [Compose images and model command](../examples/local-cache/compose.yaml). Preload both below. |
| Docker for the [team server](team-server.md) | Docker Hub (Caddy), `quay.io` (Keycloak), `ghcr.io` (Open WebUI) | Additional image requests | Compose file and optional login and chat overlays |
| [Open WebUI](team-chat.md) | Configured chat model | Questions and passages returned by fyrr | `OPENAI_API_BASE_URL` in `.env.chat` |
| Open WebUI | [`update.openwebui.com`](https://github.com/open-webui/open-webui/blob/v0.14.3/backend/open_webui/main.py#L2627-L2638) | Version check with the installed Open WebUI version | [Enabled by default](https://github.com/open-webui/open-webui/blob/v0.14.3/backend/open_webui/env.py#L1090-L1095). Set `ENABLE_VERSION_UPDATE_CHECK=false` in `.env.chat` to disable it. |
| Compose health checks | Loopback metrics and model health endpoints | Health and metrics requests | `healthcheck` in the Compose file |

## Connector destinations

These are the defaults of the [bundled connectors](connectors/README.md).
`api_endpoint` means `sources.settings.api_endpoint`. The scope limits what is read.
Only allow the hosts of the sources you configure.

| Worker | Destination | Request data in addition to authentication | Setting |
| --- | --- | --- | --- |
| GitHub, GitLab, Bitbucket, Gitea, Forgejo | `api.github.com`, `gitlab.com`, `api.bitbucket.org`, `gitea.com`, `codeberg.org` | Installation token exchange for GitHub, repositories, projects, refs, paths, issue and review IDs | `api_endpoint` |
| Azure DevOps | `dev.azure.com` | Organization, project, work item IDs, wiki and repository IDs and paths | `api_endpoint` with a PAT |
| [Azure DevOps app](connectors/azure-devops.md#renew-the-content-token) (needs v0.3.0) | `https://login.microsoftonline.com/<tenant_id>/oauth2/v2.0/token` | Tenant ID, client ID, client secret and Azure DevOps scope | `app`, default API origin only |
| Jira Cloud, Confluence Cloud | `api.atlassian.com`, also the Jira site for site requests | Cloud, project, issue, space, page and user IDs | `api_endpoint`, `cloud_id`, `site_url` |
| [Jira attachments](connectors/jira.md#attachments-needs-v030) (needs v0.3.0) | `api.atlassian.com`, then `api.media.atlassian.com` | Attachment ID, then a signed URL without the API token | `scope.include_attachments` |
| [Confluence attachments](connectors/confluence.md#attachments-needs-v030) (needs v0.3.0) | `api.atlassian.com`, then `api.media.atlassian.com` | Page and attachment IDs and version, then a signed URL without the API token | `scope.include_attachments` |
| Asana, ClickUp, Linear, monday.com, Shortcut, Trello | `app.asana.com`, `api.clickup.com`, `api.linear.app`, `api.monday.com`, `api.app.shortcut.com`, `api.trello.com` | Project, list, team, workspace and board queries | `api_endpoint` |
| Airtable, Coda, GitBook, Guru, Miro, Notion | `api.airtable.com`, `coda.io`, `api.gitbook.com`, `api.getguru.com`, `api.miro.com`, `api.notion.com` | Table, document, space, collection, board and page IDs | `api_endpoint` |
| [Slack attachments](connectors/slack.md#attachments-needs-v030) (needs v0.3.0) | `slack.com`, `files.slack.com`, `files.slack-edge.com` | Channel and file IDs, then a signed redirect without the user token | `scope.include_attachments` |
| Discord, Slack, HubSpot, Intercom | `discord.com`, `slack.com`, `api.hubapi.com`, `api.intercom.io` | Channels, message ranges, account, CRM property and collection queries | `api_endpoint` |
| Google Drive and Directory | `www.googleapis.com` and the service account's `token_uri` (normally `oauth2.googleapis.com`) | Signed delegation assertion, scopes, subject, file and directory queries | `api_endpoint` and `service_account` |
| Gmail, Google Calendar, Google Chat, GCS | `gmail.googleapis.com`, `www.googleapis.com`, `chat.googleapis.com`, `storage.googleapis.com` | Label, message, calendar, space and object requests | `api_endpoint` with a pasted token |
| Google service account for those four sources (needs v0.3.0) | `oauth2.googleapis.com` | Signed assertion, scopes and delegated user if any | `service_account`, default API origin only |
| OneDrive, SharePoint, OneNote, Outlook, Outlook Calendar, Teams | `graph.microsoft.com` | Drive, site, section, mailbox, calendar and channel requests | `api_endpoint` |
| Granola | `public-api.granola.ai` | Space, folder and note IDs, update timestamps and page cursors | `api_endpoint` |
| Box, Dropbox, Zoom | `api.box.com`, `api.dropboxapi.com` and `content.dropboxapi.com`, `api.zoom.us` and `zoom.us` or regional recording hosts | File paths, folder, meeting and transcript IDs | `api_endpoint`, Dropbox downloads can use `content_endpoint` (needs v0.3.0) |
| Zoom Server-to-Server OAuth (needs v0.3.0) | `https://zoom.us/oauth/token` | Account ID, client ID and client secret | `app`, default API origin only |
| Dropbox offline access (needs v0.3.0) | `api.dropboxapi.com/oauth2/token` | App key, app secret and refresh token | `app`, default API and download origins only |
| Box app (needs v0.3.0) | `api.box.com/oauth2/token` | Client ID, client secret, subject type and enterprise or user ID | `app`, default API origin only |
| Box, OneDrive, SharePoint, Zoom downloads | `*.boxcloud.com`, `*.sharepoint.com`, `*.files.1drv.com`, `my.microsoftpersonalcontent.com`, `*.zoom.us` | Download URL, which can carry its own authorization | File or transcript in scope and API redirect |
| S3 source | `s3.<region>.amazonaws.com` | Signed list and file requests | `region` or `api_endpoint`, independent of index storage |
| S3 source role (needs v0.3.0) | `POST https://sts.<region>.amazonaws.com/` | Signed AssumeRole request with caller key ID, role ARN, session name and optional external ID | [`role`](connectors/s3.md#renew-the-content-credentials) and `region`, no custom endpoint |
| Azure Blob | Your account's Blob service | Container, prefix and blob names | `api_endpoint`, [Azure account origins only](connectors/azure-blob.md#renew-the-content-token) with `app` |
| Azure Blob app (needs v0.3.0) | `https://login.microsoftonline.com/<tenant_id>/oauth2/v2.0/token` | Tenant ID, client ID, client secret and Azure Storage scope | `app` |
| Nextcloud, BookStack, Outline, Jira and Confluence Data Center, YouTrack, Zulip | Your server | File paths, book, collection, project, space and channel IDs | `api_endpoint` |
| [Salesforce app](connectors/salesforce.md#renew-the-content-token) (needs v0.3.0) | `POST /services/oauth2/token` on your Salesforce My Domain | Client ID and client secret | `app`, HTTPS My Domain `api_endpoint` only |
| [ServiceNow app](connectors/servicenow.md#renew-the-content-token) (needs v0.3.0) | `POST /oauth_token.do` on your ServiceNow instance | Client ID and client secret | `app`, HTTPS `<instance>.service-now.com` `api_endpoint` only |
| Dynamics 365, Salesforce, ServiceNow, Zendesk, Snowflake | Your instance | Record filters, fields, knowledge base and ticket IDs or SQL for the selected view | `api_endpoint` |
| Discourse, MediaWiki, RSS, Web | Your site | Public topic, page or feed paths | `api_endpoint` |
| [Private MediaWiki](connectors/mediawiki.md#private-wikis-needs-v030) (needs v0.3.0) | Your wiki | Bot login form, session cookies, namespace and page IDs | `api_endpoint` and `script_path` |
| IMAP, PostgreSQL, SMB | Your mail, database or file server | Mailbox and message IDs, read-only SQL or share and file paths | `settings.host` and `settings.port` |
| Local files | No source connection | Local reads. Account lookup can use the host's directory service. | `scope.paths` and configured profiles |

## Company CA and proxy

Set these in the environment of **each writer and reader** before starting it.
In containers, mount a readable PEM bundle and use its path inside the container.
Include the public roots you still need. A Compose `.env` alone does not pass
variables to a service. Add them to its `environment` and recreate it.

| Client | CA trust on Linux | Proxy |
| --- | --- | --- |
| Rust S3 storage, pre-indexing, embedding, reranking, OIDC and directory | `SSL_CERT_FILE` or `SSL_CERT_DIR` | `HTTPS_PROXY` for HTTPS, `HTTP_PROXY` for HTTP, `ALL_PROXY` as fallback. `NO_PROXY` bypasses them. |
| Python HTTP connectors including Google Drive and the S3 source | `REQUESTS_CA_BUNDLE`, falling back to `CURL_CA_BUNDLE` | Same proxy variables. The [worker inherits them](security.md#worker-isolation), including lowercase spellings. |
| Web | Requests' default trust bundle. Environment overrides are disabled. | Intentionally ignores proxies and goes directly to the configured site. |
| IMAP, PostgreSQL, SMB | IMAP uses system TLS trust including `SSL_CERT_FILE`. [PostgreSQL](connectors/postgresql.md) reads `$HOME/.postgresql/root.crt`. SMB uses SMB encryption. | Direct connections only |

For a proxy that inspects HTTPS traffic, set **both** CA variables.

```sh
export SSL_CERT_FILE=/etc/ssl/company-and-public.pem
export REQUESTS_CA_BUNDLE="$SSL_CERT_FILE"
export HTTPS_PROXY=http://proxy.example.org:3128
export HTTP_PROXY="$HTTPS_PROXY"
export NO_PROXY='localhost,127.0.0.1,embeddings,169.254.169.254,169.254.170.2,169.254.170.23,fd00:ec2::23,[fd00:ec2::23]'
```

Keep credential requests off the proxy. The S3 client needs the unbracketed IPv6
address in the bypass list, so keep both forms for EKS. Add any custom credential
hosts and other internal hosts that need direct access. Use one spelling per
variable. If you set `AWS_PROXY_URL` for S3, set `AWS_PROXY_EXCLUDES="$NO_PROXY"`
too. This override replaces automatic proxy selection.
Configure Docker's own proxy and trust separately for image pulls.

A bad route or missing CA can leave keyword results working. Check
`metadata.degraded` for `dense` and the writer for `transport_failure`.
From a [development checkout](../CONTRIBUTING.md#building) with the full debug
binary and connector environment, run `scripts/check-network`. It uses a temporary
CA and a loopback HTTP CONNECT proxy. It checks S3 listing, embedding, reranking,
OIDC readiness, directory pull, Drive token exchange and file listing, and RSS.
It also removes each CA setting and the proxy in turn to verify the failures.

## Run offline

Use Docker Compose 2.23.1 or later. On a connected Linux machine with the same
CPU architecture, start in a checkout of this repository. Reserve the local
`fyrr-bekko` tag for this image so the archive works without registry digest lookup.

```sh
mkdir -p offline/model
cp examples/local-cache/compose.yaml offline/
cp examples/local-cache/offline.yaml offline/compose.override.yaml
cp -R examples/quickstart/handbook offline/
cd offline
fyrr=ghcr.io/fyrr-ai/fyrr:0.2.1
llama=ghcr.io/ggml-org/llama.cpp:server@sha256:bb30a85b3f1963cb1b731c0dc989a6762a5e9cfbb19005796aa0ee9cd8e01ba1
docker image inspect "$fyrr" >/dev/null 2>&1 || docker pull "$fyrr"
docker image inspect "$llama" >/dev/null 2>&1 || docker pull "$llama"
docker image tag "$llama" fyrr-bekko:bb30a85b3f19
docker image save -o images.tar "$fyrr" fyrr-bekko:bb30a85b3f19
curl -fsSL --retry 3 -o model/bekko.gguf https://huggingface.co/hotchpotch/bekko-embedding-v1-a25m-GGUF/resolve/e66a79ccc629ecce20a9c54c55bf3d5a8d7a4b13/bekko-embedding-v1-a25m-Q8_0.gguf
echo 'f905325002c0ac60729f0abefaf5ea515a8e233f74fe07445ec2a613b5694795  model/bekko.gguf' | sha256sum -c -
```

Transfer the whole `offline` directory. On the disconnected machine, open it in a
shell. The full image includes the reader, writer and connectors. The single GGUF
file supplies the model. Keep the override beside `compose.yaml`.

```sh
docker image load -i images.tar
export FYRR_NOTES="$PWD/handbook"
docker compose up --pull never --wait
docker compose exec -T fyrr python3 /cache reader search 'Jak obnovím data ze zálohy?' --limit 1
```

Expect `backup.md` and an empty `metadata.degraded` list. To index your own notes,
change `FYRR_NOTES` to their absolute path and repeat the start command.
The override puts both networks in internal mode and gives the checksum job
no network. If it fails, check `model/bekko.gguf` against the checksum above
and make sure both containers can read it.

### What the network capture showed

On Linux with the images above, we traced the writer from startup through the first
handbook sync and publication, then traced the reader running the Czech search.
`strace -f -e trace=connect,sendto,sendmsg,sendmmsg` included child processes.

| Destination | IP connect calls | Purpose |
| --- | ---: | --- |
| `127.0.0.11:53` | 3 | Docker DNS for `embeddings` |
| `embeddings:8080` | 3 | Local model |
| Any other address | 0 | No unexpected destinations |

The [local cache test](../.github/workflows/local-cache.yml) removes the index,
starts from the copied model without pulling images, checks that the writer has
no outbound route and requires the same search hit.
