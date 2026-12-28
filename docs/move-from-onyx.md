# Move from Onyx

## 1. Start fyrr next to Onyx

Set up a [team server](team-server.md) with its own index. Nothing changes
in Onyx. The JSON Lines import needs **fyrr v0.3.0**. Before the first
start, set the shared `x-fyrr` image in your copy of
[compose.yaml](../examples/team-server/compose.yaml) to
[`fyrr:local` built from this checkout](deployment.md#build-the-images-yourself).
The pinned 0.2 image cannot read JSON Lines.

Try the sample questions. Ada and Grace should both find the handbook,
and only Grace should find payroll.

## 2. Bring your documents and compare the results

Start with one small source. **JSON Lines carries no access rights.** If
Onyx inherits each person's rights from the source, do not export it. Go
straight to step 3. Otherwise, use a separate file for each group of readers
and check that everyone in the group may read every document in the file.

We tried an export with **Onyx 6.0.1**. A script inside the Onyx container
ran the connector with its saved credentials and wrote one JSON Lines file.
The trial covered two test cases from a simulated TestRail server. Search
found both with their titles, links and dates. The trial script used internal
Onyx functions that can change between versions. It is not included here.

Prepare a [JSON Lines file](connectors/jsonl.md) from your source's own
export. Write one line per document with a stable `id` and its `text`.
Keep `url`, `title` and `updated_at` when you have them. Try a test case
that only the finance group may read on the sample server.

1. Put `cases.jsonl` in an `exports` directory beside `compose.yaml`. Add
   `- ./exports:/exports:ro` to the writer's `volumes`. The writer's
   [mapped UID](team-server.md#start-on-one-linux-host) needs execute
   permission to traverse `exports` and read permission on `exports/cases.jsonl`.
2. Add this to `fyrr.toml` and run `docker compose up --wait --force-recreate`.
   The writer syncs the file and commits it.

   ```toml
   [[sources]]
   id = "onyx-cases"
   type = "jsonl"
   permissions = "fixed"
   readers = ["grp:finance"]

   [sources.scope]
   path = "/exports/cases.jsonl"
   ```

3. Ask a question in Onyx and save the link to the right document. Put
   the same question and link in [your questions file](team-server.md#test-your-own-questions)
   twice, once for each reader. For example:

   ```jsonl
   {"person":"GRACE","question":"How do we test payroll rounding?","expect":"https://tests.example.com/cases/view/42"}
   {"person":"ADA","question":"How do we test payroll rounding?","expect":"nothing","document":"https://tests.example.com/cases/view/42"}
   ```

   Run [check-questions](../examples/team-server/check-questions) against
   fyrr. Expect Grace to find the link in the first five hits and Ada to
   get `hidden` for the same document. If Grace gets `missing` at startup,
   retry after the writer's first commit. Compare both results with Onyx.

## 3. Replace one source at a time

In Onyx, copying each person's rights from the source is a
[paid feature](https://docs.onyx.app/admins/billing/troubleshooting).
In fyrr, choose [how to give access](connectors/access.md) before the first sync.

- `permissions = "sync"` follows each person's rights where the connector
  supports it. [Connect accounts to people](connectors/access.md#connect-accounts-to-people)
  and test with their own logins. The table shows [where the rights come
  from](connectors/access.md#where-the-rights-come-from). Profiles need a
  credential per person. Public means fyrr checks what anyone can read.
- `permissions = "fixed"` shows every document of the source to everybody
  in `readers`. Losing access in the original app does not change this list.

[Add the connector](connectors/README.md#add-a-source) under a new `id`.
Check its results by `source_id/root_id` so the old copy cannot pass the test.
Once the connector covers what you need, [retire the JSON Lines source](blocked-sources.md#retiring-and-purging-sources)
and repeat the questions. Removing its configuration alone leaves the old
copy searchable.

Of the [61 sources in Onyx 6.0.1](https://github.com/onyx-dot-app/onyx/blob/v6.0.1/backend/onyx/connectors/registry.py),
43 have a matching connector in **fyrr v0.3.0**. The other 18 have no
dedicated connector.

**Never export a source with inherited rights.** If no fyrr connector can
preserve those rights, leave the source in Onyx. This includes Canvas,
DealCloud and Egnyte with permission sync enabled. Use a `jsonl` snapshot
only when every reader may read every document in it. Check this again
before you [replace the file](connectors/jsonl.md#write-the-export) to
pick up changes and deletions.

| Onyx source | fyrr `type` | Rights with `sync` | What changes |
| --- | --- | --- | --- |
| Airtable | [`airtable`](connectors/airtable.md) | Profiles | Select fields from one table. View filters do not apply. |
| Asana | [`asana`](connectors/asana.md) | Profiles | One project, including completed tasks. Comments stay out. |
| Axero | `jsonl` | Fixed only | Export articles, blogs, wiki pages and forum threads. |
| Azure Data Lake Storage | [`azure-blob`](connectors/azure-blob.md) | Profiles | Use the [Blob endpoint](https://learn.microsoft.com/en-us/azure/storage/blobs/data-lake-storage-multi-protocol-access) and one container prefix. |
| Bitbucket | [`bitbucket`](connectors/bitbucket.md) | Profiles | Bitbucket Cloud pull requests and comments in one repository. |
| BookStack | [`bookstack`](connectors/bookstack.md) | Profiles | Select books. Only published pages come along. |
| Box | [`box`](connectors/box.md) | Profiles | Choose a folder or tree. Turn on PDF and Office files separately. |
| Braintrust | `jsonl` | Fixed only | Export prompts, datasets and experiments. |
| Canvas | `jsonl` | Fixed only | Keep course content in Onyx if it syncs Canvas permissions. |
| ClickUp | [`clickup`](connectors/clickup.md) | Profiles | Tasks and subtasks in one List, without comments. |
| Cloudflare R2 | [`s3`](connectors/s3.md#compatible-services) | Profiles | Use the R2 endpoint and region `auto`. |
| Coda | [`coda`](connectors/coda.md) | Profiles | Visible pages of one document. Tables stay out. |
| Confluence | [`confluence`](connectors/confluence.md) or [`confluence-dc`](connectors/confluence-dc.md) | Listed accounts on Cloud, profiles on Data Center | Cloud can include footer comments and attachments. Data Center reads pages in one space. |
| DealCloud | `jsonl` | Fixed only | Keep entries in Onyx if it syncs DealCloud permissions. |
| Discord | [`discord`](connectors/discord.md) | Listed accounts | One text channel with inline replies, without threads. |
| Discourse | [`discourse`](connectors/discourse.md) | Public | List the public topics to read. |
| Document360 | `jsonl` | Fixed only | Export HTML articles from the workspace. |
| Dropbox | [`dropbox`](connectors/dropbox.md) | Profiles | Choose a folder or tree. Files that need conversion in Dropbox stay out. |
| Drupal Wiki | `jsonl` | Fixed only | Export wiki pages. |
| Egnyte | `jsonl` | Fixed only | Keep files in Onyx if it syncs Egnyte folder permissions. |
| File | [`local-files`](connectors/local-files.md) | Listed local accounts | Mount the original directories on the writer. |
| Fireflies | `jsonl` | Fixed only | Export meeting transcripts. |
| Freshdesk | `jsonl` | Fixed only | Export ticket descriptions. |
| GitBook | [`gitbook`](connectors/gitbook.md) | Profiles | Current pages of one space, without drafts or change requests. |
| GitHub | [`github`](connectors/github.md) | Imported, private repositories only | Replace the [Onyx personal access token](https://docs.onyx.app/admins/connectors/official/github) with a read-only GitHub App and its private key. GitHub.com only. |
| GitLab | [`gitlab`](connectors/gitlab.md) | Imported, private projects only | Select a project or group. Turn on comments and repository files separately. |
| Gmail | [`gmail`](connectors/gmail.md) | Profiles or mailbox owners | One label in one mailbox or across a Workspace group's mailboxes. |
| Gong | `jsonl` | Fixed only | Export call transcripts. |
| Google Cloud Storage | [`gcs`](connectors/gcs.md) | Profiles | Choose one bucket prefix and a Google service account or access token. |
| Google Drive | [`google-drive`](connectors/google-drive.md) | Imported | `sync` needs domain-wide delegation. Sharing a folder with the service account alone needs `fixed`. |
| Google Sites | `jsonl` | Fixed only | Export pages from the Google Takeout copy in Onyx. |
| Guru | [`guru`](connectors/guru.md) | Profiles | Published cards in one collection. Private cards stay out. |
| Highspot | `jsonl` | Fixed only | Export items from Spots. |
| HubSpot | [`hubspot`](connectors/hubspot.md) | Profiles | Select deals or companies and their properties. Notes stay out. |
| IMAP | [`imap`](connectors/imap.md) | Profiles | One folder per source. Use a password over TLS. |
| Jira | [`jira`](connectors/jira.md) or [`jira-dc`](connectors/jira-dc.md) | Imported on Cloud, profiles on Data Center | Cloud checks comment rights in company-managed software and business projects. Data Center skips comments and issues with a security level. |
| Linear | [`linear`](connectors/linear.md) | Profiles | Select teams. Each issue includes up to 30 recent comments and replies. |
| Loopio | `jsonl` | Fixed only | Export Library questions and answers. |
| LumApps | `jsonl` | Fixed only | Export published intranet content. |
| MediaWiki | [`mediawiki`](connectors/mediawiki.md) | Public | List public pages. Links and categories are not followed. |
| Microsoft Teams | [`teams`](connectors/teams.md) | Profiles for one channel | All standard channels of a team need `fixed`. Chats and files stay out. |
| Notion | [`notion`](connectors/notion.md) | Profiles | Select root pages. Nested pages and database rows come along. |
| OCI Object Storage | [`s3`](connectors/s3.md#compatible-services) | Profiles | Use Oracle's [S3 compatibility API](https://docs.oracle.com/en-us/iaas/Content/Object/Tasks/s3compatibleapi.htm) with a customer secret key and path-style addresses. |
| OneDrive | [`onedrive`](connectors/onedrive.md) | Profiles | Choose one folder and turn on subfolders if needed. |
| Outline | [`outline`](connectors/outline.md) | Imported | Published documents in one collection, including nested documents. |
| Outlook | [`outlook`](connectors/outlook.md) | Profiles or mailbox owners | One folder in one mailbox or across an Entra group's mailboxes. |
| Productboard | `jsonl` | Fixed only | Export features, components, products and objectives. |
| S3 | [`s3`](connectors/s3.md) | Profiles | Choose one bucket prefix. Bucket policies are not copied. |
| Salesforce | [`salesforce`](connectors/salesforce.md) | Profiles | List records and fields of one object. No SOQL queries. |
| SharePoint | [`sharepoint`](connectors/sharepoint.md) | Profiles | One SharePoint Online site with optional library files. Lists stay out. |
| Slab | `jsonl` | Fixed only | Export posts. |
| Slack | [`slack`](connectors/slack.md) | Imported | Replace the [Onyx bot token](https://docs.onyx.app/admins/connectors/official/slack/slack_indexed) with an internal Slack app's user token (`xoxp-`). Shared channels need `fixed`. |
| SMB | [`smb`](connectors/smb.md) | Profiles | Use an encrypted SMB 3 share. DFS shares do not work. |
| TestRail | `jsonl` | Fixed only | Export test cases with steps and expected results. |
| Web | [`web`](connectors/web.md) | Public | Without a sitemap, list the pages in `paths`. fyrr never follows links. |
| Wikipedia | [`mediawiki`](connectors/mediawiki.md) | Public | List pages in one language per source. |
| XenForo | `jsonl` | Fixed only | Export forum threads. |
| YouTrack | [`youtrack`](connectors/youtrack.md) | Profiles | One project. fyrr skips restricted issues and all comments. |
| Zendesk | [`zendesk`](connectors/zendesk.md) | Public articles, profiles for tickets | Use separate sources for Help Center articles and tickets with public replies. |
| Zoom | [`zoom`](connectors/zoom.md) | Profiles | Cloud recording transcripts for one host within one month. |
| Zulip | [`zulip`](connectors/zulip.md) | Imported | One channel per source. Subscribe the bot to it. |

## 4. Choose where people ask

fyrr has no chat and will not get one. People can [connect the assistant
they already use](connect.md), such as Claude Code or Cursor, or your company
can run [Open WebUI](team-chat.md) for browser chat.
Onyx itself can also ask fyrr if you [add fyrr as an MCP server](https://docs.onyx.app/admins/plugins/mcp).
Everyone using the same API key over MCP has the same access. For individual rights,
have each person [sign in separately](connect.md#a-reader-over-http).

## 5. What stays behind

Chats, agents, document sets, pictures and documents sent to Onyx through
its API stay in Onyx. Keep Onyx available while you still need them.
