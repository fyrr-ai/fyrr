export const navigation = [
  [
    "Get started",
    [
      [
        "quickstart.md",
        "Quickstart",
        "Index a folder of Markdown and search it from Claude Code, on one machine and without an account."
      ],
      [
        "connect.md",
        "Connect an agent",
        "Add fyrr to Claude Code, Codex, ChatGPT or any other MCP client."
      ],
      [
        "local-cache.md",
        "Local cache with Docker Compose",
        "Search your own notes by meaning, in any language. The index and the model stay on your machine."
      ],
      [
        "architecture.md",
        "How fyrr works",
        "What happens between a sync and a search result, and the words the other pages use."
      ],
      [
        "alternatives.md",
        "Compare alternatives",
        "Compare permissions, sources, hosting and prices, then try the same questions in two systems."
      ],
      [
        "move-from-onyx.md",
        "Move from Onyx",
        "Try the same questions in Onyx and fyrr, check who can read the results and move one source at a time."
      ]
    ]
  ],
  [
    "Guides",
    [
      [
        "guides/testing.md",
        "Test against local storage",
        "Start a throwaway fyrr in a temporary directory for the tests of your own code."
      ],
      [
        "guides/vector-search.md",
        "Vector search",
        "Store your own vectors, search them and filter the results."
      ],
      [
        "guides/full-text-search.md",
        "Full-text search",
        "Find words and their forms, highlight what matched and tolerate typing errors."
      ],
      [
        "guides/hybrid-search.md",
        "Hybrid search with fusion",
        "Combine words and meaning in one ranking, and decide how much each counts."
      ],
      [
        "guides/permissions.md",
        "Permissions on written documents",
        "Name the readers of each document you write, and see what everybody else gets."
      ],
      [
        "guides/bulk-loading.md",
        "Bulk loading",
        "Send many documents in batches, and repeat a batch safely."
      ]
    ]
  ],
  [
    "Run it",
    [
      [
        "deployment.md",
        "Deployment",
        "From a laptop to a bucket, a schedule and Kubernetes."
      ],
      [
        "sizing.md",
        "Will a company of 150 people fit?",
        "Plan the number of sources and how soon readers lose access."
      ],
      [
        "team-server.md",
        "A team server with Docker Compose",
        "Share one HTTPS address and give each person an API key that controls which documents they can search."
      ],
      [
        "team-login.md",
        "Company sign-in with Keycloak",
        "Connect the team server to Google Workspace or Microsoft Entra ID and remove access when a person leaves."
      ],
      [
        "team-chat.md",
        "Team chat with Open WebUI",
        "Search from a browser with one shared API key or each person's Keycloak login."
      ],
      [
        "http-users.md",
        "HTTP login and users",
        "Serve many people over HTTP, with a company login or API keys."
      ],
      [
        "security.md",
        "Security model",
        "What fyrr protects, how it decides who may read, and what it leaves to you."
      ],
      [
        "network.md",
        "Where data goes",
        "Check outbound connections, use a company proxy or run offline."
      ],
      [
        "operations.md",
        "Operations",
        "Watch a running deployment, alert on trouble and keep its storage tidy."
      ],
      [
        "blocked-sources.md",
        "Retired and blocked sources",
        "Stop serving a source, delete its data, or repair one that no longer publishes."
      ],
      [
        "backup.md",
        "Backup and restore",
        "Go back to an earlier version, copy a namespace, and recover from a lost bucket."
      ],
      [
        "upgrades.md",
        "Compatibility and upgrades",
        "What a release keeps compatible, and how to move to a new one."
      ],
      [
        "duckdb.md",
        "Query the data with DuckDB",
        "Read the served tables with SQL, as the operator."
      ],
      [
        "storage-costs.md",
        "Storage request costs",
        "How many object-store requests fyrr makes, and what they cost."
      ],
      [
        "lambda.md",
        "AWS Lambda (experimental)",
        "Run the reader on demand, without a server that is always on."
      ],
      [
        "software-factory.md",
        "Software factories",
        "Find the review behind a payment retry and verify a failed check after the worker stops."
      ]
    ]
  ],
  [
    "Reference",
    [
      [
        "cli.md",
        "CLI",
        "Every fyrr command, its flags and its failures."
      ],
      [
        "configuration.md",
        "Configuration",
        "The fyrr.toml file: storage, embedding, sources and secrets."
      ],
      [
        "identity.md",
        "Identity and access",
        "The [identity] settings: people, groups, API keys and login."
      ],
      [
        "reader-writer.md",
        "Reader and writer",
        "The [reader] and [writer] settings: memory, concurrency, schedules and maintenance."
      ],
      [
        "tuning.md",
        "Namespace settings",
        "The [namespace] settings: languages, attributes, vectors and indexes. Choose them before the first sync."
      ],
      [
        "performance.md",
        "Search performance and memory",
        "Make searches faster or more exact, size the memory of a reader, and measure the result."
      ],
      [
        "mcp-tools.md",
        "MCP tools",
        "The four tools an agent calls: search, fetch, list_filters and aggregate."
      ],
      [
        "http-api.md",
        "HTTP JSON API",
        "Call fyrr from your own program: routes, roles, namespaces, errors and limits."
      ],
      [
        "http-search.md",
        "Search over HTTP",
        "Everything a search request can ask for, and what comes back."
      ],
      [
        "http-write.md",
        "Write documents over HTTP",
        "Add, change and delete documents, repeat a write safely, and look up its errors."
      ],
      [
        "api-reference.md",
        "API reference",
        "Every HTTP route: who serves it, which role it needs and the name of its schema."
      ],
      [
        "guarantees.md",
        "Guarantees",
        "What a write promises, what a read sees, and what an outage does."
      ],
      [
        "limits.md",
        "Limits",
        "Every fixed limit in one table."
      ]
    ]
  ],
  [
    "Connectors",
    [
      [
        "connectors/README.md",
        "All connectors",
        "Add a source, and find the connector for your service."
      ],
      [
        "connectors/access.md",
        "Who can read synced documents",
        "Show a source to a fixed list of readers, or take each person's rights from the source."
      ],
      [
        "connectors/authoring.md",
        "Writing a provider",
        "Write a connector of your own in Python."
      ],
      [
        "connectors/airtable.md",
        "Airtable",
        "The fields you select from one table."
      ],
      [
        "connectors/asana.md",
        "Asana",
        "Tasks in one project."
      ],
      [
        "connectors/azure-blob.md",
        "Azure Blob Storage",
        "Text, PDF and Office files under one container prefix."
      ],
      [
        "connectors/azure-devops.md",
        "Azure DevOps",
        "Work items, wiki pages or files in one project."
      ],
      [
        "connectors/bitbucket.md",
        "Bitbucket Cloud",
        "Pull requests and comments in one repository."
      ],
      [
        "connectors/bookstack.md",
        "BookStack",
        "Published pages in selected books or all visible books."
      ],
      [
        "connectors/box.md",
        "Box",
        "Text, PDF and Office files in one folder."
      ],
      [
        "connectors/clickup.md",
        "ClickUp",
        "Tasks and subtasks in one List or selected Spaces."
      ],
      [
        "connectors/coda.md",
        "Coda",
        "Visible pages of one document."
      ],
      [
        "connectors/confluence.md",
        "Confluence Cloud",
        "Pages in the spaces you select."
      ],
      [
        "connectors/confluence-dc.md",
        "Confluence Data Center",
        "Pages in one space of your own server."
      ],
      [
        "connectors/discord.md",
        "Discord",
        "Messages in one text channel."
      ],
      [
        "connectors/discourse.md",
        "Discourse",
        "Public posts in the topics you select."
      ],
      [
        "connectors/dropbox.md",
        "Dropbox",
        "Text, PDF and Office files in one folder."
      ],
      [
        "connectors/dynamics-365.md",
        "Dynamics 365",
        "Active accounts in Dataverse."
      ],
      [
        "connectors/forgejo.md",
        "Forgejo",
        "Issues, pull requests, reviews and branch files in one repository."
      ],
      [
        "connectors/gitbook.md",
        "GitBook",
        "Pages in one space."
      ],
      [
        "connectors/gitea.md",
        "Gitea",
        "Issues, pull requests, reviews and branch files in one repository."
      ],
      [
        "connectors/github.md",
        "GitHub",
        "Issues, pull requests, docs and code from your repositories."
      ],
      [
        "connectors/gitlab.md",
        "GitLab",
        "Issues and merge requests in one project."
      ],
      [
        "connectors/gmail.md",
        "Gmail",
        "Messages with one label in one mailbox."
      ],
      [
        "connectors/google-calendar.md",
        "Google Calendar",
        "Events on one calendar."
      ],
      [
        "connectors/google-chat.md",
        "Google Chat",
        "Text messages in one named space."
      ],
      [
        "connectors/gcs.md",
        "Google Cloud Storage",
        "Text, PDF and Office files under one bucket prefix."
      ],
      [
        "connectors/google-drive.md",
        "Google Drive",
        "Docs, Sheets, Slides and uploaded files, with the rights people have in Drive."
      ],
      [
        "connectors/granola.md",
        "Granola",
        "Meeting summaries and transcripts."
      ],
      [
        "connectors/guru.md",
        "Guru",
        "Published cards in one collection."
      ],
      [
        "connectors/hubspot.md",
        "HubSpot",
        "Deals or companies, with the properties you select."
      ],
      [
        "connectors/imap.md",
        "IMAP",
        "Messages in one mailbox of any mail server."
      ],
      [
        "connectors/intercom.md",
        "Intercom",
        "Public Help Center articles in one collection."
      ],
      [
        "connectors/jira.md",
        "Jira Cloud",
        "Issues and comments, each with its own readers."
      ],
      [
        "connectors/jira-dc.md",
        "Jira Data Center",
        "Issues in one project of your own server."
      ],
      [
        "connectors/jsonl.md",
        "JSON Lines",
        "Exported documents in one file for a fixed group of readers."
      ],
      [
        "connectors/linear.md",
        "Linear",
        "Issues in the teams you select."
      ],
      [
        "connectors/local-files.md",
        "Local files",
        "Files in directories on the writer's machine."
      ],
      [
        "connectors/mattermost.md",
        "Mattermost",
        "Threads and conversations in one public channel."
      ],
      [
        "connectors/mediawiki.md",
        "MediaWiki and Wikipedia",
        "The public pages you select."
      ],
      [
        "connectors/teams.md",
        "Microsoft Teams",
        "Posts and replies in one channel."
      ],
      [
        "connectors/miro.md",
        "Miro",
        "Text on one board."
      ],
      [
        "connectors/monday.md",
        "monday.com",
        "Items on one board."
      ],
      [
        "connectors/nextcloud.md",
        "Nextcloud",
        "Text, PDF and Office files in one folder."
      ],
      [
        "connectors/notion.md",
        "Notion",
        "Pages and database rows under the pages you select."
      ],
      [
        "connectors/onedrive.md",
        "OneDrive",
        "Text, PDF and Office files in one folder."
      ],
      [
        "connectors/onenote.md",
        "OneNote",
        "Pages in one section."
      ],
      [
        "connectors/outline.md",
        "Outline",
        "Published documents in one collection."
      ],
      [
        "connectors/outlook.md",
        "Outlook",
        "Messages in one mail folder."
      ],
      [
        "connectors/outlook-calendar.md",
        "Outlook Calendar",
        "Events in one calendar and date range."
      ],
      [
        "connectors/paperless-ngx.md",
        "Paperless-ngx",
        "Scanned documents with OCR text and metadata."
      ],
      [
        "connectors/postgresql.md",
        "PostgreSQL",
        "The columns you select from one table or view."
      ],
      [
        "connectors/rss.md",
        "RSS and Atom",
        "Current items of one public feed."
      ],
      [
        "connectors/s3.md",
        "S3",
        "Text, PDF and Office files under one bucket prefix."
      ],
      [
        "connectors/salesforce.md",
        "Salesforce",
        "Records of one object, with the fields you select."
      ],
      [
        "connectors/servicenow.md",
        "ServiceNow",
        "Knowledge articles, or incidents with their comments."
      ],
      [
        "connectors/sharepoint.md",
        "SharePoint",
        "Pages of one site, and the files of a library folder."
      ],
      [
        "connectors/shortcut.md",
        "Shortcut",
        "Stories and epics with their comments."
      ],
      [
        "connectors/slack.md",
        "Slack",
        "Conversations and threads in public and private channels."
      ],
      [
        "connectors/smb.md",
        "SMB",
        "Text, PDF and Office files in one folder of an encrypted share."
      ],
      [
        "connectors/snowflake.md",
        "Snowflake",
        "The columns you select from one view."
      ],
      [
        "connectors/trello.md",
        "Trello",
        "Open cards on one board."
      ],
      [
        "connectors/web.md",
        "Web",
        "The public HTML pages you select on one site."
      ],
      [
        "connectors/youtrack.md",
        "YouTrack",
        "Unrestricted issues in one project."
      ],
      [
        "connectors/zendesk.md",
        "Zendesk",
        "Public Help Center articles, or tickets with public replies."
      ],
      [
        "connectors/zoom.md",
        "Zoom",
        "Transcripts of cloud recordings of one host."
      ],
      [
        "connectors/zulip.md",
        "Zulip",
        "Messages in one channel."
      ]
    ]
  ],
  [
    "Measurements",
    [
      [
        "investigations/query-10m-s3.md",
        "Queries over 10M rows on S3",
        "Latency, throughput, memory and recall over 10,000,000 rows on AWS S3."
      ],
      [
        "investigations/million-row-query.md",
        "Queries over 3M rows",
        "How to measure latency, recall and cold starts at 3,000,000 rows."
      ],
      [
        "investigations/retrieval-evaluation.md",
        "Retrieval evaluation",
        "A fixed set of questions that shows whether a change makes search better or worse."
      ],
      [
        "investigations/reader-query-and-fetch.md",
        "Query and fetch costs",
        "What a query and a document read cost the reader."
      ],
      [
        "investigations/reader-memory-budget.md",
        "Reader memory budget",
        "How the memory budget of the reader changes its answers and its speed."
      ],
      [
        "investigations/reader-cache-capacity.md",
        "Reader cache capacity",
        "How smaller Lance caches affect latency, throughput and reads over one million synthetic rows."
      ],
      [
        "investigations/write-latency.md",
        "Write latency",
        "How long a write takes to be answered, and to be found."
      ],
      [
        "investigations/writer-handoff.md",
        "Batches inside the writer",
        "How a written batch reaches the committer without a file."
      ],
      [
        "investigations/directory-pull-ordering.md",
        "Directory pulls and writes",
        "Why a write can wait for Keycloak, and how the order of changes is kept."
      ],
      [
        "investigations/contract-load.md",
        "Contract load",
        "What it costs to load an identity file and to parse a request."
      ],
      [
        "investigations/config-per-namespace.md",
        "Process and namespace settings",
        "Design note: which settings belong to the process and which to one namespace."
      ]
    ]
  ]
] as const;

/** The production origin: absolute site URLs, and the base local links resolve against. */
export const origin = 'https://fyrr.dev';

type Groups = readonly (readonly [string, readonly (readonly [string, string, string])[]])[];
export const slug = (file: string) => file.replace(/README\.md$/, 'index.md').replace(/\.md$/, '');
/** The URL the sidebar links a page at: a folder's README at the folder itself. */
export const docsUrl = (file: string) => `/docs/${slug(file).replace(/\/index$/, '')}`;
// Fumadocs folder metadata for the prepared content tree. The search index takes
// its breadcrumbs from this tree; the sidebar reads `navigation` directly.
export function docsMeta(groups: Groups = navigation) {
  const connectors = groups.find(([group]) => group === 'Connectors');
  if (!connectors) throw new Error('Missing navigation group: Connectors');
  for (const [file] of connectors[1]) {
    const [folder, ...rest] = file.split('/');
    // The URL the sidebar links, as a browser normalizes it: dot segments, encoded
    // ones, backslashes and trailing spaces included. It must name the page itself,
    // at /docs/connectors or below.
    const sidebar = docsUrl(file);
    const normalized = new URL(sidebar, origin).pathname;
    if (folder !== 'connectors' || !rest.length || rest.some(part => ['', '.', '..'].includes(part))
      || normalized !== encodeURI(sidebar) || !(normalized === '/docs/connectors' || normalized.startsWith('/docs/connectors/'))) throw new Error(`Connector page outside connectors/: ${file}`);
  }
  return {
    root: { pages: groups.flatMap(([group, items]) => group === 'Connectors' ? ['connectors'] : [`---${group}---`, ...items.map(([file]) => slug(file))]) },
    connectors: { title: 'Connectors', pages: connectors[1].map(([file]) => slug(file).slice('connectors/'.length)) },
  };
}
