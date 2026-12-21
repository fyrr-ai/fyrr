export const navigation = [
  [
    "Get started",
    [
      [
        "quickstart.md",
        "Quickstart",
        "Two folders, one toy model, no accounts. Ada still cannot read payroll."
      ],
      [
        "local-cache.md",
        "Local cache with Docker Compose",
        "Search a folder in another language. The index and model stay on your machine."
      ],
      [
        "architecture.md",
        "How fyrr works",
        "A writer, a reader and a bucket walk into a bar. Nobody brings a database."
      ]
    ]
  ],
  [
    "Guides",
    [
      [
        "guides/testing.md",
        "Test against local storage",
        "A fyrr on a folder, in a temp directory, gone when the test ends."
      ],
      [
        "guides/vector-search.md",
        "Vector search",
        "Bring your own vectors. Pick the distance once."
      ],
      [
        "guides/full-text-search.md",
        "Full-text search",
        "Words, stems and highlights."
      ],
      [
        "guides/hybrid-search.md",
        "Hybrid search with fusion",
        "Two lanes, one ranking, and a thumb on the scale."
      ],
      [
        "guides/permissions.md",
        "Permissions on written documents",
        "Each row names who may read it. The rest never see it."
      ],
      [
        "guides/bulk-loading.md",
        "Bulk loading",
        "Batches in, a count out, and a safe retry."
      ]
    ]
  ],
  [
    "Run it",
    [
      [
        "security.md",
        "Security model",
        "Strangers get no map. Not even a wrong one."
      ],
      [
        "http-users.md",
        "HTTP login and users",
        "No token, no harbour. Every request shows its papers."
      ],
      [
        "deployment.md",
        "Deployment",
        "Cron is a perfectly good captain."
      ],
      [
        "lambda.md",
        "AWS Lambda (experimental)",
        "Run the reader with a private mirror per execution environment."
      ],
      [
        "operations.md",
        "Operations",
        "Keep the lamp lit. Roll back when the sea turns."
      ],
      [
        "storage-costs.md",
        "Storage request costs",
        "Every request is a coin. Count them before you sail."
      ],
      [
        "software-factory.md",
        "Software factories",
        "A fleet with no one on deck. Every ship reads the same chart."
      ],
      [
        "connect.md",
        "Connect an agent",
        "One line to come aboard. The chart room tells the crew where to look."
      ]
    ]
  ],
  [
    "Reference",
    [
      [
        "configuration.md",
        "Configuration",
        "One TOML file. The secrets stay in the environment, where they belong."
      ],
      [
        "identity.md",
        "Identity and access",
        "Who is aboard, and who vouches for them."
      ],
      [
        "tuning.md",
        "Tuning",
        "Knobs for the curious. The defaults already sail."
      ],
      [
        "investigations/query-10m-s3.md",
        "Query benchmark at 10M rows on S3",
        "Query latency, throughput, memory and recall at 10,000,000 rows on AWS S3, with the harness and runbook."
      ],
      [
        "investigations/reader-memory-budget.md",
        "Reader memory investigation",
        "A controlled check of reader memory and retrieval behavior."
      ],
      [
        "investigations/reader-query-and-fetch.md",
        "Reader query and fetch costs",
        "Release measurements of query latency, provider calls and document reads."
      ],
      [
        "investigations/retrieval-evaluation.md",
        "Retrieval evaluation",
        "Measure document and passage relevance for two readers and check vector recall against exact results."
      ],
      [
        "investigations/write-latency.md",
        "Write latency investigation",
        "How long a write takes to be answered and to be found by a strong read."
      ],
      [
        "investigations/writer-handoff.md",
        "Bounded API batch handoff",
        "How the writer passes Arrow batches to the committer and when it falls back to staged files."
      ],
      [
        "investigations/directory-pull-ordering.md",
        "Directory pulls and write latency",
        "Why a write can wait for Keycloak and how the writer keeps directory changes in order."
      ],
      [
        "investigations/million-row-query.md",
        "Million-row query investigation",
        "Query latency, recall and cold-start cost at 3 million rows."
      ],
      [
        "investigations/contract-load.md",
        "Contract load investigation",
        "What loading an identity artifact and parsing a search request cost in fyrr-core."
      ],
      [
        "investigations/config-per-namespace.md",
        "Config for the process and for one namespace",
        "Design note: which configuration keys belong to the process and which to one namespace."
      ],
      [
        "reader-writer.md",
        "Reader and writer",
        "Two crews, two sets of limits."
      ],
      [
        "cli.md",
        "CLI",
        "Everything fyrr --help says, with room to breathe."
      ],
      [
        "mcp-tools.md",
        "MCP tools",
        "Three tools. Your agent works out the rest."
      ],
      [
        "http-api.md",
        "HTTP JSON API",
        "The same questions over plain JSON, for callers without MCP."
      ],
      [
        "api-reference.md",
        "API reference",
        "Every route, who serves it, and who may call it."
      ],
      [
        "guarantees.md",
        "Guarantees",
        "What a write promises, what a read sees, and what an outage does."
      ],
      [
        "limits.md",
        "Limits",
        "Every bound in one table, checked against the code."
      ]
    ]
  ],
  [
    "Connectors",
    [
      [
        "connectors/README.md",
        "Overview",
        "Six harbours, and a shipyard for your own."
      ],
      [
        "connectors/local-files.md",
        "Local files",
        "The humblest island: a folder."
      ],
      [
        "connectors/google-drive.md",
        "Google Drive",
        "Shared drives, and that one doc everybody can open by accident."
      ],
      [
        "connectors/notion.md",
        "Notion",
        "Pages, all the way down."
      ],
      [
        "connectors/github.md",
        "GitHub",
        "Issues, pull requests and the README nobody updates."
      ],
      [
        "connectors/slack.md",
        "Slack",
        "Where decisions go to be found again."
      ],
      [
        "connectors/jira.md",
        "Jira",
        "Tickets, comments and the epic from 2019."
      ],
      [
        "connectors/jira-dc.md",
        "Jira Data Center",
        "Project issues without a security level."
      ],
      [
        "connectors/asana.md",
        "Asana",
        "Asana project tasks."
      ],
      [
        "connectors/confluence.md",
        "Confluence Cloud",
        "Current pages in selected spaces."
      ],
      [
        "connectors/confluence-dc.md",
        "Confluence Data Center",
        "Rendered pages in one space."
      ],
      [
        "connectors/outline.md",
        "Outline",
        "Published documents in one collection."
      ],
      [
        "connectors/gitlab.md",
        "GitLab",
        "Issues and merge requests in one project."
      ],
      [
        "connectors/airtable.md",
        "Airtable",
        "Selected fields of Airtable records."
      ],
      [
        "connectors/bookstack.md",
        "BookStack",
        "Published pages in selected books."
      ],
      [
        "connectors/box.md",
        "Box",
        "Text and optional PDF and Office files in one folder."
      ],
      [
        "connectors/onedrive.md",
        "OneDrive",
        "Files in one folder with optional delegated Graph access checks."
      ],
      [
        "connectors/outlook.md",
        "Outlook",
        "Messages in one mail folder with optional delegated Graph access checks."
      ],
      [
        "connectors/outlook-calendar.md",
        "Outlook Calendar",
        "Events in one Outlook calendar within a fixed UTC window."
      ],
      [
        "connectors/sharepoint.md",
        "SharePoint",
        "Published modern pages and an optional document library folder."
      ],
      [
        "connectors/teams.md",
        "Microsoft Teams",
        "Posts and replies in one channel with optional delegated Graph access checks."
      ],
      [
        "connectors/onenote.md",
        "OneNote",
        "Pages in one section with optional delegated Graph access checks."
      ],
      [
        "connectors/clickup.md",
        "ClickUp",
        "ClickUp tasks and subtasks in one List."
      ],
      [
        "connectors/trello.md",
        "Trello",
        "Visible open cards on one board."
      ],
      [
        "connectors/coda.md",
        "Coda",
        "Visible canvas pages in one document."
      ],
      [
        "connectors/dropbox.md",
        "Dropbox",
        "Text and optional documents in one folder."
      ],
      [
        "connectors/nextcloud.md",
        "Nextcloud",
        "Text and optional documents in one WebDAV folder."
      ],
      [
        "connectors/gcs.md",
        "Google Cloud Storage",
        "Text and optional PDF and Office files under one object prefix."
      ],
      [
        "connectors/azure-blob.md",
        "Azure Blob Storage",
        "Text and optional PDF and Office files under one container prefix."
      ],
      [
        "connectors/gitbook.md",
        "GitBook",
        "Pages in one space at its active revision."
      ],
      [
        "connectors/google-calendar.md",
        "Google Calendar",
        "Events on one calendar."
      ],
      [
        "connectors/google-chat.md",
        "Google Chat",
        "Text messages in one named space with history enabled."
      ],
      [
        "connectors/azure-devops.md",
        "Azure DevOps",
        "Selected work items, wiki pages or Git files in one project."
      ],
      [
        "connectors/bitbucket.md",
        "Bitbucket Cloud",
        "Pull requests and published comments in one repository."
      ],
      [
        "connectors/guru.md",
        "Guru",
        "Published cards in one collection."
      ],
      [
        "connectors/miro.md",
        "Miro",
        "Text from items on one board."
      ],
      [
        "connectors/zoom.md",
        "Zoom",
        "Cloud recording transcripts for one host and date range."
      ],
      [
        "connectors/servicenow.md",
        "ServiceNow",
        "Published knowledge articles or selected incidents and comments."
      ],
      [
        "connectors/snowflake.md",
        "Snowflake",
        "Selected columns of one Snowflake view."
      ],
      [
        "connectors/zendesk.md",
        "Zendesk",
        "Public Help Center articles or selected tickets and public replies."
      ],
      [
        "connectors/postgresql.md",
        "PostgreSQL",
        "Selected columns from one table or view."
      ],
      [
        "connectors/s3.md",
        "S3",
        "Text and optional PDF and Office files under one bucket prefix."
      ],
      [
        "connectors/smb.md",
        "SMB",
        "Text and optional PDF and Office files in one encrypted share folder."
      ],
      [
        "connectors/salesforce.md",
        "Salesforce",
        "Selected records and fields of one object."
      ],
      [
        "connectors/dynamics-365.md",
        "Dynamics 365",
        "Selected active Dataverse accounts."
      ],
      [
        "connectors/discord.md",
        "Discord",
        "Messages and replies in one guild text channel."
      ],
      [
        "connectors/discourse.md",
        "Discourse",
        "Public posts in selected topics."
      ],
      [
        "connectors/mediawiki.md",
        "MediaWiki and Wikipedia",
        "Selected public pages by page ID."
      ],
      [
        "connectors/rss.md",
        "RSS and Atom",
        "Current items in one public feed."
      ],
      [
        "connectors/web.md",
        "Web",
        "Selected public HTML pages on one site."
      ],
      [
        "connectors/zulip.md",
        "Zulip",
        "Messages in one channel."
      ],
      [
        "connectors/intercom.md",
        "Intercom",
        "Public Help Center articles in one collection."
      ],
      [
        "connectors/hubspot.md",
        "HubSpot",
        "Selected properties of deals or companies."
      ],
      [
        "connectors/gmail.md",
        "Gmail",
        "Messages with one label in one mailbox."
      ],
      [
        "connectors/imap.md",
        "IMAP",
        "Subjects and inline bodies in one mailbox."
      ],
      [
        "connectors/linear.md",
        "Linear",
        "Unarchived issues in selected teams."
      ],
      [
        "connectors/monday.md",
        "monday.com",
        "Active items and selected text columns on one board."
      ],
      [
        "connectors/youtrack.md",
        "YouTrack",
        "Unrestricted reported issues in one project."
      ],
      [
        "connectors/authoring.md",
        "Writing a provider",
        "Bring your own island."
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
