# Will a company of 150 people fit?

**Slack, GitHub, Jira Cloud and Google Drive fit in 7 sources on v0.3.0**
(calculated). On v0.2.1 you need 11 because Slack takes 5 instead of 1.
Leave the full Confluence Cloud wiki out for now. Checking who can read
each page would exceed the connector's request limit.

## How many sources to configure

**Calculated** for 150 people using [synchronized rights](connectors/access.md).
Each source is one `[[sources]]` block. These counts use the limits on
`main` and assume short documents and simple group memberships. Check that
the worker can finish reading rights within its timeout.

| What you want to search | Does it fit? How many sources? | First limit to plan for | Work on this limit |
| --- | --- | --- | --- |
| [Slack](connectors/slack.md), 300 public channels in one workspace | Yes, 1 with `include = ["*"]` and `channel_types = ["public_channel"]` (needs v0.3.0). On v0.2.1 use 5 sources of up to 64 channels each, without overlap. | 300 matches, including archived channels. Each list holds up to 64 patterns. Allow [extra time for rights](connectors/slack.md#the-first-sync). | [Larger workspaces](https://github.com/fyrr-ai/fyrr/issues/1880), merged. |
| [GitHub](connectors/github.md), 200 private repositories in one installation | Yes, 4 sources (64 + 64 + 64 + 8). Give each repository's ID and branch. Start both [rights intervals](connectors/github.md#the-first-sync-takes-hours) at `1h`. | 64 repositories per source. Rights alone took about 3,600–4,600 requests per round (measured on synthetic data). Four rounds at 15-minute intervals exceed the standard hourly limit. | [Select the whole installation](https://github.com/fyrr-ai/fyrr/issues/1881), open. |
| [Confluence Cloud](connectors/confluence.md), 5,000 pages in one space | No. Leave it out for now. Covering all accounts would take at least 75 copies. | 64 listed accounts, then 10,000 checks per pass. Even 3 accounts exceed that budget here. | [Company-wide page rights](https://github.com/fyrr-ai/fyrr/issues/1879), open. |
| [Jira Cloud](connectors/jira.md), 50,000 tickets in one company-managed software project | Yes, 1 by project ID. Increase [`--timeout`](connectors/jira.md#limits) for both `permissions` and `members`. | The first read of each takes about 100 minutes (calculated), well over the 10-minute default. The listing limit is 100,000 issues. | No change tracked. |
| [Google Drive](connectors/google-drive.md), 10,000 Google Docs in one shared drive | Yes, 1. Select the drive, turn off `my_drive` and include a manager among the owners. | 200,000 files per complete listing. A large directory can hit the separate 16 MiB members limit even if you split the files. | No change tracked. |

**GitHub and Jira requests measured on 2026-12-25** against local test servers.
One GitHub round reads `permissions` and `members` across all 4 sources.
It took 3,640 requests with 90 collaborators per repository and 4,640 with
150. On Jira, the first `permissions` and `members` reads each took
4,043 requests for 1,000 issues.

**Calculated budgets.** Four GitHub rounds cost 14,560–18,560 requests
before content reads. [GitHub allows this installation](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api#primary-rate-limit-for-github-app-installations)
12,500 per hour, or 15,000 on Enterprise Cloud. Running out can delay
revocations. For Jira, allow 50 × [2 minutes per 1,000 issues](connectors/jira.md#limits)
for each initial read.

**Calculated wiki cost.** With every page eligible, 5,000 × 150 = 750,000
checks per pass. Both permissions and members runs make two passes each.
At 2 accounts per source, all 10,000 checks must succeed without a retry.
That gives the minimum of 150 ÷ 2 = 75 sources indexing the same space.
Use [fixed readers](connectors/access.md#fixed-readers) only if everyone
listed may see every page. With `fixed`, withdrawing a person's right in
Confluence has no effect in fyrr. Remove them from `readers`, restart the
writer and commit.

**Calculated document count.** One conversation per channel, one README
per repository and one document per ticket and file give **60,500 documents**
across the 7 sources. Adding the 5,000 wiki pages would bring the total to
**65,500**. For your own estimate, count conversations and threads in
Slack, and files, issues and pull requests in GitHub.

**Measured on 2026-12-25** with synthetic data. The HTTP reader counted
**60,500 documents** without the wiki and **65,500** with it in separate
local keyword-only loads through the write API.
This checks the arithmetic only. Separately, with 5,000 pages on a local
test server, the Confluence connector made 20,000 permission checks for
2 accounts across both passes. With 64 it stopped before the first check.

## How long can someone still read after losing access?

**Calculated** with `writer serve` running on schedule. Count from when the
service reports the change. If a read in progress already saw the old
rights, allow the rest of that read first. The next interval starts when
the read finishes. Allow that interval plus the next read and the commit.
At the defaults, add up to 1 minute for the writer to start the commit and
up to 1 minute for the reader to notice it.

With no read in progress and a 15-minute interval, allow **17 minutes plus
the read and commit time**. A busy writer or a slow service can take longer.

| Source | Next successful read that ends the right, once published | If that read fails |
| --- | --- | --- |
| Slack | `members` for full workspace membership, `permissions` for a private channel or guest grant. Leaving a public channel does not revoke a full member's access. | Old grants remain. Exceeding the channel limit stops both reads. |
| GitHub | `permissions` for repository access, including access through a team. | Old grants remain, for example after an incomplete collaborator list. |
| Confluence Cloud | `permissions` for a page or an inherited restriction. | Exceeding the budget leaves old grants in force. New pages wait for confirmation. |
| Jira Cloud | `permissions` for issue grants, `members` for membership in a project or security-level group. | Old grants remain. If comment restrictions changed, sync and commit the new content before retrying permissions. |
| Google Drive | `permissions` for file sharing and shared drive grants, `members` for Google group membership. | Old grants or group memberships remain, whichever read failed. |
| All sources | A `members` read never removes a reader listed in `stdio_readers` or on an API key. [Remove that reader yourself](connectors/access.md#what-readers-see-when-something-changes). | The explicit grant remains. |

**There is no expiry on the last published rights.** A failed read can leave
access in place indefinitely. [Alert on old reads](operations.md#alert-on-source-reads)
and follow [revocation](security.md#revocation) if access must end now.

## What to start with

**Calculated pilot** for the same company. Configure 2 sources, one for
10 public Slack channels and one for a small shared drive. Use an internal
Slack app. Set both `permissions` and `members` intervals to 15 minutes.
[Connect accounts](connectors/access.md#connect-accounts-to-people) and
check that a person who loses access to a file stops finding it.

Before expanding, check that both reads finish within their intervals.
Follow the [Slack schedule](connectors/slack.md#the-first-sync) for the full
workspace. After [linking GitHub accounts](connectors/github.md#permissions),
add GitHub with `permissions` and `members` both set to `1h`. Add Jira
after adjusting the timeout. Use the actual intervals in the calculation above.

**Calculated HTTP budget** (needs v0.3.0). By default each user or key gets
120 requests per minute and each reader process allows 1,200 in total.
A shared group has a limit only if you [set one](reader-writer.md#request-limits).
See the [merged change to group limits](https://github.com/fyrr-ai/fyrr/issues/1883).
