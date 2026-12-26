# Will a company of 150 people fit?

**Slack, GitHub, Jira Cloud and Google Drive fit in 4 sources on v0.3.0**
(calculated). On v0.2.1 you need 11 because Slack takes 5 and GitHub takes 4.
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
| [GitHub](connectors/github.md), 200 private repositories in one installation | Yes, 1 with [`pattern = "*"`](connectors/github.md#choose-repositories-needs-v030) (needs v0.3.0). On v0.2.1 give each ID and branch in 4 sources (64 + 64 + 64 + 8). | 200 matches. Start both [rights intervals](connectors/github.md#plan-the-request-budget) at `1h` so content and listings have requests left. | [Select the whole installation](https://github.com/fyrr-ai/fyrr/issues/1881), merged. |
| [Confluence Cloud](connectors/confluence.md), 5,000 pages in one space | No. Leave it out for now. Covering all accounts would take at least 75 copies. | 64 listed accounts, then 10,000 checks per pass. Even 3 accounts exceed that budget here. | [Company-wide page rights](https://github.com/fyrr-ai/fyrr/issues/1879), open. |
| [Jira Cloud](connectors/jira.md), 50,000 tickets in one company-managed software project | Yes, 1 by project ID. Increase [`--timeout`](connectors/jira.md#limits) for both `permissions` and `members`. | The first read of each takes about 100 minutes (calculated), well over the 10-minute default. The listing limit is 100,000 issues. | No change tracked. |
| [Google Drive](connectors/google-drive.md), 10,000 Google Docs in one shared drive | Yes, 1. Select the drive, turn off `my_drive` and include a manager among the owners. | 200,000 files per complete listing. A large directory can hit the separate 16 MiB members limit even if you split the files. | No change tracked. |

**Calculated wiki cost.** With every page eligible, 5,000 × 150 = 750,000
checks per pass. Both permissions and members runs make two passes each.
The connector rejects an over-budget pass before sending any checks,
regardless of [Confluence's burst limit](https://developer.atlassian.com/cloud/confluence/rate-limiting/).
At 2 accounts per source, all 10,000 checks must succeed without a retry.
That gives the minimum of 150 ÷ 2 = 75 sources indexing the same space.
Use [fixed readers](connectors/access.md#fixed-readers) only if everyone
listed may see every page. With `fixed`, withdrawing a person's right in
Confluence has no effect in fyrr. Remove them from `readers`, restart the
writer and commit.

**Calculated document count.** One conversation per channel, one README
per repository and one document per ticket and file give **60,500 documents**
across the 4 sources on v0.3.0. Adding the 5,000 wiki pages would bring the total to
**65,500**. For your own estimate, count conversations and threads in
Slack, and files, issues and pull requests in GitHub.

**Measured on 2026-12-25** with synthetic data. The HTTP reader counted
**60,500 documents** without the wiki and **65,500** with it in separate
local keyword-only loads through the write API.
This checks the arithmetic only. Separately, with 5,000 pages on a local
test server, the Confluence connector made 20,000 permission checks for
2 accounts across both passes. With 64 it stopped before the first check.

## How long will the first import take?

**Calculated for v0.3.0.** Allow about **5 hours for Jira alone**, even
when the other sources run in parallel. Count content, permissions and
members in sequence per source. Allow extra time for a complete listing
(`reconcile`) if due, retries, embedding and publication. Give the
[worker timeout](cli.md#sync-sources) room for the whole run.

**[Measured requests on 2026-12-26](assets/sizing-run.json).** The connectors
read synthetic data with synchronized rights from simulated services.
Each column starts without a cursor. Pages held up to 100 items.
No live service was timed.

| Source and measured sample | Content | Permissions | Members | Extra if listing |
| --- | ---: | ---: | ---: | ---: |
| Slack, 300 public channels, 15 messages each from one author, no threads | 905 | 1,209 | 906 | 1,510 |
| GitHub, 200 repositories, one README and 150 collaborators each, no issues or pull requests | 2,204 | 3,206 | 1,404 | 1,606 |
| Jira Cloud, 1,000 issues without comments or a JQL filter | 4,051 | 4,043 | 4,043 | 1,045 |
| Google Drive, 10,000 Docs, one manager, no groups, including Directory calls | 10,104 | 10,105 | 2 | 104 |

**Calculated times using vendor limits checked on 2026-12-26.**
These estimates assume no competing traffic. Replace the rates with what
your account sustains.

- **Slack.** For an internal app, budget 50 calls per minute each for
  [history](https://docs.slack.dev/reference/methods/conversations.history/)
  and [channel info](https://docs.slack.dev/reference/methods/conversations.info/).
  We measured 300 history and 600 info calls for content, 900 info calls
  for permissions and 600 for members. Allow about
  (300 + 600 + 900 + 600) ÷ 50 = **48 minutes** for these calls in
  sequence. [Other calls and app types](connectors/slack.md#the-first-sync)
  can add time.
- **GitHub.** The three reads total 6,814 requests. We measured 2 app
  authentication calls per read. At 200 installation requests per minute
  (assumed), (6,814 − 6) ÷ 200 ≈ **34 minutes**. That fits the
  [installation limit](https://docs.github.com/en/rest/using-the-rest-api/rate-limits-for-the-rest-api#primary-rate-limit-for-github-app-installations)
  of 12,500 per hour here, or 15,000 on Enterprise Cloud. At 15-minute
  intervals, rights alone would take 4 × (3,206 + 1,404 − 4) = 18,424
  installation requests per hour and could delay revocations.
- **Jira Cloud.** Scaling the sample gives about 50 × (4,051 + 4,043 +
  4,043) = **606,850 requests**. At [2 minutes per 1,000 issues](connectors/jira.md#limits)
  per read, allow 50 × 2 × 3 = **300 minutes**. Each read made 2,000
  issue and 2,000 comment requests in the sample (measured). That averages
  2,000 ÷ 120 ≈ 17 per second per endpoint, below the
  [paid plan rates](https://developer.atlassian.com/cloud/jira/platform/rate-limiting/)
  of 150 for issue GET and 100 for comment GET. Bursts can still hit
  the limit. The connector uses an API token, outside the app points quota.
- **Google Drive.** The main calls were 10,000 exports and 10,000 file
  permission lists (measured). At 200 and 100 [quota units](https://developers.google.com/workspace/drive/api/guides/quotas)
  each, that is 3 million units. With one manager, the user limit of
  325,000 units per minute is tighter than the project limit of 1 million.
  Allow 3,000,000 ÷ 325,000 ≈ **9.2 minutes** at that rate just for
  these calls. Check the project's actual quota before starting.

## How much memory and disk?

**Measured on 2026-12-26** in one local run of the full Linux x86-64
debug build (`50025e813`, Intel Core i9-12900H). The [write API](http-write.md)
published **60,500 documents in 13.45 seconds** across two successive
requests (50,000 and 10,500 rows). This times the HTTP writes after
preparing the input. It excludes the source reads above.

| Process | Peak resident memory | Files on disk after import and search |
| --- | ---: | ---: |
| Writer, 2 threads, 1 job | 330.4 MiB | 16.3 MiB in the local store |
| Reader, initially empty mirror | 146.5 MiB | 16.3 MiB in the mirror |

Each row had a numeric ID and 512 bytes of repetitive English text with
a unique number. The reader counted all rows and found the last by number.
We read Linux `VmHWM` and summed file lengths after the mirror warmed.
This open, keyword-only namespace (needs v0.3.0) had no connector workers,
per-document grants or vectors. Longer text, less repetition, retained
versions and concurrent searches can need much more. See
[reader memory](performance.md#size-the-memory-of-a-reader) and
[writer settings](reader-writer.md#writer) before setting limits.

## What will a month cost?

**Calculated for 30 days after import**, with prices checked on 2026-12-26.
For one namespace, one writer and one reader with API keys, allow about
**$2.27 for storage requests**. Keyword-only search makes no embedding calls.
This excludes machines, stored bytes, transfer, directory pulls and cleanup requests.

[Amazon S3 Standard in US East (N. Virginia)](https://aws.amazon.com/s3/pricing/)
charges $0.0004 per 1,000 GET or HEAD requests and $0.005 per 1,000 PUT,
POST, COPY or LIST requests. The table uses the [storage request estimates](storage-costs.md#estimate-your-deployment).

| Monthly activity | Calculation | Cost |
| --- | --- | ---: |
| Reader checks every 30 seconds and idle writer checks every minute | (172,800 + 129,600) reads and 43,200 lists | $0.337 |
| One publication every 15 minutes, including maintenance | 2,880 × (100 writes + 100 reads) | $1.555 |
| Content, permissions and members every 2 hours for Slack and Jira, hourly for GitHub and every 15 minutes for Drive, plus daily listings | [3 × (360 + 360 + 720 + 2,880) + 4 × 30] × $0.0000236 per pass | $0.309 |
| Each publication wakes all sources with no work due | 2,880 × 4 sources × (3 reads × 4 kinds + policy + manifest) | $0.065 |

**Calculated with optional embeddings.** [OpenAI text-embedding-3-small](https://developers.openai.com/api/docs/models/text-embedding-3-small)
costs $0.02 per million input tokens at the standard rate. Assume 200 billed tokens
per document and 10 per search. The first import costs 60,500 × 200 ×
$0.02 ÷ 1,000,000 = **$0.242**. If 1% of documents need new vectors daily
and each person makes 10 uncached searches a day, the month adds
30 × (605 × 200 + 150 × 10 × 10) × $0.02 ÷ 1,000,000 ≈ **$0.08**.
Use billed tokens from your own sample for longer documents.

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
