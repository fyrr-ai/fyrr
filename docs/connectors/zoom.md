# Zoom connector

> **In short**
>
> - **Reads** audio transcripts of cloud recordings for named Zoom hosts.
>   With `fixed`, every reader can see every transcript, including interviews,
>   one-to-one meetings and passcode-protected recordings.
> - **Leaves out** video, audio, chat, captions, summaries, AI Companion transcripts and files
>   uploaded in the web portal.
> - **Needs** an account-level OAuth token or a [Server-to-Server OAuth
>   app](#renew-the-content-token) (needs v0.3.0).
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against a stand-in. We have not tested a live Zoom account. Start with test data
>   ([what this means](README.md#all-connectors)).

**Check that you may do this.** Read the [Zoom API
terms](https://www.zoom.com/en/trust/legal/zoom-api-license-and-tou/) and your own rules
for recordings. Use the connector only if you may keep searchable copies of transcripts.

## Setup

1. Turn on cloud recording and [audio
   transcription](https://support.zoom.com/hc/en/article?id=zm_kb&sysparm_article=KB0064927).
   They need a paid plan that has both.
2. Create an account-level OAuth app with the scope
   [`cloud_recording:read:list_user_recordings:admin`](https://developers.zoom.us/docs/api/meetings/#tag/cloud-recording/GET/users/{userId}/recordings).
   Put its access token into `FYRR_ZOOM_TOKEN` in the writer's environment.
   For automatic renewal, [use a Server-to-Server OAuth app](#renew-the-content-token)
   instead.
3. Choose the hosts whose recordings the readers may search. Prefer the Zoom
   user ID (`host_id` on a recording). An email address can change or be reassigned.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "zoom-engineering"
type = "zoom"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_ZOOM_TOKEN" }

[sources.scope]
hosts = ["anna@example.org", "ben@example.org"]
since_days = 90
```

Replace a pasted token before it expires. A custom `api_endpoint` requires a
pasted token. The writer needs to reach `api.zoom.us`, `zoom.us` and `*.zoom.us`.

## Choose hosts and dates

**Needs v0.3.0.** Set `hosts` to a nonempty list of Zoom user IDs or email
addresses. Name each host once. fyrr refuses `*` because automatically adding
hosts could expose private interviews and one-to-one meetings to everyone in
`readers`. For one host you can keep `host_id` instead. It takes only a Zoom
user ID. Neither option accepts `me`.

With either option, `since_days` keeps 1 to 365 UTC days, including today.
For example, to follow the last 90 days of one host, use this scope.

```toml
[sources.scope]
host_id = "Abcdefghijklmnopqrstuw"
since_days = 90
```

The writer fixes the dates at the start of the scan and splits them at calendar
month boundaries. Each day belongs to one request range. Zoom can take time to
finish a transcript, so allow enough days for the next scan to find it.

For a fixed range, replace `since_days` with `from_date` and `to_date` in the
same calendar month. Both UTC dates are included. Keeping `host_id` and fixed
dates preserves document IDs, revisions and requests. Switching from `host_id`
to `hosts` keeps document IDs and rewrites each revision once to record how
the host was selected.

```toml
[sources.scope]
host_id = "Abcdefghijklmnopqrstuw"
from_date = "2026-03-01"
to_date = "2026-03-31"
```

A transcript disappears after two complete walks of its host miss it, including
when it ages out of the window. Keep a departed host in the list to keep reading
the recordings Zoom still lists within the date range. The writer does not
require an active user directory entry.

With `hosts` or `since_days`, a 403, 404 or repeated 500 while reading one host
keeps its indexed transcripts and lets the others continue. Even a failure on
the last page prevents deletions for that host. Check `fyrr writer status --sources`
for counts of unread hosts. A 404 alone never confirms deletion. Removing a
user ID or email address from `hosts` removes that host's transcripts even if
another host is unreadable.

## Renew the content token

**Needs v0.3.0.** The writer can renew the token it uses to read recordings
and transcripts during a scan. We tested this with a simulated service only.
We have not tested renewal with a live Zoom account.

1. [Create a Server-to-Server OAuth app](https://developers.zoom.us/docs/internal-apps/create/)
   in the host's account. Add the
   [`cloud_recording:read:list_user_recordings:admin` scope](https://developers.zoom.us/docs/internal-apps/oauth-scopes-granular/)
   and activate the app. Make sure the app owner can download the recordings.
2. Copy the account ID and client ID from the app. Put the client secret in
   `FYRR_ZOOM_CLIENT_SECRET` on the writer.
3. Replace the `[sources.settings]` block above with this one. Leave
   `api_endpoint` at its default.

```toml
[sources.settings.app]
account_id = "your-account-id"
client_id = "your-client-id"
client_secret = { env = "FYRR_ZOOM_CLIENT_SECRET" }
```

With [Zoom Server-to-Server OAuth](https://developers.zoom.us/docs/internal-apps/s2s-oauth/),
the writer gets a new token from `https://zoom.us/oauth/token` before expiry.
It keeps the token in memory. If Zoom returns 401 on a recording list or
transcript download, the writer renews once and retries that request.

Run `fyrr writer status --sources` after a failure. The table and `--json`
show `zoom_token_refused` when Zoom refuses the login. Check the account ID,
client ID, client secret, app activation and recording scope. If you pasted a
token, replace it. A successful run of the same kind clears it.

## Documents

Each transcript is one document with the ID `zoom:<host-id>:<meeting-uuid>:<file-id>`. A
repeating meeting gives one for every date. The document holds the meeting's topic and
what was said, with the names of the speakers but without times.

| Field | Value |
| --- | --- |
| `source_type` | `zoom-transcript` |
| `project` | The host ID |
| `updated_at` | When the meeting started |

Every document links to Zoom's page with recordings, not to the one recording. Passcodes
and sharing links are not indexed.

## Limits

- Split large host lists across sources or shorten the window if a scan exceeds
  100,000 documents (`document_limit`) or 10,000 requests (`request_limit`).
  Each host needs at least one request per month, plus pagination and downloads.
- **Needs v0.3.0.** fyrr puts an unfinished transcript, one without a topic,
  one over 16 MiB, or one that is not valid UTF-8 or WebVTT into
  [quarantine](../architecture.md#terms). It stays in the listing. The next run
  tries it again even if it has not changed.
- If the main account returns an unusable meeting or file ID, fyrr reads the other
  transcripts, then fails the run. It cannot safely decide which old transcripts to
  remove or who can read them.
- An invalid meeting type or start time stops the scan because fyrr cannot tell if the
  recording belongs in this source. A meeting with neither a topic nor a transcript,
  an incomplete file list or conflicting file details cannot confirm a deletion,
  so the scan stops. The run fails if every transcript fails.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs an OAuth token of their own
that can list the relevant hosts' recordings and download their transcripts.
The writer never uses the content app for a reader or renews personal tokens.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_ZOOM_ALICE" }
```

To replace Alice's token without editing the source, [set up encrypted
credentials](../cli.md#store-a-credential) and add this mapping once.

```toml
[writer.credentials]
FYRR_ZOOM_ALICE = "zoom-alice"
```

Put Alice's new personal token in `FYRR_ZOOM_ALICE` and run this command
before each expiry. The next permissions sync uses the new token.

```sh
fyrr writer credential --name zoom-alice --from-env FYRR_ZOOM_ALICE
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:zoom-engineering:alice`
to Alice.

- A personal 400 (for example, a missing OAuth scope) or 401 (an expired
  token) excludes that reader from the source. Other readers' access changes
  can still take effect.
- With `hosts` or `since_days`, a 403 or 404 for the content account revokes
  access to that host's transcripts. A temporary 500 withholds new grants and
  preserves published access to unchanged revisions.
- With those options, a personal 403 or 404 excludes that reader from the
  affected host. A personal 429 or 500, a malformed listing or an exhausted
  request or document budget stops the permissions or members run. The last
  published rights stay in force.
- With `host_id` and fixed dates, a failed personal scan still excludes only
  that reader, including on 429, 500 or an incomplete listing.
- Having attended a meeting, or having its sharing link, gives no access in fyrr.
- Do not put a token for the whole account into a profile. It opens recordings that the
  person may not see.
