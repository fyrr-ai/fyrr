# Zoom connector

> **In short**
>
> - Indexes cloud recording audio transcripts for one Zoom host over a
>   fixed range of UTC dates in one calendar month.
> - Every fixed reader can search every transcript, including transcripts
>   from passcode-protected recordings.
> - With synchronized access, each reader must independently retrieve the
>   matching transcript through the API.

## Setup

**Check permission to index transcripts before connecting an account.**
Review the [Zoom API terms](https://www.zoom.com/en/trust/legal/zoom-api-license-and-tou/)
and your recording and retention policies. Only enable this connector if
you have permission to store searchable copies of transcript text in fyrr.

1. Enable cloud recording and [audio transcription](https://support.zoom.com/hc/en/article?id=zm_kb&sysparm_article=KB0064927)
   on a supported plan.
   Use an account-level OAuth app with
   [`cloud_recording:read:list_user_recordings:admin`](https://developers.zoom.us/docs/api/meetings/#tag/cloud-recording/GET/users/{userId}/recordings).
   Put its OAuth access token in the writer environment. Replace it before
   expiry. The connector does not refresh tokens.
2. Use the host's Zoom user ID, such as the `host_id` in a recording.
   Email addresses and `me` are rejected. Set `from_date` and `to_date` to
   the first and last UTC dates to include. Use separate sources for
   different hosts, months or audiences. Prefer a completed month so
   unfinished transcripts do not block access updates.
3. Choose [synchronized access](#synchronized-access) or grant fixed
   access to readers allowed to see the entire range. Revoking a reader's
   Zoom access does not revoke fixed access in fyrr.

## Configuration

Install the `zoom` extra as described in [shared configuration](README.md#shared-configuration).
`settings.api_endpoint` defaults to `https://api.zoom.us`. An override
receives the bearer token and must serve downloads at the same origin.

```toml
[[sources]]
id = "zoom-engineering-march"
type = "zoom"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_ZOOM_TOKEN" }

[sources.scope]
host_id = "Abcdefghijklmnopqrstuw"
from_date = "2026-03-01"
to_date = "2026-03-31"
```

## Documents and limits

Each completed `TRANSCRIPT` file produces a `zoom-transcript` with root ID
`zoom:<host-id>:<meeting-uuid>:<file-id>`. Separate occurrences of a recurring
meeting have distinct UUIDs. The meeting topic precedes the WebVTT cue text,
including speaker names. Cue numbers and timestamps are omitted. The host ID
becomes `project` and the meeting start becomes `updated_at`. The source link
opens Zoom's recordings page. The connector omits recording passcodes,
sharing links and download URLs.

The connector requests only cloud recordings of meetings and webinars.
It skips files uploaded in the web portal, media, chat, closed captions and
summaries. It does not retrieve standalone AI Companion transcripts or My
Notes. Each scan verifies dates, hosts, file counts, meeting UUIDs, pagination
tokens and totals. An incomplete listing, unfinished transcript, invalid UTF-8
or malformed Zoom WebVTT stops the scan. A missing transcript can remain
searchable until two complete scans agree on the remaining IDs and the writer
publishes the deletion.

[Downloads](https://developers.zoom.us/docs/api/using-zoom-apis/#download-url)
require a single opaque path segment under `/rec/download/` without a query
or fragment. With the default API, the connector also accepts HTTPS downloads
from `zoom.us` and regional hosts like `us02web.zoom.us`. It follows one
HTTP 302 redirect to an HTTPS subdomain of `zoom.us` without credentials.
Other download locations, files over 16 MiB and byte count mismatches stop
the scan.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token and host scope. Add up to 64 profiles with unique, stable user IDs
and separate OAuth tokens in distinct environment variables. Each token
must allow the reader to list recordings for the configured host and
download their transcripts. Verify those permissions for each reader.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_ZOOM_ALICE" }
```

Verify who owns each token and explicitly link
`usr:profile:zoom-engineering-march:alice` to Alice in the directory.
An account-wide token can expose recordings beyond a participant's own
access. Attending a meeting or having a sharing link grants nothing by
itself. Sync members and permissions and commit after changing a binding.

With profiles configured, permission and member runs scan the host and
download transcripts twice as the primary account and each reader.
The rendered text and metadata must match the published revision and
grants must agree across passes. A missing personal token or failed
personal read excludes that reader from the whole source for that pass.
Only readers with a matching transcript appear in the member snapshot.
A successful permission run can revoke access before content deletion.
An empty profile list grants nobody access.

A primary read failure, conflicting grants or duplicate token values stop
the run. Previously published grants can remain in effect.
