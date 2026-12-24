# Zoom connector

> **In short**
>
> - **Reads** the audio transcripts of the cloud recordings of one Zoom host, within one month.
> - **Leaves out** video, audio, chat, captions, summaries, AI Companion transcripts and files
>   uploaded in the web portal.
> - **Needs** the token of an account-level OAuth app.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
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
3. Find the host's Zoom user ID, such as the `host_id` of a recording. An e-mail address
   or `me` does not work.
4. Add the source, then [try it and publish it](README.md#add-a-source).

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

- **`from_date`** and **`to_date`** are days in UTC, both included, in the same month. Use one
  source for each host and month.
- **Choose a month that is over.** A transcript that Zoom has not finished stops the whole
  scan.
- With `fixed`, everybody in `readers` finds every transcript, also of recordings that have a
  passcode.
- The connector does not renew the token: replace it before it expires.

The writer needs to reach `api.zoom.us`, `zoom.us` and `*.zoom.us`.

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

**One bad transcript stops the whole scan:** one over 16 MiB, or one that is not valid
UTF-8 or WebVTT. It does not go into quarantine. To go on without it, leave its day out of
the dates.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs an OAuth token of their own
that can list the host's recordings and download their transcripts:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_ZOOM_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:zoom-engineering-march:alice`
to Alice.

- Having attended a meeting, or having its sharing link, gives no access in fyrr.
- Do not put a token for the whole account into a profile. It opens recordings that the
  person may not see.
