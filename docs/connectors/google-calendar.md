# Google Calendar connector

> **In short**
>
> - Reads ordinary events from one explicitly selected calendar.
> - Every fixed reader can search every indexed event, including past events.

## Setup

1. Enable the Google Calendar API and obtain an OAuth access token with
   [`calendar.events.readonly`](https://developers.google.com/workspace/calendar/api/v3/reference/events/list).
   The account needs to see event details. Free/busy access is insufficient.
   Replace the token in the writer's environment before it expires.
2. Copy the calendar ID from **Settings → Integrate calendar**.
   Use the full ID including its domain. The `primary` alias is refused.
3. Choose fixed readers who may see all descriptions and locations on this
   calendar. Changing calendar access does not change the reader list in fyrr.

## Configuration

Install the `google-calendar` extra as described in [shared configuration](README.md#shared-configuration).
`settings.api_endpoint` defaults to `https://www.googleapis.com`. Use only a trusted
HTTPS origin for an override. It receives every configured bearer token.

```toml
[[sources]]
id = "team-events"
type = "google-calendar"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.settings]
access_token = { env = "FYRR_GOOGLE_CALENDAR_TOKEN" }

[sources.scope]
calendar_id = "team@example.org"
```

## Documents and limits

Each `google-calendar-event` has the root ID `google-calendar:<calendar-id>:<event-id>`.
The calendar ID becomes `project`, the event API endpoint becomes `source_uri`
and `updated` becomes `updated_at`. Each document contains the event title,
start, exclusive end, location and plain text from the description. Guest
lists, conferencing fields and attachments are excluded. Meeting links or
names written in the description remain searchable.

The connector scans [default events](https://developers.google.com/workspace/calendar/api/v3/reference/events)
without expanding recurring series. It indexes the series and any eligible
exceptions returned by Google. It skips cancelled, private and confidential
events and private copies. Events with default visibility are included even
when the calendar itself is private.

Each pass starts at the beginning and follows page tokens through empty
pages. The final page must contain a sync token. A failed scan can leave
older events searchable. Disappearing events, including newly private
events, require two complete scans with matching root IDs and a writer
commit for deletion. Each pass allows up to 100,000 events including
skipped entries. The response limit is
16 MiB per request. A scan allows up to 10,000 requests including retries.

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure
[identity and intervals](README.md#shared-configuration). Keep the primary
token and add up to 64 profiles with unique, stable user IDs. Use a
separate environment variable and a distinct OAuth access token for
each account.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GOOGLE_CALENDAR_ALICE" }
```

Verify that Alice owns the token before linking
`usr:profile:team-events:alice` to her in the directory. A wrong binding
can expose another person's calendar.

With profiles configured, permission and member runs read the calendar
twice as the primary account and each available reader. Both passes
must agree on grants. A reader sees an event only when its extracted
text and metadata match both the primary view and the indexed revision.
A redacted description cannot grant access to the full description.
New or changed events require fresh proof. Only readers with at least
one matching event appear as members.

A missing personal token or failed personal read excludes that reader
from the pass. An empty profile list grants nobody access. A successful
permission sync and commit can revoke access before content deletion.
A failed primary read, reused credentials or inconsistent grants can
stop the run and leave previous grants in effect.
