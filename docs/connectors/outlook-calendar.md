# Outlook Calendar connector

One source reads the [Microsoft Graph calendar view](https://learn.microsoft.com/en-us/graph/api/calendar-list-calendarview?view=graph-rest-1.0)
of a single work or school calendar. Graph expands recurring meetings into
individual occurrences and exceptions in the selected window.

Only events with normal sensitivity are indexed. The connector skips
personal, private and confidential events, drafts and cancellations.
**Every fixed reader can search every indexed appointment.** Normal event
bodies can contain private notes, meeting links and access codes. Choose a
calendar that all fixed readers may see. Sharing changes do not revoke
fixed grants.

## Setup

1. Install the `outlook-calendar` extra as described in
   [shared configuration](README.md#shared-configuration).
   Obtain a delegated Graph token with
   [Calendars.Read](https://learn.microsoft.com/en-us/graph/permissions-reference#calendarsread)
   for the owner, or `Calendars.Read.Shared` and full event details for
   a shared calendar. Basic access can omit event bodies.
   Set `FYRR_OUTLOOK_CALENDAR_TOKEN` in the writer environment. Replace it
   before expiry and restart the writer. Any override of
   `settings.api_endpoint` (default `https://graph.microsoft.com`) receives
   every token. Use a trusted HTTPS origin.
2. Use the owner's lowercase Microsoft Entra object ID for `owner_id`.
   Copy the case-sensitive calendar ID without URL encoding from the
   [owner's calendars](https://learn.microsoft.com/en-us/graph/api/user-list-calendars?view=graph-rest-1.0).
   Every account reads `/v1.0/users/{owner_id}/calendars/{calendar_id}/calendarView`
   in the same mailbox.
3. Choose a fixed window of 1 to 366 days. Both dates are at midnight UTC.
   The start is inclusive and the end exclusive. Events spanning the
   start boundary are included.

```toml
[[sources]]
id = "outlook-calendar-ops"
type = "outlook-calendar"
permissions = "fixed"
readers = ["grp:ops"]

[sources.settings]
access_token = { env = "FYRR_OUTLOOK_CALENDAR_TOKEN" }

[sources.scope]
owner_id = "33333333-3333-4333-8333-333333333333"
calendar_id = "AAMkAA=="
start_date = "2026-03-01"
end_date = "2026-04-01"
```

## Synchronized access

Set `permissions = "sync"`, remove `readers` and configure the identity key,
intervals and [delegated Graph profiles](onedrive.md#delegated-access-checks).
Keep the calendar scope above. Give each reader a distinct delegated token
with the calendar permissions above and access to their own Graph profile.
Link each account explicitly to `usr:graph:<host>:<user-id>`.

Each permission or member sync checks the enabled user's Entra ID via
`/me` and reads the entire window with that user's token. A reader must see
the same event ID, `changeKey`, rendered text and metadata as the primary
account and the index. A free/busy view cannot prove access to missing
details. A denied or incomplete scan excludes that reader. Only readers
with a match appear as members. No group or anonymous grants are inferred.
Two scans must agree. Primary errors or inconsistent grants stop the sync
and can leave previous grants in place until the next successful commit.

## Documents and deletions

Each `outlook-calendar-event` contains the subject, UTC times and inline body.
The connector extracts text from HTML and stores the Outlook web link as
the source URI. It does not request attendees, attachments or online
meeting details separately. The root ID combines `outlook-calendar:`,
the owner ID, calendar ID and case-sensitive
[immutable event ID](https://learn.microsoft.com/en-us/graph/outlook-immutable-id)
separated by colons. A new `changeKey` requires fresh proof even for
unchanged text.

Each scan requests pages of 25 events. An event that Graph repeats on the next
page, because another one was added meanwhile, is read once. Missing
visibility flags, other duplicate IDs and invalid pages fail the scan. Events
outside the window are left out:
in a calendar whose time zone is not UTC, Graph also lists all-day events of
the day before or after it. Changing the window, marking a meeting private or
cancelling it can remove previously indexed events. Deletion requires two
complete scans that both leave the event out and a writer commit.
