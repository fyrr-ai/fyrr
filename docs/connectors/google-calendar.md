# Google Calendar connector

> **In short**
>
> - **Reads** one calendar with its history or the primary calendars of a
>   [Workspace group](#team-calendars-needs-v030) (needs v0.3.0).
> - **Leaves out** cancelled, private and confidential events, guest lists, conference details and
>   attachments.
> - **Needs** a delegated service account for a group. One calendar also
>   accepts a shared service account or an OAuth token with `calendar.events.readonly`.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles)
>   for one calendar. In a group, only the owner can search each copy.

## Setup

For one calendar, follow the steps below. For a Workspace group, skip to
[team calendars](#team-calendars-needs-v030).

1. Turn on the Google Calendar API, and get an OAuth access token with
   [`calendar.events.readonly`](https://developers.google.com/workspace/calendar/api/v3/reference/events/list)
   for an account that can see the details of events, not only free and busy times. Put it
   into `FYRR_GOOGLE_CALENDAR_TOKEN` in the writer's environment.
2. Copy the calendar ID from **Settings → Integrate calendar**. Use the whole ID with its
   domain; the alias `primary` is refused.
3. Add the source, then [try it and publish it](README.md#add-a-source).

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

Pasted tokens expire. To [replace the token](../cli.md#replace-a-google-access-token),
map `FYRR_GOOGLE_CALENDAR_TOKEN = "team-events"` under `[writer.credentials]` and run
`fyrr writer credential --name team-events --from-env FYRR_GOOGLE_CALENDAR_TOKEN`.

## Automatic renewal for content (needs v0.3.0)

[Share the calendar](https://developers.google.com/workspace/calendar/api/concepts/sharing)
with the service account's `client_email` as a reader who can see event details.
The writer requests `calendar.events.readonly` and needs no delegation.

Put the [JSON key](https://developers.google.com/workspace/guides/create-credentials)
in `FYRR_GOOGLE_CALENDAR_KEY`. Under `[sources.settings]`, replace `access_token` with
`service_account = { env = "FYRR_GOOGLE_CALENDAR_KEY" }`.
Keep the default API endpoint. The writer renews the token during the scan.

## Team calendars (needs v0.3.0)

Each member searches only their own copy of a meeting. A meeting on eight
members' calendars gives eight documents. The group itself gets no rights.
**A live Workspace run is pending.** The [live connector workflow](../../.github/workflows/live-connectors.yml)
checks sharing on one calendar. Team access has only been tested with a simulated service.

1. Create a Workspace group and add each participating user directly.
   fyrr skips nested groups, suspended and archived accounts, and entries
   without an active user status.
2. Enable the Google Calendar API and Admin SDK Directory API. Have a
   Workspace administrator authorize the service account's client ID for
   [domain-wide delegation](https://developers.google.com/identity/protocols/oauth2/service-account)
   with both scopes below. Put the service account's JSON key in
   `FYRR_GOOGLE_CALENDAR_KEY` and keep the default API endpoint.
   - `https://www.googleapis.com/auth/admin.directory.group.member.readonly`
     lets fyrr [list group members](https://developers.google.com/workspace/admin/directory/reference/rest/v1/members/list)
     as `admin`. Choose an account allowed to list that group.
   - `https://www.googleapis.com/auth/calendar.events.readonly`
     lets fyrr [list events](https://developers.google.com/workspace/calendar/api/v3/reference/events/list)
     as each member on their primary calendar.
3. [Set up synchronized rights](access.md#set-it-up) on a new source.
   Omit `calendar_id`, `profiles`, `access_token` and fixed readers.
   `fyrr config check` exits with code `78` for a group with `permissions = "fixed"`.

```toml
[[sources]]
id = "calendars"
type = "google-calendar"
permissions = "sync"
[sources.intervals]
permissions = "15m"
members = "15m"
[sources.settings]
service_account = { env = "FYRR_GOOGLE_CALENDAR_KEY" }
[sources.scope]
group = "team@example.org"
admin = "admin@example.org"
since_days = 90
```

[Connect](access.md#connect-accounts-to-people) `usr:google-calendar:calendars:<Directory user ID>`
to the owner. Each run reads the group twice and stops if the lists disagree.
When someone leaves or their account is suspended or archived, fyrr withdraws
access after a successful permissions sync and commit.

If Google refuses one member's token, a calendar request fails or an event
is invalid, fyrr keeps that calendar's documents and continues with the others.
A successful permissions sync and commit hide the unreadable calendar from
everyone. Access returns only when both reads of an event match its indexed
revision and the writer commits the grant.

`since_days` sets a rolling window of 1–365 days back (default 90) with no
future cutoff. Google filters by event end time, so ongoing events stay in
scope. Once an event ages out, a successful permissions sync and commit hide it.
A content sync or reconcile followed by a commit removes it.

**Calculated for 100 people**, with one page per group and calendar, no
retries and no token renewals. Initial content takes 2 group requests and
100 calendar requests. Permissions and reconcile each take 2 group requests
and 200 calendar requests. The members sync takes only 2 group requests. Add 101 OAuth
exchanges for each run that reads calendars and 1 for members. The first
sync totals 508 API requests and 304 exchanges, or 812 HTTP requests.
A content run that must confirm deletions reads the calendars twice.

## Documents

One calendar uses `google-calendar:<calendar-id>:<event-id>`. Team calendars use
`google-calendar:<Directory user ID>:<event-id>`. Each document
holds the title, the start and end, the location and the description. The end is
exclusive, as in Google's API.

| Field | Value |
| --- | --- |
| `source_type` | `google-calendar-event` |
| `project` | The calendar ID |
| `status` | The event's status |
| `updated_at` | When the event last changed |

- Only ordinary events are read. Special types are left out, such as focus time, out of
  office and working location.
- An event with the default visibility is read, even when the calendar itself is private.
- A repeating event is one document, not one for each date. A date that differs from the
  series has a document of its own.
- Names and meeting links that somebody wrote into the description are searchable.
- An event that becomes private is removed with the next successful sync and commit.

### Event links and repetition (needs v0.3.0)

Open a search result to see the event in Google Calendar. If Google omits the web link
or sends an invalid one, the result keeps the API address. With `sync`, two accounts
may see different links to the same event. The event details must still match.

Search for `weekly` to find rules such as `Repeats: FREQ=WEEKLY;BYDAY=MO` (every Monday).
The series also lists any dates Google excludes from the rule.

The first content sync after the upgrade republishes every event once. With
`permissions = "sync"`, run `fyrr writer sync && fyrr writer commit` to publish the events
and their rights together.

## Limits

Allow up to 100,000 events across the source, counting the ones left out.
A group may have up to 1,000 entries. Each run allows 10,000 API requests
including retries, excluding OAuth. Google Calendar also has a
[quota for each minute](README.md#what-every-connector-does).

The complete document ID must fit in 512 bytes. For a 21-digit Directory
user ID, that leaves 474 bytes for the event ID. The connector never shortens
IDs. If a team event exceeds the limit or its update time cannot be expressed
in UTC, the calendar counts as `unreadable` until the event is corrected or
leaves the window.

The writer holds one member's events in memory until all pages pass validation.
A failed first read skips the second read for that member. Retries still count
toward the sync timeout. If a run times out, split the group or shorten the
window and rerun the sync.

### When a team sync exceeds a limit (needs v0.3.0)

`request_limit` and `document_limit` stop the whole source. **If the
permissions sync fails, the last published rights stay in force**, even
for someone who left the group.

1. Reduce `since_days` or split the group into non-overlapping groups.
   Keep one on the original source. Give each other group a new source ID,
   keep `permissions = "sync"` and [link owners](access.md#connect-accounts-to-people)
   using that ID. Restart any running `fyrr writer serve` after changing
   the configuration.
2. Retry permissions on the original source and commit. For the example above,
   run `fyrr writer sync calendars --kind permissions && fyrr writer commit`.
   Sync and commit each new source too.
3. Check the time of the last permissions read in `fyrr writer status --sources`.
   Once the reader has [seen the commit](../security.md#revocation), check that
   a test account removed from the group can no longer find its events.

## Synchronized access

For a single calendar, [replace each personal token](../cli.md#replace-a-google-access-token)
before it expires, even with a service account. Team calendars need no personal tokens.

For one calendar, [set up `sync`](access.md#set-it-up) and add a profile for each reader.

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GOOGLE_CALENDAR_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:team-events:alice` to Alice.
She gets an event only when she sees all of its details. An event that Google shows her
without its description stays hidden from her.
