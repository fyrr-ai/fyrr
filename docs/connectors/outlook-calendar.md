# Outlook Calendar connector

> **In short**
>
> - **Reads** one work or school calendar between two dates or the default calendars
>   of an [Entra group](#team-calendars-needs-v030) (needs v0.3.0).
> - **Leaves out** cancelled events, drafts, events marked private, personal or
>   confidential, attendees and attachments.
> - **Needs** a Microsoft Graph token or [automatic renewal](#automatic-renewal-needs-v030).
> - **Rights with `sync`** go to the owners of team calendars. For one
>   calendar they come from
>   [reader profiles with Microsoft accounts](access.md#microsoft-accounts).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

For one calendar, follow these steps. For a group, use [team calendars](#team-calendars-needs-v030).

1. Get a delegated Microsoft Graph token. Put it into `FYRR_OUTLOOK_CALENDAR_TOKEN` in the
   writer's environment. It needs one of these permissions:
   - [`Calendars.Read`](https://learn.microsoft.com/en-us/graph/permissions-reference#calendarsread)
     for the account's own calendar;
   - `Calendars.Read.Shared` for a calendar shared with it, with all event details.
2. Find the owner of the calendar: `owner_id` is their Microsoft Entra object ID, in
   lowercase.
3. [List the owner's
   calendars](https://learn.microsoft.com/en-us/graph/api/user-list-calendars?view=graph-rest-1.0)
   and copy the `id` of the one you want into `calendar_id`, exactly as it is.
4. Choose the dates, at most 366 days.
5. Add the source, then [try it and publish it](README.md#add-a-source).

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

- **`start_date`** and **`end_date`** are at midnight UTC. The end date itself is not
  included. An event that crosses the start date is.
- With `fixed`, everybody in `readers` finds every event, with the notes, meeting links and
  access codes in its text. Choose a calendar that all of them may see.
- Replace a pasted token before it expires and restart the writer.

### Automatic renewal (needs v0.3.0)

For one calendar, [app registration](README.md#microsoft-365-app-registration-needs-v030) requires
`permissions = "fixed"`. The app does not check each reader's Microsoft rights.
App-only renewal has not been tested against a real Microsoft tenant.

Use the application permission
[`Calendars.Read`](https://learn.microsoft.com/en-us/graph/permissions-reference#calendarsread)
with admin consent and restrict access to the intended mailbox in Exchange.
`Calendars.ReadBasic.All` omits event bodies.

## Team calendars (needs v0.3.0)

Each person finds only their own copy of a meeting. The group gets no rights.
Team calendars have been tested only against a local Microsoft Graph stand-in.
These tests used synthetic accounts and events without a Microsoft 365 tenant.

1. Add people directly to an Entra group. Copy its object ID into `group_id`.
   Graph must report `accountEnabled = true` and `userType = "Member"`.
   fyrr skips guests, disabled users, nested groups, devices, contacts and service principals.
2. [Register an app](README.md#microsoft-365-app-registration-needs-v030).
   Get admin consent for the application permissions
   [`GroupMember.Read.All`](https://learn.microsoft.com/en-us/graph/api/group-list-members?view=graph-rest-1.0)
   and `User.Read.All` to read membership and account status.
3. Restrict [calendar access](https://learn.microsoft.com/en-us/graph/api/calendar-list-calendarview?view=graph-rest-1.0)
   to the intended mailboxes. Assign `Application Calendars.Read` with a scope in
   [Exchange RBAC for Applications](https://learn.microsoft.com/en-us/exchange/permissions-exo/application-rbac).
   Remove any tenant-wide Entra grant for the same right because grants add up.
   If you use an existing Exchange application access policy, grant the Graph
   application permission `Calendars.Read` with admin consent and scope it with that policy.
4. [Connect](access.md#connect-accounts-to-people) each owner to
   `usr:graph:graph.microsoft.com:<lowercase Entra user UUID>`. Use a new source
   with `sync` and the default Graph endpoint. Omit `access_token`, `profiles`,
   `owner_id`, `calendar_id`, `start_date` and `end_date`.

```toml
[[sources]]
id = "team-calendar"
type = "outlook-calendar"
permissions = "sync"
intervals = { permissions = "15m", members = "15m" }

[sources.settings.app]
tenant_id = "11111111-1111-4111-8111-111111111111"
client_id = "22222222-2222-4222-8222-222222222222"
client_secret = { env = "FYRR_GRAPH_SECRET" }

[sources.scope]
group_id = "33333333-3333-4333-8333-333333333333"
since_days = 90
```

The rolling UTC window starts `since_days` days ago (1–365, default 90) and
ends 365 days ahead. Graph needs an end time to expand recurring meetings.
To withdraw access when an owner leaves or is disabled, run
`fyrr writer sync team-calendar --kind permissions` and then `fyrr writer commit`.
This also hides events that become private or leave the window. Content or
reconcile and commit remove the copy after two reads miss it.
`fyrr writer sync team-calendar --kind content --dry-run` checks the import
without changing any documents or rights.

Two group lists must agree before any calendar is read. A failed group read
preserves the published rights and documents. If Graph cannot confirm the
account status or user type, or the calendar cannot be read, the permissions
sync and commit hide that owner's copies without deleting them. Other calendars
continue syncing. Once Graph confirms membership again, sync both permissions
and members and commit to restore access.

Check [`fyrr writer status --sources`](../cli.md#status)
for `unread_parts` and `reconcile_unread_parts`. The `unreadable` count clears
after the next complete read of that kind.

**Calculated requests for 100 people** with one group page, one page of up to
25 events per person and no retries. The first content sync takes 2 group
reads and 100 calendar reads. Permissions, members and reconcile each take
2 group reads and 200 calendar reads. That is 708 Graph requests plus 4 token
exchanges for the first sync. Content needs a second walk to confirm deletions.
Allow up to 1,000 group entries, 100,000 events per walk across the team and
10,000 Graph requests per sync kind including retries.

## Documents

Each event is one document; a repeating meeting gives one for every date. The ID is
`outlook-calendar:<owner-id>:<calendar-id>:<event-id>`. Team calendars use
`primary` for the calendar ID. The document holds the subject, or
`(No subject)`, the start and end in UTC, and the text of the invitation.

| Field | Value |
| --- | --- |
| `source_type` | `outlook-calendar-event` |
| `project` | The calendar ID |

An event is removed when it is deleted, cancelled, marked private or no longer between the
two dates.

### Location and all-day events (needs v0.3.0)

You can search for the location when the invitation names one. Events that last all day
say `All day` below the times.

The first content sync after the upgrade republishes every event once. With
`permissions = "sync"`, run `fyrr writer sync && fyrr writer commit` to publish the events
and their rights together.

### Incomplete events (needs v0.3.0)

For [team calendars](#team-calendars-needs-v030), one incomplete event, such as a
meeting without a link, can make the owner's entire calendar `unreadable`.
Even complete events stay hidden until a successful permissions sync and commit
restore access.

For a single calendar, other events keep syncing when Microsoft Graph leaves out
these details:

| Missing | Result |
| --- | --- |
| Subject, text, location, event type or the all-day mark | The event is indexed without it. |
| Text format | The text is read as plain text. |
| Link, version, start or end | The event goes into [quarantine](../architecture.md#terms). |
| Sensitivity, or whether it is cancelled or a draft | Nobody finds the event, and its indexed copy is removed. |

The sync fails if an event has no ID. It also fails if no event shows its text, or none
shows whether it is private. Then the token may have only `Calendars.ReadBasic`. A failed
sync keeps what is already indexed.

## Synchronized access

For one calendar, first [set up `sync`](access.md#set-it-up). Each person needs a delegated token of their
own with a permission from [Setup](#setup). They must see the full details: somebody who
sees only free and busy times finds nothing. [Microsoft
accounts](access.md#microsoft-accounts) shows how to find their ID and connect them:

```toml
[[sources.settings.profiles]]
user_id = "44444444-4444-4444-8444-444444444444"
access_token = { env = "FYRR_GRAPH_ALICE" }
```

A new version of an event must be confirmed again for each person, even when its text is the
same.
