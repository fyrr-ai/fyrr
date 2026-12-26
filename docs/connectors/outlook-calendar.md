# Outlook Calendar connector

> **In short**
>
> - **Reads** the events of one work or school calendar between two dates.
> - **Leaves out** cancelled events, drafts, events marked private, personal or
>   confidential, attendees and attachments.
> - **Needs** a Microsoft Graph token or [automatic renewal](#automatic-renewal-needs-v030).
> - **Rights with `sync`** come from
>   [reader profiles with Microsoft accounts](access.md#microsoft-accounts).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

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

[App registration](README.md#microsoft-365-app-registration-needs-v030) requires
`permissions = "fixed"`. The app does not check each reader's Microsoft rights.
App-only renewal has not been tested against a real Microsoft tenant.

Use the application permission
[`Calendars.Read`](https://learn.microsoft.com/en-us/graph/permissions-reference#calendarsread)
with admin consent and restrict access to the intended mailbox in Exchange.
`Calendars.ReadBasic.All` omits event bodies.

## Documents

Each event is one document; a repeating meeting gives one for every date. The ID is
`outlook-calendar:<owner-id>:<calendar-id>:<event-id>`. The document holds the subject, or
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

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a delegated token of their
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
