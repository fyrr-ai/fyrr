# Google Calendar connector

> **In short**
>
> - **Reads** the events of one Google calendar, past ones too.
> - **Leaves out** cancelled, private and confidential events, guest lists, conference details and
>   attachments.
> - **Needs** a service account (needs v0.3.0) or an OAuth access token with `calendar.events.readonly`.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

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

## Documents

Each event is one document with the ID `google-calendar:<calendar-id>:<event-id>`. It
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

A calendar can have up to 100,000 events, counting the ones that are left out. Google
Calendar has a [quota for each minute](README.md#what-every-connector-does).

## Synchronized access

Even with a service account, [replace each personal token](../cli.md#replace-a-google-access-token) before it expires.

First [set up `sync`](access.md#set-it-up). Each person needs an OAuth token of their own:

```toml
[[sources.settings.profiles]]
user_id = "alice"
access_token = { env = "FYRR_GOOGLE_CALENDAR_ALICE" }
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:team-events:alice` to Alice.
She gets an event only when she sees all of its details. An event that Google shows her
without its description stays hidden from her.
