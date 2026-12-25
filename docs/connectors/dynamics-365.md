# Dynamics 365 connector

> **In short**
>
> - **Reads** the name and the description of the active
>   [accounts](https://learn.microsoft.com/en-us/power-apps/developer/data-platform/webapi/reference/account?view=dataverse-latest)
>   you list, from one Dataverse environment.
> - **Leaves out** contacts, owners, activities and attachments.
> - **Needs** a Microsoft Entra access token for the environment.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Give the connector's identity read access to the accounts and their fields `accountid`,
   `name`, `description` and `statecode`.
2. Get an Entra access token for the environment. Put it into `FYRR_DYNAMICS_365_TOKEN` in the
   writer's environment. The connector does not renew it: replace it before it expires.
3. Copy the GUIDs of 1 to 64 accounts, in lower case.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "dynamics-365-sales"
type = "dynamics-365"
permissions = "fixed"
readers = ["grp:sales"]

[sources.settings]
api_endpoint = "https://example.crm.dynamics.com"
access_token = { env = "FYRR_DYNAMICS_365_TOKEN" }

[sources.scope]
account_ids = ["11111111-1111-4111-8111-111111111111"]
```

`api_endpoint` is the address of the environment, without the API path. With `fixed`, readers
also see descriptions that Dataverse's row and field security would hide from them.

## Documents

Each account is one document with the ID `dynamics-365:account:<accountid>`. It holds the name
and the description, or only the name when there is no description.

| Field | Value |
| --- | --- |
| `source_type` | `dynamics-365-account` |
| `status` | `active` |

Deactivated and deleted accounts are removed. **So is everything when Dataverse answers with an
empty list**, which it can do when the connector's identity loses its read access.

## Limits

- **Needs v0.3.0.** An account with a missing name or a malformed description goes
  into [quarantine](../architecture.md#terms). It stays in the listing. The next run
  tries it again even if it has not changed.
- If the main account returns an unusable account ID, fyrr reads the other
  accounts, then fails the run. It cannot safely decide which old accounts to
  remove or who can read them. If only one reader's list has a missing ID, only
  that reader loses access.
  If every account fails or the listing is inconsistent, the run fails.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs a delegated token of their
own for the environment. **Never use the token of an application or of a shared account.**
fyrr cannot tell it from a person, and the person would find everything that this account
can read:

```toml
[[sources.settings.profiles]]
user_id = "22222222-2222-4222-8222-222222222222"
access_token = { env = "FYRR_DYNAMICS_365_ALICE_TOKEN" }
```

`user_id` is not a free name here. It is the person's Dataverse user ID in lower case: the
`UserId` that `/api/data/v9.2/WhoAmI` returns for their token. The Entra object ID is something
else. The connector checks that the token belongs to this user, that the user is not the
connector's own, and that both are in the same organization.

[Connect](access.md#connect-accounts-to-people)
`usr:profile:dynamics-365-sales:22222222-2222-4222-8222-222222222222` to Alice. If field
security hides a description from her, she does not get that account.
