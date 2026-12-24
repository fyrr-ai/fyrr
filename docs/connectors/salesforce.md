# Salesforce connector

> **In short**
>
> - **Reads** the fields you select, from the records you list, of one Salesforce object.
> - **Leaves out** every other record. It accepts no SOQL and follows no relations.
> - **Needs** the OAuth access token of an integration user.
> - **Rights with `sync`** come from [reader profiles](access.md#reader-profiles).

## Setup

1. Create an integration user that may use the API and read the records and fields. Get an
   OAuth access token for it and put it into `FYRR_SALESFORCE_ACCESS_TOKEN` in the writer's
   environment.
2. Copy `instance_url` from the OAuth response into `api_endpoint`.
3. Copy the [18-character
   IDs](https://developer.salesforce.com/docs/platform/object-reference/guide/field-types.html)
   of the records into `record_ids`.
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "sales-accounts"
type = "salesforce"
permissions = "fixed"
readers = ["grp:sales"]

[sources.settings]
api_endpoint = "https://example.my.salesforce.com"
access_token = { env = "FYRR_SALESFORCE_ACCESS_TOKEN" }

[sources.scope]
object_name = "Account"
record_ids = ["001000000000001AAA", "001000000000002AAA"]
fields = ["Name", "Industry", "AnnualRevenue"]
```

- **`record_ids`** holds 1 to 2,000 records of that object.
- **`fields`** holds 1 to 64 API names of fields with a text, a number or a yes/no value.
  Leave out `Id`. The first field is the title.

The connector does not renew the token: replace it before it expires.

## Documents

Each record is one document with the ID `salesforce:<object>:<record-id>`. The title is the
first field, such as `Name: Acme`, or the record's ID when the field is empty. Every other
field with a value gives a line.

| Field | Value |
| --- | --- |
| `source_type` | `salesforce-record` |
| `project` | The API name of the object |

**When the integration user loses access, its records are deleted.** Salesforce answers in
the same way for a record that is gone and for one that the user may not open. After two such
answers and a commit, the documents leave the index.

## Limits

One request reads all records, and its answer may have 16 MiB. Select fewer records or fields
if it is larger.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Each person needs an OAuth token that they
authorized themselves, in the same organization:

```toml
[[sources.settings.profiles]]
user_id = "005000000000001AAA"
access_token = { env = "FYRR_SALESFORCE_ALICE_TOKEN" }
```

1. `user_id` is the person's 18-character Salesforce user ID. The connector checks it.
2. Request the scopes for the API and for OpenID, for every token of the source, also for the
   main one. The connector asks `/services/oauth2/userinfo` whose token it is.
3. [Connect](access.md#connect-accounts-to-people)
   `usr:profile:sales-accounts:005000000000001AAA` to the person.

A client credentials token that runs as a service account proves nothing about a person. Do
not use one in a profile. Check for each person that the API applies the sharing rules and
field permissions you expect.
