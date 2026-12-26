# Intercom connector

> **In short**
>
> - **Reads** the public articles of one Help Center collection, in their default language.
> - **Leaves out** restricted and internal articles, conversations, contacts and translations.
> - **Needs** an access token that can read the Help Center.
> - **Rights with `sync`** come from [a list of people](#synchronized-access) you keep. All of them see the
>   same public articles.
> - **Tested** only against an imitation of the service, so start with test data
>   ([what this means](README.md#all-connectors)).

## Setup

1. Check that signed-out visitors can open the articles. The connector cannot see a
   sign-in rule for the whole Help Center.
2. Get an [access
   token](https://developers.intercom.com/docs/build-an-integration/learn-more/authentication/)
   that can read Help Center collections and articles. Put it into `FYRR_INTERCOM_TOKEN`
   in the writer's environment.
3. Find the workspace ID and the collection ID in the [collection
   response](https://developers.intercom.com/docs/references/rest-api/api.intercom.io/help-center/retrievecollection).
4. Add the source, then [try it and publish it](README.md#add-a-source).

```toml
[[sources]]
id = "intercom-help"
type = "intercom"
permissions = "fixed"
readers = ["grp:team"]

[sources.settings]
api_token = { env = "FYRR_INTERCOM_TOKEN" }
api_endpoint = "https://api.intercom.io"

[sources.scope]
workspace_id = "fyrr"
collection_id = 42
```

For a workspace in the EU or in Australia, set `api_endpoint` to
`https://api.eu.intercom.io` or `https://api.au.intercom.io`.

## Documents

Each article is one document with the ID `intercom:<workspace_id>:article:<id>`. It holds
the title, the description and the text, and links to the Help Center.

| Field | Value |
| --- | --- |
| `source_type` | `intercom-article` |
| `project` | The collection ID |
| `updated_at` | When the article last changed, if supplied |

An article is indexed when it is in the collection, published, open to everyone, and has
no changes waiting to be published. A restriction on the collection leaves it out too.
Help centers that set their audience for each language separately do not work with this
connector.

With v0.3.0, an article without a title appears as `Article`. An article without a URL
goes into quarantine and the scan continues. If Intercom returns translations, the
default language must also confirm publication and an empty audience list.

## Limits

The connector lists every article of the workspace, 50 in one request, to find the ones in
the collection. The workspace can have up to 100,000 articles. At least one page must
give the total article count so the connector can detect an incomplete listing.

## Synchronized access

First [set up `sync`](access.md#set-it-up). Intercom cannot say who a visitor is, so the
profiles here have no credential. You decide who is on the list, and fyrr checks only that
an article is still public:

```toml
[[sources.settings.profiles]]
user_id = "alice"
```

[Connect](access.md#connect-accounts-to-people) `usr:profile:intercom-help:alice` to
Alice. The difference from `fixed` is how fast an article disappears when somebody
restricts it: with `sync`, the next permissions run hides it.
