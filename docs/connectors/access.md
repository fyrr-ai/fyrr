# Who can read synced documents

> **In short**
>
> - `permissions = "fixed"`: everybody you list in `readers` reads every
>   document of the source.
> - `permissions = "sync"`: each person reads only what they can open at the
>   source. They see nothing until you
>   [connect their account](#connect-accounts-to-people).
> - When fyrr cannot read the rights of a source, the last published rights stay
>   in force.

## Choose a mode

Every source in `fyrr.toml` uses one of two modes:

| | `fixed` | `sync` |
| --- | --- | --- |
| Who reads a document | Everybody in `readers` | The people who can open it at the source |
| Somebody loses access at the source | They keep reading it in fyrr until you remove them from `readers` and commit | They lose it in fyrr once the writer has read the change and committed it |
| What you set up | A list of readers | Rights from the source, and whose account is whose |
| Choose it when | Everybody on the list may see everything you index | People may see different documents |

Choose before the first sync. A source keeps its mode: to change it,
[purge the source](../blocked-sources.md#retiring-and-purging-sources) and add it
again under a new `id`.

## Fixed readers

```toml
permissions = "fixed"
readers = ["grp:engineering", "usr:ada@example.com"]
```

fyrr indexes everything the connector's own account can read and shows all of it
to everybody on the list. It never asks the source who else may open a document.

- Give the connector an account that can open only what the whole list may see.
- Use one source for each audience.
- To add or remove a reader, edit `readers`, restart a running
  `fyrr writer serve`, then run `fyrr writer commit`. No sync is needed, and the
  change covers every document of the source.
- **Do not forget the restart.** A running service reads the file only when it starts, and
  [stops](../cli.md#serve) when the file names other readers.
- **To stop serving the source, [retire or purge
  it](../blocked-sources.md#retiring-and-purging-sources).** Deleting its block from the
  file is not enough: the last published `readers` go on reading what is indexed.

`usr:` and `grp:` names are [reader tokens](../identity.md#reader-tokens).

**Use the group name that your directory gives.** A Keycloak group is
`grp:keycloak:<group ID>`, and a SCIM group is `grp:scim:<id>`. A name of your own,
such as `grp:engineering`, works only for stdio, for API keys and in a
[directory snapshot](../identity.md#build-a-directory-snapshot). Nothing warns you
about a name that nobody holds: nobody finds the documents.

## Synchronized rights

### Set it up

1. Create an encryption key, unless `identity.encryption_key` is already set. Keep it in
   the writer's environment. fyrr encrypts the users and groups it reads from sources with
   it:

   ```sh
   export FYRR_ENCRYPTION_KEY="$(openssl rand -hex 32)"
   ```

2. Set the mode and both intervals, and leave `readers` out:

   ```toml
   [identity]
   encryption_key = { env = "FYRR_ENCRYPTION_KEY" }

   [[sources]]
   id = "asana-ops"
   type = "asana"
   permissions = "sync"

   [sources.intervals]
   permissions = "15m"   # how often to read who may open what
   members = "15m"       # how often to read which accounts exist
   ```

   Without `members`, fyrr never learns which accounts exist, and nobody who
   signs in through a directory finds anything in this source. `fyrr config check`
   warns about it.

3. Follow the connector's own page. Where the rights come from differs, as the
   next section shows.
4. [Connect accounts to people](#connect-accounts-to-people).
5. Run `fyrr writer sync && fyrr writer commit`, or keep `fyrr writer serve`
   running.

### Where the rights come from

| Way | What the connector does | Used by |
| --- | --- | --- |
| **Imported lists** | Reads who may open each document from the source's own lists of people and groups | Google Drive, Slack, Jira Cloud, GitHub, GitLab, Outline, Zulip |
| **Listed accounts** | Checks the accounts you list, using its own account | Confluence Cloud, Discord, local files |
| **Reader profiles** | Reads the source again as each person, with a credential of theirs | Most other connectors |
| **Public pages** | Reads the source without a credential, as an anonymous visitor | Web, RSS and Atom, MediaWiki, Discourse, Zendesk Help Center |

The [connector table](README.md#all-connectors) names the way for each connector.

### Reader profiles

Many services have no API that says who may open a document. For these, each
person gives the connector a credential of their own, and the connector reads the
source once more as that person. A person gets a document only when they see the
same version of it as the connector's main account.

Add one `profiles` table for each person, at most 64 for a source:

```toml
[[sources.settings.profiles]]
user_id = "alice"
token = { env = "FYRR_ASANA_ALICE" }
```

- `user_id` is a name you choose. Keep it stable: it becomes part of the person's
  account name in fyrr, `usr:profile:asana-ops:alice`.
- Give every person their own environment variable and their own credential. A run
  fails when two accounts share one credential.
- **Check whose credential it is.** fyrr tests what a credential can open, not whom
  it belongs to. With the token of a service account in her profile, Alice reads
  everything that the service account can.
- After you add, change or remove a profile, restart a running
  `fyrr writer serve`, then sync and commit.
- Two connectors differ: [Notion](notion.md) allows more than 64 profiles, and
  [Intercom](intercom.md#synchronized-access) needs only the `user_id`, without a credential.

### Microsoft accounts

OneDrive, SharePoint, OneNote, Outlook, Outlook Calendar and Teams use reader profiles
too, and here fyrr also checks whose token it is:

1. The person signs in with a work or school account and gives you a *delegated* token
   for Microsoft Graph. It needs the permissions that the connector's page names, and
   the right to read their own profile (`User.Read`).
2. Ask Graph for their ID with that token: `GET /v1.0/me?$select=id,accountEnabled`.
   Put the `id` into `user_id`, in lowercase:

   ```toml
   [[sources.settings.profiles]]
   user_id = "44444444-4444-4444-8444-444444444444"
   access_token = { env = "FYRR_GRAPH_ALICE" }
   ```

3. [Connect](#connect-accounts-to-people)
   `usr:graph:graph.microsoft.com:44444444-4444-4444-8444-444444444444` to the person.
   The account has the same name for all six connectors.

A person reads nothing while Graph returns another ID or a disabled account. Personal
Microsoft accounts have no such ID: use `fixed` for them.

### Connect accounts to people

A synchronized source knows people by their account at the source, such as
`usr:profile:asana-ops:alice` or `usr:github.com:12345`. Each connector page shows
the form.

Google Drive, Slack and Jira Cloud can connect accounts by verified company e-mail.
[Self-managed GitLab](gitlab.md#match-by-company-e-mail-needs-v030) can do this
too after you check e-mail confirmation and set `settings.corporate_domains`
(needs v0.3.0).

| How the person reaches fyrr | What to do |
| --- | --- |
| Over stdio, one person per process | Use the person's verified company e-mail as [`stdio_user`](../identity.md#one-person-over-stdio) for automatic matching. Otherwise add the account to `identity.stdio_readers` |
| With an API key | Add the account to the `readers` of the [key](../identity.md#identityapi_keys) |
| By signing in (OIDC) | Accounts without an automatic match need a link in a [directory snapshot](../identity.md#build-a-directory-snapshot) |

Keycloak and SCIM provide no such links. Behind one of them, use `fixed` for the
sources that need a link.

**A source of [public pages](#where-the-rights-come-from) has one account for everybody,**
and a directory snapshot can link it to one person only. For people who sign in, use `fixed`
and list a group that all of them have. `config check` warns about such a source when the
file has `[identity.oidc]`.

After a change of the configuration, restart a running `fyrr writer serve`, then run
`fyrr writer commit`. After you replace a directory snapshot, run
`fyrr writer sync --directory`.

### What readers see when something changes

**When a document changes,** the connector decides what readers see:

| What happens | Google Drive, Slack, Jira Cloud, GitHub | Every other connector |
| --- | --- | --- |
| A document is new | Nobody reads it until a permissions run confirms who may | The same |
| A document has changed | Its readers get the new version with the next commit | Nobody reads it until a permissions run confirms who may read the new version |
| A document goes into [quarantine](../architecture.md#terms) | Its readers keep the last good version. A Jira issue whose comment restrictions changed or a [Slack conversation](slack.md#documents) missing a published message leaves the index | A [Teams thread](teams.md#documents) leaves the index at the next commit. For other connectors, the next permissions run blocks access until the document is repaired and confirmed again |

`fyrr writer sync` reads both, and the `fyrr writer commit` after it publishes both, one
after the other.

**When rights or accounts change,** all connectors do the same:

| What happens | Result |
| --- | --- |
| A person loses access at the source | Rights to a document end with the next permissions run, and a group membership with the next members run, each after the commit that follows. A members run does not end a reader that you list in `stdio_readers` or on an API key: remove it there yourself |
| One person's credential is missing, has expired or fails in both [passes](#what-a-run-costs) | That person reads nothing from this source until a later run succeeds. Nobody else is affected |
| The list of profiles or accounts is empty | Nobody reads anything from this source |
| The connector's main account fails, or the two passes find different people | The run fails, nothing is published, and **the last published rights stay in force** |

The last row matters most. fyrr does not end rights because they are old, so a
connector that stays broken keeps showing documents to people who have lost them
at the source. [Alert on old permission reads](../operations.md#alert-on-source-reads).
To stop serving a source for good, run `fyrr writer source retire SOURCE`.

On S3 and Nextcloud (needs v0.3.0), a locked file or an incomplete listing stops the
permissions run. If a folder exceeds the Nextcloud XML limit in one person's account,
only that person loses access. The same limit in the main account stops the run.

A change at the source reaches readers in three steps: the next permissions or members run,
the commit after it, and the reader's next version check. The
[security model](../security.md#revocation) gives the bounds.

### What a run costs

With reader profiles, a permissions run reads the source in two complete passes and grants
only what both found. Each pass reads the source once as the main account and once as every
person. A members run does the same again.

With five profiles, a permissions run and a members run together read the source
24 times: 2 runs × 2 passes × 6 accounts. For a large source or a strict API
quota, choose longer intervals or a smaller scope.

On S3, Nextcloud, Google Cloud Storage, Azure Blob Storage, SMB, Box, Dropbox,
OneDrive and SharePoint libraries, content sync skips unchanged indexed files
(needs v0.3.0). If a run stops, the next run lists the source again and skips files
the writer has already recorded. Use `--full`
to read them again if the service changed the bytes without changing the listed version.

Permissions and members runs still download each current indexed file as each
reader in both passes to check that the reader gets the indexed bytes. With five profiles,
the two runs together list the source 24 times and download a file that all
five can read 20 times.

The daily `reconcile` run checks the listing twice. S3 and Nextcloud read unchanged
indexed files once to find those that no longer contain text. Google Cloud Storage,
Azure Blob Storage, SMB, Box, Dropbox, OneDrive and SharePoint libraries use
the writer's revisions to skip unchanged files.

On Google Cloud Storage, Azure Blob Storage, SMB, Box and Dropbox, when a personal
download fails, the main account checks the file once per pass. If it also fails,
the run stops and published rights stay in place. A failure confined to one profile
in both passes excludes only that reader. For trees in [SMB](smb.md#read-a-tree-needs-v030),
[Box](box.md#scope) and [Dropbox](dropbox.md#scope), an access denial for one profile
excludes that reader only from the denied file or subfolder. The main account does
not repeat that read.

On [OneDrive](onedrive.md#read-a-tree-needs-v030) and
[SharePoint](sharepoint.md#add-a-library-folder) (needs v0.3.0), if a reader's
download fails for a single file, the main account checks that file once per
pass, even in a tree.
If the main account can read it, other readers who confirm the indexed version
in both passes keep access. If the file is unavailable or changes during that
check, nobody gets access to it until a later run confirms it in both passes.
The run continues with the other files. A profile that cannot list a subfolder
can still read files in other folders.

For Google Cloud Storage, Azure Blob Storage, Box, Dropbox, OneDrive and SharePoint,
each scan may make 10,000 requests, including listing pages, redirects and retries.
Hitting this limit stops a permissions or members run. A normal content sync can
resume on the next run.
A `--full` run downloads every file again, so it must fit in one pass. With pages
of 1,000 files and one request per download, that leaves room for 9,990 downloads.
Use smaller folders or prefixes for larger sources that need full reads or
synchronized permissions.

## How each connector does it

Google Drive, Slack, Jira Cloud and GitHub describe their rules under
**Permissions**. Every other page has a section **Synchronized access** with the
credential each person needs and anything that differs from this page.
