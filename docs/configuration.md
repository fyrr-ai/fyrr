# Configuration

> **In short**
>
> - One TOML file, `fyrr.toml`, describes the whole deployment. Every writer and reader
>   uses the same one.
> - Start from the [complete example](#a-complete-example). Most deployments need nothing
>   beyond its tables.
> - This page covers secrets, `[storage]`, `[embedding]` and `[[sources]]`. The
>   [other tables](#where-each-setting-is-described) have their own pages.
> - Run `fyrr config check` after every change.

## A complete example

```toml
[namespace]
name = "acme"                                      # the name of your index

[storage]
uri = "s3://acme-fyrr/prod"                        # or file:///var/lib/fyrr on one host
region = "eu-central-1"

[embedding]                                        # any OpenAI-compatible service
endpoint = "https://embeddings.example.com/v1"
model = "BAAI/bge-m3"
dimensions = 1024
api_key = { env = "FYRR_EMBEDDING_API_KEY" }
reader_live = true                                 # searches may call the service too

[embedding.spend]                                  # millionths of a US dollar
limit_microusd = 50000000
max_call_microusd = 2000

[identity]                                         # who searches, over stdio
stdio_user = "ada@example.com"
stdio_readers = ["grp:engineering"]
hashing_key = { env = "FYRR_IDENTITY_KEY" }

[[sources]]                                        # what to index, and who may read it
id = "handbook"
type = "local-files"
permissions = "fixed"
readers = ["grp:engineering"]

[sources.scope]
paths = ["/srv/handbook"]
```

Check the file, then look at the settings in effect. The second command hides secrets:

```sh
fyrr config check
fyrr config show
```

[`config/fyrr.example.toml`](../config/fyrr.example.toml) shows more of the tables. It is an
example of the format and leaves out keys that a running deployment may need, such as
`[embedding.spend]`. For a real deployment, follow the
[minimal production setup](deployment.md#minimal-production-setup).

### Where each setting is described

| Table | What it sets | Page |
| --- | --- | --- |
| `[storage]`, `[embedding]`, `[[sources]]` | Where the index lives, who makes the vectors, what is indexed | This page |
| `[identity]` | Who calls, and what they may read | [Identity](identity.md) |
| `[namespace]` | Name, language, accents, attributes, vectors, ranking | [Namespace settings](tuning.md) |
| `[reader]`, `[writer]` | HTTP, cache, limits, schedules, maintenance | [Reader and writer settings](reader-writer.md), and for search depth and memory [Search performance and memory](performance.md) |

### Private notes

To let a person save text from an agent or a local file (needs v0.3.0), start with a
fresh [write API deployment](http-write.md). Use a dedicated namespace, no connector
sources and the default `[namespace.write_api]` settings. Keep the administration
listener and committer enabled. Add this table to every writer serving that storage.

```toml
[writer.serve.notes]
max_bytes = 16384
max_notes = 100
```

The table enables [writer MCP](http-api.md#private-notes) and reserves `namespace.name`.
Without it the endpoint is off. The defaults above allow 100 numbered slots per person,
each holding one UTF-8 text. Set `max_notes` from 1 to 65535 and `max_bytes`
from 1 to 16384. Clear higher slots before lowering the limit. Changing a limit never
deletes stored notes.

Issue each person a [key](identity.md#identityapi_keys) with `roles = ["read", "write"]`,
one unique `usr:` token in `readers` and access to `_api`. Publish the keys and restart
the services. Review [the risks](security.md#private-notes) before connecting an agent.

### How fyrr reads the file

- **Where it looks:** `fyrr.toml` in the working directory, `--config PATH`, or the path in
  `FYRR_CONFIG`.
- **Mistakes stop it.** An unknown key is an error. The message names the key, or the line
  and column if the file does not parse. It never shows a value.
- **Mistakes that would only show later are found by `config check`,** for example a missing
  `identity.hashing_key`, or a missing `identity.encryption_key` with a
  `permissions = "sync"` source. More about the [`config` commands](cli.md#fyrr-config).
- **Restart `fyrr writer serve` and `fyrr reader serve` after a change.** Each of them keeps
  the file it started with. The syncs that `writer serve` starts do read the new file. If
  the file names other rights than `writer serve` loaded, the service stops with
  [`configuration_changed`](cli.md#serve) instead of publishing the old ones.
- **A new or changed API key** also needs [`fyrr writer keys`](identity.md#publish-the-keys).
  This includes changes to [`expires_at` and `sources`](identity.md#identityapi_keys)
  (needs v0.3.0). Expiry itself needs no action.
- **Some settings are fixed when the namespace is created:** the embedding model and most of
  `[namespace]`. The namespace then keeps them, whatever a file says
  ([what is fixed](tuning.md#what-is-fixed)). `writer status` names the ones that differ.
- **For your editor**, `schemas/config.schema.json` is the JSON Schema of the file.

## HTTP audit log

**Needs v0.3.0.** To record which documents the HTTP reader returned, first
[agree on access and retention](security.md#search-privacy). Add these settings
to the existing `[reader.http]` table and restart each reader.

```toml
audit_log = "/var/log/fyrr/audit.jsonl"
audit_queries = false
```

Omit `audit_log` to leave auditing off. Create the private parent directory first,
or use `audit_log = "stdout"` with a dedicated collector. Only `audit_queries = true`
adds query text. It has no effect without a destination. Monitor
[dropped lines](operations.md#http-audit-log) from the first request.

## Secrets

The file never holds a secret. It names an environment variable instead:

```toml
secret_access_key = { env = "FYRR_S3_SECRET_ACCESS_KEY" }
```

- Names of variables use capital letters, digits and `_`, and do not start with a digit
  (`^[A-Z_][A-Z0-9_]*$`).
- fyrr refuses a secret that is written into the file. In the `settings` and `scope` of a
  source, this covers every field that the connector marks as secret, and every key that
  looks like one: `token`, `password`, `secret`, `api_key`, `credential` and similar, also
  inside lists.
- To keep a connector's credential encrypted in storage instead of the environment, use
  [`fyrr writer credential`](cli.md#store-a-credential).

### Durations and sizes

| Kind | How to write it | Examples |
| --- | --- | --- |
| Duration | A string: an integer with `ms`, `s`, `m`, `h` or `d` | `"500ms"`, `"30s"`, `"15m"`, `"1h"`, `"1d"` |
| Byte size | A string: an integer with `B`, `KiB`, `MiB`, `GiB` or `TiB`. Without a unit it means bytes | `"16MiB"`, `"4096"` |
| Integer | A number without quotes, where the key says so | `reader.mirror_max_bytes = 8589934592` |

Durations and byte sizes need the quotes, and no leading zero. Zero does not switch a job off:
an interval of `"0s"` is refused.

## `[storage]`

Writers and readers share nothing but this storage.

| Key | Default | Meaning |
| --- | --- | --- |
| `uri` | required | `s3://bucket[/prefix]` for S3 or a compatible service, or `file:///absolute/path` for a directory on this host ([local storage](#local-storage)). |
| `region` | `us-east-1` | Region of the bucket. |
| `endpoint` | absent | Address of an S3-compatible service. The variable `AWS_ENDPOINT_URL_S3` overrides it. Without both, fyrr uses `AWS_ENDPOINT_URL`, then `AWS_ENDPOINT`, then AWS S3. |
| `allow_http` | `false` | Allows an endpoint without TLS. For development only. |
| `virtual_hosted_style` | `false` | Puts the bucket into the host name instead of the path. |
| `kms_key_id` | absent | KMS key (ID, ARN or alias) that encrypts every object fyrr writes. Without it the bucket's default encryption applies. See [encryption at rest](security.md#encryption-at-rest). |
| `access_key_id`, `secret_access_key`, `session_token` | absent | Credentials as `{ env = "VAR" }`. Set the first two together. `session_token` needs both. |

**The prefix** may hold ASCII letters, digits, spaces and `!$&'()+,-.:;=@_`, but no empty,
`.` or `..` part. Any other prefix is refused. Slashes at its end are ignored, and it is
never percent-decoded.

**Only `uri` works with a `file://` directory.** `config check` refuses every other key, also
one that repeats its default.

**An S3-compatible service must honor conditional requests.** fyrr replaces the lease and the
serving head of a namespace only with a PUT under `If-None-Match: *` or `If-Match`. It checks
both when you create or copy a namespace. If the service does not honor one, the command
fails with `conditional_put_unsupported`, and you need another service. A namespace that
already exists is not checked. To delete a namespace, the service must also honor `If-Match`
[on DELETE](cli.md#namespace-deletion-failures).

### S3 credentials

fyrr takes the first of these that it finds:

1. The keys in the file, as above.
2. `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and optionally `AWS_SESSION_TOKEN`.
3. Web identity: `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN`.
4. The role of an ECS or EKS container.
5. The role of the EC2 instance.

**On a host outside EC2, set `AWS_EC2_METADATA_DISABLED=true`.** Without credentials, fyrr
then reports `storage_unavailable` at once instead of waiting for step 5. The other steps
still work. Leave it unset on EC2 when you use the role of the instance.

### Local storage

```toml
[storage]
uri = "file:///var/lib/fyrr"
```

Use a local directory when one host runs everything:

- **One user.** Writers and readers run as the same user, who owns the directory. It must be
  private, and no part of its path may be a symlink. fyrr creates a new one with mode 0700.
- **A real local file system** with extended attributes and `fsync`. NFS, SMB/CIFS, AFS, Ceph
  and 9p are detected and refused. FUSE, virtiofs, Lustre and other remote or synchronized
  file systems are not supported either.
- **An absolute path** without a host, a query, or empty, `.` or `..` parts. Percent-encode
  reserved characters: `file:///srv/my%20data`.
- **Back up the whole directory**, with its extended attributes. Never edit the files in
  it.
- **To move between a directory and S3**, copy the namespace with
  [`fyrr writer namespace copy`](cli.md#copy-a-namespace).
- **An empty directory can stay behind.** After a namespace was deleted completely, the
  [namespace list](http-api.md#listing-namespaces) can still show its name.

[Local storage mechanics](architecture.md#local-storage) explains atomic writes, extended
attributes and locking.

## `[embedding]`

fyrr calls an embeddings service that speaks the OpenAI protocol. The writer embeds
documents, and with `reader_live = true` the reader embeds queries.

**Choose the model before you create the namespace.** The model, `dimensions`,
`send_dimensions` and the `roles` are fixed for its life. Another model needs a
[new namespace](upgrades.md#switch-to-a-fresh-namespace).

Choose the [language and accent handling](tuning.md#the-analyzer-of-the-text) for
keyword search at the same time. Both `language` and `ascii_folding` in
`[namespace.analyzer]` are fixed at creation. The quickstart sets `ascii_folding = true`
so you can search without typing accents.

| Key | Default | Meaning |
| --- | --- | --- |
| `endpoint` | `""` | Base URL of the service, ending in `/v1`. Empty means [no service](#without-an-embeddings-service). |
| `model` | `BAAI/bge-m3` | 1–512 UTF-8 bytes. |
| `dimensions` | `1024` | 1–8192. Must match the model, and be a multiple of 8 for a new namespace. |
| `send_dimensions` | `false` | Sends `dimensions` in each request, for models that can shorten their vectors. |
| `roles.document.prefix`, `roles.query.prefix` | absent | Text before every document or query, at most 4096 UTF-8 bytes. Set both for a model that wants the same prefix everywhere. |
| `roles.document.input_type`, `roles.query.input_type` | absent | 1–128 UTF-8 bytes that are sent as `input_type`. |
| `api_key` | absent | `{ env = "VAR" }`. |
| `batch_size` | `32` | 1–2048 texts of documents in one request. |
| `timeout` | `30s` | Limit for one call with its retries. Must be greater than zero. |
| `reader_live` | `false` | Lets readers embed queries. See [vector search](#vector-search-needs-a-query-vector). |
| `spend` | absent | What fyrr may spend: `limit_microusd` and `max_call_microusd`. **Required with an `endpoint`**: without it a sync fails with `embedding_spend_limit_required`. See [the spending limit](#the-spending-limit). |
| `local_cache` | absent (`$XDG_CACHE_HOME/fyrr/writer-embeddings`, else `~/.cache/fyrr/writer-embeddings`) | Where the writer keeps the vectors of documents. See [the vector cache](#the-vector-cache). |

A reader can omit `[embedding]`. In a [keyword-only namespace](upgrades.md#namespace-formats)
(needs v0.3.0), search matches words and phrases. Try other words if the first search
misses a document. The reader reports no degraded lane and makes no embedding calls.

### Vector search needs a query vector

With `reader_live = true`, the reader sends the text of a query to the service, after it has
checked the caller. Without it:

- a normal search answers from the text index alone and says that it is degraded,
- a search that [demands vectors](http-search.md#retrieval) fails,
- a search that brings its own vector works.

### The spending limit

```toml
[embedding.spend]
limit_microusd = 50000000    # 50 US dollars
max_call_microusd = 2000     # what one request may cost at most
```

Both amounts are millionths of a US dollar, and `max_call_microusd` is at most
`limit_microusd`. **Every request counts as `max_call_microusd`, whatever it really costs**,
also one that only checks the model. This example therefore allows 25,000 requests. When the
limit is used up, a sync that needs the service fails with `embedding_spend_limit_exceeded`,
and a normal search answers from the text index alone.

**It is not a limit for your account.** It starts again with every process or run:

| Who calls | What shares one limit |
| --- | --- |
| A reader | The whole process |
| `fyrr writer sync` | One run of the command, split evenly across its sources |
| `fyrr writer serve`, for sources | One run of one source |
| `fyrr writer serve`, for the write API | All its requests together. Once it is used up, a write that needs vectors fails with `embedding_spend_limit_exceeded` until you raise it or restart the process |

**How many requests run at once.** A long text is sent in at most 4 requests at a time. So
your service sees up to 4 × `--jobs` requests at once from `writer sync` or `writer serve`,
and 4 more from the write API, for all its namespaces together. After a `429`, a `5xx` or a
lost connection, the rest of that text goes out one request at a time.

**Failed requests count too.** A request is tried at most 4 times, and every try counts, also
when it is unknown whether the service did the work. While the service is down, a long text
can therefore use up 16 tries (4 requests × 4) before it fails. The
[check of the model](#the-check-of-the-model) can use up 12 more (3 requests × 4).

### The vector cache

The writer keeps the vectors of documents in `local_cache`, so that you do not pay again for
an unchanged text. Vectors that arrived before a text failed are kept too.

- It holds up to 256 MiB for each source and namespace, and drops the oldest vectors when it
  is full. They are paid for again when they are next needed, and so are all of them on
  another host.
- The directory and the ones inside must be private to the writer's user (mode 0700).
  Otherwise embedding fails with `embedding_local_cache_configuration_invalid`.
- On a mount whose mode the writer cannot change, such as an `emptyDir` or a volume with
  `fsGroup`, point it at a subdirectory. The writer creates that with mode 0700.

The reader keeps the vectors of recent queries in memory, at most 16 MiB of them for each open
namespace, within its memory budget.

### The check of the model

- **The writer** looks for `model` in the catalog of the service (`GET embeddings/models`, on
  a `404` `GET models`). A catalog without the model fails the check. If both answer `404`,
  the writer embeds a short fixed text instead. It checks at every content sync, even when
  nothing changed, and before the first text that a client of the write API needs embedded.
- **The reader** makes no such check. It refuses an answer that names another model, has
  another number of vectors or dimensions, or holds a vector that is zero or not finite.
- **What the reader cannot notice:** a service that uses another model with the same
  `dimensions` and does not say so. Search results are then wrong. Keep the service on the
  model that the namespace was created with.

### Without an embeddings service

For **keyword search only** (needs v0.3.0), leave out `[embedding]` and vector
attributes when you create the namespace. Sync the source and commit as usual.
See [when to add a model](local-cache.md#when-to-add-a-model) for results with
exact words, missing accents, paraphrases and questions in another language.
To add a model later, [create a new namespace](upgrades.md#namespace-formats)
and sync again. Existing namespaces keep their vectors.

For **vectors you supply**, keep an explicit `[embedding]` table with the model
and dimensions and omit `endpoint`. Each connector section must carry a vector.
The [write API](http-write.md#rows) can also declare the profile on its first write.

## `[[sources]]`

One `[[sources]]` block for each source. This one reads a GitHub repository with the rights
that people have there:

```toml
[[sources]]
id = "github"
type = "github"
permissions = "sync"

[sources.intervals]
permissions = "15m"
members = "15m"

[sources.settings]                  # how to connect
app_id = 12345
installation_id = 67890
account_id = 24680
private_key = { env = "FYRR_GITHUB_APP_KEY" }

[[sources.scope.repositories]]      # what to read
id = 13579
branch = "main"
```

| Key | Default | Meaning |
| --- | --- | --- |
| `id` | required | Your name for the source: at most 63 lowercase letters, digits, `_` and `-`, first a letter or a digit. Do not change it after the first sync. `container`, `grp` and `usr` are reserved. |
| `type` | required | The connector, for example `github`, `notion` or `local-files`. See [all connectors](connectors/README.md#all-connectors). |
| `permissions` | `sync` | `sync` uses the rights of the source. `fixed` shows every document to everybody in `readers`. See [choose a mode](connectors/access.md#choose-a-mode). |
| `readers` | `[]` | The [reader tokens](identity.md#reader-tokens) that may read a `fixed` source, at least one. Refused with `sync`. |
| `intervals.content` | `15m` | How often to read new and changed documents. |
| `intervals.permissions` | absent | How often to read who may open what. Required with `sync`, refused with `fixed`. |
| `intervals.members` | absent | How often to read the people and groups of the source. Refused with `fixed`. **Set it for every `sync` source.** |
| `intervals.reconcile` | `1d` | How often to list all documents to find deletions and, from v0.3.0, [expired documents](#how-retention_days-works). |
| `row_error` | absent | The most rows that the source may have. A long document takes several. A sync that would exceed it fails with `source_row_limit`. |
| `retention_days` | absent | At least 1. Skip documents last changed more than this many days ago. [Removing unchanged documents](#how-retention_days-works) needs v0.3.0. |
| `pre_index` | absent | [Mask or skip document text](#mask-text-before-indexing-needs-v030) before indexing with `endpoint`, `version`, `timeout` and optional `api_key` (needs v0.3.0). |
| `settings` | `{}` | How to connect. The page of the connector lists the keys. |
| `scope` | `{}` | What to read. The page of the connector lists the keys. |

- **Without `intervals.members`, a `sync` source can look empty.** fyrr does not learn which
  people and groups exist there, so whoever is linked through a directory finds nothing.
  With a directory in the file, `config check` warns about it.
- **With `fixed`, fyrr never asks the source who may read.** `config check` reminds you that
  every reader on the list sees every document.
- **Every bundled connector supports both modes.** A connector of your own may support only
  one, and then it refuses the other.

### Mask text before indexing (needs v0.3.0)

To remove sensitive text before it reaches search or an embedding provider,
add this table to the source. Use a service you trust with the original text.
The service receives only section text. Titles, heading labels and other
metadata stay outside the request and remain unmasked.

```toml
[sources.pre_index]
endpoint = "https://mask.example.org/document"
version = "1"
timeout = "2s"
api_key = { env = "FYRR_MASK_KEY" }  # optional bearer token
```

The writer POSTs JSON such as `{"sections":["First paragraph","Second paragraph"]}`.
Reply with a 2xx status and either `{"sections":["First paragraph","[removed]"]}`
(one nonempty string per section in the same order) or `{"skip":true}` for the
whole document. Extra fields fail the request. The endpoint must use HTTPS
without credentials, query or fragment. Each JSON body may take up to 1 MiB.
The timeout is 1 ms to 30 s per document. Requests run one at a time per source.
Their time adds up within the [worker timeout](security.md#revocation).
Permissions and members bypass the service. After a worker timeout the
supervisor still runs any outstanding rights reads.

When a batch runs short of worker time, the writer saves completed decisions
and deletes without advancing the source cursor. On `pre_index_timeout`,
commit the saved work and run the sync again. The writer reuses those
decisions. A late batch or a request cut short by earlier work is deferred
for retry. Its previous version stays searchable. Increase `--timeout` if
the source takes too long to respond or there is too little time to save a page.

A service timeout counts as a failure if the request had its configured
timeout. The same applies if that timeout exceeds the entire time available
for the step and the request used almost all of it.

A skip (`pre_index_skipped`) or failure (`pre_index_failed`, including a redirect
or invalid response) removes any earlier version at commit. Other
documents continue. With this setting, the same removal applies to invalid
input, oversized output and text refused by the embedding service.
Check `fyrr writer status --sources` for quarantine counts.
The writer remembers the decision for that source revision, including failures.
After fixing the service, change `version` to retry. A full scan alone reuses
the same decisions. Removing the table allows unmasked text into the index
again. A full content sync can then restore skipped documents. Existing
masked rows stay masked until their source revision changes.

Enabling the table or changing its settings starts a full read at the next
content sync. Budget for downloading the source again, one call per document,
new embeddings and storage. After an interruption, a source with an incremental
cursor resumes at its last confirmed batch. Switching back to a previous
version starts a new pass, including after an interrupted removal of the step.
Change `version` when the service changes its rules.
Rotating the value of the environment variable alone does not trigger a scan.
A dry run makes no calls to the step and estimates embedding costs conservatively.

### How `retention_days` works

With `retention_days = 30`, fyrr skips documents last changed more than 30 days
ago. It checks `updated_at` when the connector sends a document.

**Removing unchanged documents needs v0.3.0.** At the next complete listing
(`intervals.reconcile`) and commit, expired documents disappear from search
even if the source still lists them. An incomplete listing removes nothing.
A document delivered since the listing began is safe from that listing.

- **Without `updated_at`, a document never expires.** Some connectors, such as
  `s3`, `smb` and `web`, give no date. `local-files` supplies one only with
  `settings.metadata = true`.
- **Raising or removing the limit does not restore documents by itself.**
  A document returns when the connector sends it again within the limit and
  the reader has access. A change in the source triggers a new delivery.
  Some connectors, such as `local-files`, also send missing documents on the
  next content scan. Others may skip unchanged documents even with `--full`.
  For connectors that send `revision_order`, such as Google Drive, the
  document needs a newer revision. A commit skips the same or a lower order.
  To read the whole source again, [purge it](blocked-sources.md#retiring-and-purging-sources)
  and add it under a new `id`.

### Change or remove a source

| You want to | Do this |
| --- | --- |
| Change the `readers` of a `fixed` source | Edit the list, restart a running `fyrr writer serve`, then run `fyrr writer commit` |
| Change `scope` or `settings` | Edit them, then sync and commit. With a smaller scope, the other documents leave the index at the latest after the next complete listing (`intervals.reconcile`) |
| Change `retention_days` | Edit it on all writers and restart any running `fyrr writer serve`. A shorter limit removes [expired documents](#how-retention_days-works) at the next complete listing and commit (needs v0.3.0). A longer limit does not restore them by itself |
| Change `permissions` | [Purge the source](blocked-sources.md#retiring-and-purging-sources), then add it under a new `id` |
| Stop serving the source | [Retire or purge it](blocked-sources.md#retiring-and-purging-sources), then delete its `[[sources]]` block |

**Do not just delete the `[[sources]]` block of a source that people must no longer
read.** Its documents stay in the index. With `fixed`, the last published `readers` go on
reading them ([why](blocked-sources.md#why-deleting-the-block-is-not-enough)).
