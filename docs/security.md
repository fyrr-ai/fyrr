# Security model

> **In short**
>
> - fyrr checks every search against the rights it published last. What lies beneath it, you
>   protect yourself: the bucket, the reader's disk, the connectors and the services that
>   get your text. See [trust boundaries](#trust-boundaries).
> - Access that ends at a source ends in fyrr after the next read of that source, the next
>   commit and the next check of the reader. [Revocation](#revocation) says how long that
>   takes, and how to end access at once.
> - To report a vulnerability, see [SECURITY.md](../SECURITY.md).

| You want to know | Read |
| --- | --- |
| What you must protect yourself | [Trust boundaries](#trust-boundaries) |
| Where text goes and how to keep it local | [Outbound connections, proxies and offline setup](network.md) |
| Who may read a document | [Who may read what](#who-may-read-what) |
| How fast a removed right stops working | [Revocation](#revocation) |
| What an API key can do, and when a removed one stops | [API keys](#api-keys) |
| What a caller can find out about documents they may not read | [What a caller can infer](#what-a-caller-can-infer) |
| How storage is encrypted | [Encryption at rest](#encryption-at-rest) |
| Where secrets are kept | [Secrets and stored credentials](#secrets-and-stored-credentials) |
| What a connector can reach | [Worker isolation](#worker-isolation) |

## Trust boundaries

| What | The risk | What you do |
| --- | --- | --- |
| The bucket | It holds the text, metadata and vectors in readable form. **Whoever can read the bucket can read every document**, also [with DuckDB](duckdb.md), which checks no rights | Give access to writers and readers only, and [encrypt the storage](#encryption-at-rest) |
| The reader's disk | The [mirror](reader-writer.md#the-local-mirror) holds copies of the same files | Protect the host like the bucket |
| A reader over stdio | It runs with the user's own bucket credentials | Use [HTTP](http-users.md) for people who may not see everything |
| Connectors | They are Python packages that run as the writer's user. [Isolation](#worker-isolation) guards against faults, not against malice | Install only code that you would run as that user |
| The embeddings service | The writer sends it the text of documents. With `embedding.reader_live = true`, readers send it queries | Choose it like any company that processes your documents |
| The reranker (`[namespace.rerank]`) | It gets the query, and the text of candidates that the caller may read | The same |
| Names of people and groups | The published files hold them only as keyed hashes (HMAC-SHA256 with `identity.hashing_key`). This hides who they are. It does not protect the text of documents | Keep the key secret |

## Private notes

A document can contain instructions that trick an agent into saving, replacing or
deleting a note. Keep the reader read-only. Enable [private notes](configuration.md#private-notes)
only on a separate writer address and require confirmation for each change. Expose
only its MCP route to agents. Use an isolated storage root so another writer cannot
accept general writes to this namespace. Revoke write keys before disabling notes.

Each `usr:` token must identify one person. Every credential granted that token can
read the same notes. Never share or reassign it. The writer derives ownership from
the key configuration. Treat the client label as self-reported. Deletion removes the
note from the current publication. Retained versions can still contain it.

Keep personal notes outside the [project memory runner](../examples/software-factory/memory_admin/README.md),
its key scope and its removal inventory. A project operator can audit removals
without gaining access to finding text. Inspection and export still require
the original audience, current assignment and access to every source.
Keep the ledger and review receipts private to the runner. Return removal
counts only to authorized operators.

## Who may read what

**Who is asking:**

| The request comes | The caller is |
| --- | --- |
| Over stdio | The person in `identity.stdio_user`. One process serves one person |
| Over HTTP, signed in | The person whom the published identity binds to the issuer and `sub` of the [verified token](http-users.md#tokens) |
| Over HTTP, with an API key | The key itself, with the readers that you declared for it |
| Over HTTP, without either | Refused with `401`. Only with [`public_read`](reader-writer.md#public-queries) can everybody who reaches the reader search its configured namespace, which must be open |

**What they may read.** Each caller holds [reader tokens](identity.md#reader-tokens), and each
document lists the tokens that may read it. The reader filters by them
[before it scores anything](architecture.md#authorization).

- **Unknown means no.** An unknown person, a kind of holder that fyrr does not support, and
  sharing at the source in public or by link grant nobody anything.
- **Parts with their own audience**, such as an internal comment, are stored as separate
  records with their own readers.
- **More than `identity.max_tokens_per_user` tokens** (5000 by default): this caller is
  refused with `authorization_unavailable`. Others are unaffected.

**Where the rights come from.** Every source has one of two modes.
[Who can read synced documents](connectors/access.md) explains both.

- **`permissions = "fixed"`**: everybody in `readers` reads every document. fyrr never asks
  the source, so the risk of sharing too much is yours.
- **`permissions = "sync"`**: fyrr copies the rights of the source, with its people and
  groups. It resolves groups inside groups.

**Whose account is whose.** A [directory](identity.md#identitydirectory) names the people.
An explicit link in a directory snapshot takes precedence over e-mail matching.

- Google Drive, Slack and Jira Cloud can match a verified company e-mail address.
  Slack and Jira Cloud check it against the source's `corporate_domains`, which
  default to `verified_domains`.
- [Self-managed GitLab](connectors/gitlab.md#match-by-company-e-mail-needs-v030)
  can match a confirmed primary address in a domain you list in
  `settings.corporate_domains` (empty by default, needs v0.3.0). Require **Hard**
  e-mail confirmation and verify existing accounts before enabling this.

A personal or unverified address links nobody. A person who is inactive in the directory is
refused over stdio and after signing in. An API key that they hold works until you
[revoke it](http-users.md#revoke-a-key).

## Masking document text (needs v0.3.0)

A [pre-index service](configuration.md#mask-text-before-indexing-needs-v030)
receives the original text of every section over HTTPS. Trust it with all
sections, including restricted ones. It must keep each section in place.
fyrr keeps the connector's readers and grants, discards supplied vectors and
splits, embeds and stores only the returned text. This does not cover files,
metadata such as titles and heading labels, or writes through the HTTP API.

**[Upgrade all writers together](upgrades.md#go-back-to-an-older-release)
before enabling masking.** An older committer can silently leave the original
text searchable when a new writer submits a masked copy of the same revision.
Configure every writer alike.

Enabling the step or changing its version costs a full source read and may
repeat embedding charges. Until publication, readers can still see the
previous text. A failure or refusal removes that document at commit, even if
the connector supplies invalid text or the embedding service rejects the
replacement. Reindexing cannot erase earlier publications, mirrors, backups
or copies sent to a provider. Start with a new namespace if the original
text must never enter storage.

## Revocation

A right that ends at the source passes three steps before readers know:

| Step | What happens | How long it takes |
| --- | --- | --- |
| 1. Read | The next permissions or members read of the source, or the next read of the directory, finds the change | Up to its interval. **There is no upper limit** while the source, the connector or the writer is down |
| 2. Publish | The next commit publishes it | Up to `writer.commit.coalescing_timer` with `fyrr writer serve`, and the time of the commit |
| 3. Notice | Each running reader sees it at its next version check | Up to `reader.version_check_interval`, at most 30 s. At the latest two intervals after the publication, 60 s by default |

Pre-index calls add up during a content read and can delay later batches,
deletes and rights reads in the same worker. Deletes, unchanged revisions
under the same rules, permissions and members never call the service.
The writer limits every request to leave time to save completed decisions.
[Deferred documents](configuration.md#mask-text-before-indexing-needs-v030)
keep their previous visibility until processed and committed. The worker
timeout still ends the entire read, including any outstanding request.
The supervisor runs unread rights separately after a worker timeout.

A change that you make in fyrr yourself, such as a retired source or a removed key, starts at
step 2.

To [hide one document](cli.md#hide-one-document) from everyone (needs v0.3.0),
upgrade all readers and writers first. Version 0.2.1 refuses the whole namespace under
policy 7.0. The command publishes the rule without waiting for a sync or commit.
It applies at the next check, at most 60 seconds after publication. Readers
exclude the document before ranking and treat it as missing in fetch, counts
and filter lists. The rule leaves the data in storage.

While a rule is active, the writer publishes ranges of matching row IDs with
each dataset version. A policy can hold up to 65,536 ranges covering at most
64 million rows in total. Above either limit the writer omits the ranges.
If they are missing or belong to another version, readers check the document
keys instead. This can take extra reads.

**fyrr never ends a right because it is old.** The rights published last stay in force until
newer ones replace them. A failed or partial read publishes nothing. So watch the reads:
`fyrr writer status` shows the age of the last permissions and members read of each source
(`source_reads`, null when none ever completed). Set up the
[alerts on source reads](operations.md#alert-on-source-reads), and one for a writer that is
down.

### End access at once

| Whose access must end | What to do |
| --- | --- |
| Everybody's, to one source | `fyrr writer source retire SOURCE_ID`. This is [final](blocked-sources.md#retiring-and-purging-sources). Deleting the source from the file does not end access |
| One reader of a `fixed` source | Remove them from `readers` on every host that commits. Restart every running `fyrr writer serve`, then run `fyrr writer commit` |
| One person, to a `sync` source | Take away their access at the source, then run `fyrr writer sync SOURCE_ID && fyrr writer commit`. If the sync fails, they keep the access |
| One reader of a document from the write API | [Patch its `readers`](guides/permissions.md#3-grant-and-revoke) |
| One person in a directory | Disable them there, then `fyrr writer sync --directory`. SCIM publishes the change when your provider pushes it. **Also revoke every API key they hold** |
| An API key | Follow the steps under [Revoke a key](http-users.md#revoke-a-key) |
| A person who runs their own reader over stdio | Take away their access to the bucket. fyrr cannot stop them, because they can read the bucket directly |

**Always restart the writer after you edit the file,** before you run `fyrr writer commit`. A
running `fyrr writer serve` reads the file only when it starts. It stops when its file names
[other rights](cli.md#serve), but it cannot see that you edited the file of another host.

Then let every reader check at once: send it `SIGHUP`, or call
[`POST /admin/refresh`](http-users.md#http-boundary).

**Example.** You disable somebody in Keycloak and do nothing else. With the defaults, fyrr
reads Keycloak again within 15 minutes and publishes the change. All running readers know it
at most 60 seconds later. While Keycloak cannot be read, the person keeps the access.

### What a reader guarantees

- **Rights are checked against the last version check**, not against storage at every request.
  A published revocation, change of membership, retired source or deleted namespace reaches a
  running reader with its next check.
- **While a reader prepares a new version**, its checks pause. Once the version it knows is two
  intervals old, a request reads the current one itself.
- **The previous version of the documents** can still be served for a while, but only with the
  current rights, and only within [`writer.purge_window`](operations.md#reader-refresh).
- **`consistency: "strong"`** in an HTTP JSON request starts a check and waits for it. The
  answer includes every revocation that was published before the request arrived. If the check
  fails, the answer is `503 storage_unavailable`.
- **A namespace that nobody uses** stops its checks after one interval. This concerns
  namespaces that a request opened by its path. The next request reads the current version
  first, so a revocation from the quiet time applies to it.
- **A restore brings no revoked right back** in a namespace of sources, because such a
  namespace is never restored. In a namespace of the write API, a restore brings back the
  readers that its documents had then.

### Source polling

Rights are read at intervals, so a change during a read can be missed until the next one:

- **During a sync**, connectors reuse the people and rights they have already read. A right
  that ends during the run can still be published. The next successful run corrects it.
- **During a Keycloak read**, the same holds: a change can reach a person only with the next
  read. The writer can go on publishing documents with the previous directory. It finishes the
  group of writes in progress, then publishes the new directory before it starts another.
- **New group members do not wait for permissions.** When the permissions of a source cannot be
  read, new members of its groups are still published. They read what the group could read by
  the last published rights, also documents that the group has lost since.

So the intervals alone do not give you a guaranteed time.

## API keys

- **What a key may do** is only what you declare for it: its [roles](identity.md#roles), its
  `readers` and its `namespace_prefix`. Optional [source limits and expiry](identity.md#identityapi_keys)
  (needs v0.3.0) apply to the published key. A directory adds nothing. A route whose role the key
  lacks answers `403 forbidden`.
- **Storage never holds the secret**, only a keyed hash of it and of the key's name. Somebody
  who reads the bucket learns how many keys exist, and nothing that lets them use one.
- **A key is as strong as its secret.** Whoever holds it reads what its `readers` allow. Give
  each role its own key, and serve HTTP only behind TLS.
- **Changes by filter need `admin` besides `write`.** `delete_where` and `patch_where` of the
  [write API](http-write.md#changes-by-filter) reach every document that the filter matches,
  whoever may read it. With `write` alone, a key could also learn values of attributes: a
  filter that matches over 10,000 documents is refused.

**How soon a removed key stops,** after `fyrr writer keys`:

| Where | When |
| --- | --- |
| Reader | At the latest two version checks later. At once after `SIGHUP`, `POST /admin/refresh`, or a request with `consistency: "strong"` from any key that the reader knows |
| Routes of the writer | From the next request on. The writer checks each request against a read that started after it arrived |

**When the published keys cannot be read,** nobody gets in with a key:

- **The reader** answers `503` while it has no copy, or one older than two intervals. If two
  reads at the same time disagree, it drops both and reads once more. Until a read succeeds, it
  refuses every key, also those that did not change. A failed `strong` read answers
  `503 storage_unavailable` and keeps a copy that is still young enough.
- **The writer** answers `503 unavailable`. Keys written in the format of an older major
  version give `409 namespace_layout_old`.

**Unknown keys on the writer (needs v0.3.0).** A bearer that does not look like a key
or is too long gets `401` without a storage request. A key missing from the last successful
read may be new. The writer waits for the next read of `api-keys.json` before deciding.
All unknown keys together can start at most one read per second per writer process.

A known key can start a read immediately, even while unknown keys wait. The writer runs
one read at a time. Requests that arrive during a read share the next one. The first
request with a newly published key can take up to one extra second.

Up to 32 requests with unknown keys can wait across the write and administration routes.
An extra request gets `503 busy` with `Retry-After: 1`. Wait a second and try again.

The writer's [administration listener](reader-writer.md#the-administration-listener) needs TLS
in front of it (`tls_terminated`) when it is not on loopback.

## What a caller can infer

No answer ever holds the text or the ID of a document that the caller may not read. Four
effects can still hint that such documents exist.

### Score statistics

fyrr scores words with BM25. The statistics behind it count **every** indexed record: how many
there are, how long they are on average, and how many contain each word of the query. The
filter by rights applies after that.

- **What this reveals:** the [`lexical_score`](http-search.md#returned-fields) of a visible hit
  can move when other records change. From that, a caller can find out that some record holds a
  word.
- **New documents count too**, before the index holds them. Which ones depends on the query:
  - Over one string attribute (the text, or the one that `query_attributes` names), all of them
    count, readable or not.
  - Over several attributes or a list of strings, only those count that the caller may read and
    that match the `filter`, even if a `contains` or `phrase` condition then leaves them out.
    The counts of the index still apply to their scores.

### Similar words

With [`query_fuzziness`](http-search.md#matching-tokens), fyrr also searches for words that are
near a word of the query, at most 50 for each. It takes them from the index of the whole
namespace. If there are more than 50, a word that only unreadable documents hold can take the
place of another one. So a hit that is missing can show that a word occurs somewhere.

### The time of a request

The rights and a `filter` are each looked up over all records and then combined. A test of
text (a prefix, a substring or a regular expression) takes longer the more records match
it, readable or not.

### Queries of others

Readers share a cache of query vectors. A caller who sets a `deadline_ms` shorter than the
embeddings service needs can see whether vector search took part. If it did, somebody searched
for the same text before.

## Encryption at rest

**Without `storage.kms_key_id`**, fyrr sends no encryption header, and the default
encryption of the bucket applies. **With it**, every object that fyrr writes to S3 asks
for encryption under that KMS key (`aws:kms`): the data files, the manifests and fyrr's
own control objects. One key serves every namespace under `storage.uri`. A `file://`
directory takes no key.

| Who | Permissions on the key |
| --- | --- |
| Writers | `kms:GenerateDataKey` and `kms:Decrypt` |
| Readers | `kms:Decrypt` |

- **A key that is disabled, scheduled for deletion or deleted makes its objects unreadable.**
  Readers and writers fail with `storage_unavailable` until the key is enabled again. A deleted
  key cannot be restored, and its objects are lost. Restore from a
  [backup](backup.md#backup-and-copy) under another key.
- **A new `kms_key_id` encrypts nothing again.** Older objects keep the key, or the bucket
  default, that they were written with. Keep every earlier key enabled as long as an object
  written under it exists.
- **Rotating the material of one key** in AWS is safe. The key keeps its earlier material.
- **A key in another account** needs its full ARN. An ID or alias is looked up in the caller's
  account.
- **Do not set encryption in the environment as well.** The S3 client also reads variables such
  as `AWS_SERVER_SIDE_ENCRYPTION` and `AWS_SSE_KMS_KEY_ID`. Use `storage.kms_key_id`, and never
  two different keys.

## Secrets and stored credentials

- **The configuration holds no secrets**, only `{ env = "VAR" }`
  [references](configuration.md#secrets). fyrr refuses a secret in the file without repeating
  it, and `fyrr config show` hides secret fields.
- **Diagnostics stay private.** Errors, ordinary logs, metrics, cursors, telemetry and status never carry the
  text or title of a document, a person, an e-mail address, a query or a secret.
- **Encrypted in storage**, with AES-256-GCM under `identity.encryption_key`: directory
  snapshots, membership lists, the SCIM state and stored credentials. Published documents are
  not encrypted by fyrr.
- **A stored credential** is one that you save with
  [`fyrr writer credential`](cli.md#store-a-credential) instead of setting a variable. One
  for a connector is decrypted only in the connector's worker. One for the directory or
  for the administration of the writer is decrypted by the writer. Readers never load
  them.

## Search privacy

**Needs v0.3.0.** The optional [HTTP audit log](configuration.md#http-audit-log)
records the documents the reader returned. It cannot prove delivery or that
anyone read them. A shared key identifies only the key. Local and stdio readers
with their own bucket access bypass this log.

Before enabling it, tell people what you collect, why, who can see it and when
you will delete it. Treat linkable hashes, document IDs and
[reports with names](cli.md#audit-lookup) as personal data. Restrict access to
investigators, protect copies in transit and at rest, and delete them on a short
schedule, for example after 30 days. Include backups and exports. Leave query
text off unless you have a separate reason and have informed users. People can
type sensitive data into searches.

## Worker isolation

Connectors are Python code, and `fyrr` itself runs none of it. For each source it starts a
worker, and under the worker one Python process for each kind of sync. The isolation keeps a
faulty connector from harming the writer. **It is not a sandbox**: a connector runs as the
writer's user and can read whatever that user can read.

- **Limits.** The worker and the Python process each have the memory limit
  `writer.worker_memory_max_bytes`. They write no core dumps, and inherit no stdin, stdout or
  stderr.
- **Timeout.** The writer stops the worker group and its tracked descendants.
- **A failure stays with its source.** This holds for a crash or a lack of memory
  (`the provider failed`), for a hang, and for data that fyrr refuses.
- **Data is checked before it is used.** The length of every message is limited before fyrr
  allocates memory for it. A batch of documents must match the expected schema and the limits
  exactly. Anything else is refused as a whole.
- **Messages are fixed codes.** You never see the text of a Python exception or a value
  that the connector chose. Two exceptions: a version made of numbers and a few fixed
  suffixes, and in `fyrr config check` the name of a field that the connector's schema
  requires.
- **The end of a run.** The connector's generator is closed, so that its `finally` blocks
  run. The process is killed five seconds later, or at once when the conversation with it
  is out of step.

### Worker limits on Apple silicon (needs v0.3.0)

On Linux the kernel limits each process with `RLIMIT_DATA`. On macOS the writer samples
resident memory per process while it polls the worker. If the worker, Python host or an
observed child exceeds the limit, the writer stops the whole group. Memory can exceed
the limit between samples. A short spike can go undetected.

The writer also stops the group on a crash or timeout. It tracks descendants with
`libproc` and checks their start times before sending signals. Keep helpers in the
worker group. macOS has no Linux subreaper to adopt orphans and no `pidfd` to pin a
detached process while signaling it. A helper that starts a new session and loses its
parent before the first observation can escape cleanup. The system reaps orphans.
After configuration, the worker checks for a lost supervisor by polling its parent
instead of receiving a Linux parent-death signal.

### Which variables a connector sees

| Variables of the writer | Does the connector see them? |
| --- | --- |
| `PATH`, `HOME`, `LANG`, `TZ`, `TMPDIR`, `VIRTUAL_ENV`, `LD_LIBRARY_PATH`, `SSL_CERT_FILE`, `SSL_CERT_DIR`, `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, and `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, `ALL_PROXY` in capital or small letters | Yes |
| **Every name that starts with `LC_` or `PYTHON`** | Yes, every connector, whatever they hold. Never call a secret `PYTHON_SERVICE_KEY` or `LC_SERVICE_KEY` |
| Those that its own source references in `settings` or `scope` | Yes |
| `FYRR_WORKER_RESULT`, `FYRR_WORKER_MEMORY`, `FYRR_WRITER_EMBEDDING_CAP` | Never |
| All others: the two `identity` keys, credentials for storage, embeddings and the reranker, `AWS_*`, and what other sources reference | Only if its own source references them |

- **Libraries that read variables on their own** find nothing unless the source references
  the variable in a field of the connector's schema. This concerns
  `GOOGLE_APPLICATION_CREDENTIALS`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN`,
  `AWS_REGION`, `KRB5*`, `OPENSSL_CONF`, `NETRC` and `XDG_CACHE_HOME`, among others.
- **Stored credentials** arrive after the process has started, and are set before any
  connector code is imported. They are not in its initial environment. If the writer has a
  variable of the same name, the connector gets the stored value.
- **Refused names.** `config check` refuses a stored credential named `PATH`, `VIRTUAL_ENV`,
  `PYTHON*` or `LD_*`, or one with a name over 256 bytes.
- **Wheels that are installed when the container starts** (`FYRR_PROVIDER_WHEELS`): `pip`
  runs before `fyrr`, with the whole environment of the container. So do the start-up
  files of wheels that are installed already.

### Private local directories

fyrr checks every local directory that holds private data before it uses it. The directory must

- be a real directory, not a symlink,
- belong to the user that the process runs as, and
- give no permission to group or others.

fyrr creates a missing one with mode 0700. A process that runs as another user is refused, also
as root: run it as the owner of the data, or change the owner first.

| Directory | Code when it is refused |
| --- | --- |
| Local storage and its staging directory | `storage_unavailable`. For the directory in `storage.uri`, a warning on stderr names it |
| The reader's mirror, and the directory above it when the reader starts | `storage_unavailable` |
| The writer's working space `fyrr-writer-<uid>` in `TMPDIR`, else beside the mirror. Its owner needs read, write and search permission | `scratch_unavailable` |
| `embedding.local_cache`, and the directory of each source in it | `embedding_local_cache_configuration_invalid` |

## HTTP boundary

[HTTP login and users](http-users.md#http-boundary) lists the checks of host and origin,
the limits of a request, readiness and administration, and the [rules for
tokens](http-users.md#tokens).
