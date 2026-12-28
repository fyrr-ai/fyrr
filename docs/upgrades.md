# Compatibility and upgrades

> **In short**
>
> - For most releases you replace the readers, then all writers. Your data stays.
> - A breaking change, a new *major* of a [versioned contract](#what-is-promised), can need a
>   [fresh namespace](#switch-to-a-fresh-namespace). The [changelog](../CHANGELOG.md) names
>   each one, and only a release `0.x.0` can bring one.
> - fyrr promises [compatibility](#compatibility) from v0.2.0 on. It does not read data of
>   v0.1.x: recreate it.
> - Once a newer writer has written, an older writer can be refused. Readers keep
>   serving the [namespace formats](#namespace-formats) they support.

## Find what you need

| You want to | Go to |
| --- | --- |
| Install a new release | [Upgrade step by step](#upgrade-step-by-step) |
| Return to the old release | [Go back to an older release](#go-back-to-an-older-release) |
| Move to a release with a new major | [Upgrade across a major](#upgrade-across-a-major) |
| Change the embedding model, the analyzer or another fixed setting | [Settings that need a fresh namespace](#settings-that-need-a-fresh-namespace) |
| Understand an error code | [Refusal codes](#refusal-codes) |
| Match a client or connector SDK to your release | [Client and SDK versions](#client-and-sdk-versions) |
| Know what stays stable | [Compatibility](#compatibility) |

## Upgrades

### Upgrade step by step

1. Read the [changelog](../CHANGELOG.md) from your release to the new one. If a contract
   has a new major, follow [Upgrade across a major](#upgrade-across-a-major) instead.
   **Before upgrading to v0.3.0**, check [`retention_days`](configuration.md#how-retention_days-works).
   The first complete listing and commit remove even unchanged documents older than
   the limit from search. To keep them, raise or remove the limit on all writers first.
2. If you want a way back for the writers, [copy](backup.md#backup-and-copy) the namespace
   with the old release.
3. Replace the binary or image of every reader. A new reader reads what an old writer
   stored. **To upgrade without an outage,** run at least two HTTP readers and replace one at a
   time. Go on with the next when `GET /readyz` of the new one answers `200`. If the directory
   `<reader.mirror_path>.paths` exists, an earlier release left it. Delete it when no old
   reader runs.
4. Replace the binary or image of **every** writer. Until an older writer is replaced, it
   can fail with `newer_release_required`. A writer of 0.2.0 also
   [drops kept readers](#a-writer-of-020-drops-kept-readers).
   **For v0.3.0, upgrade all writers together.** Check [`identity.hashing_key`](identity.md#the-two-keys)
   before starting any new writer. The first commit or directory publication upgrades the
   identity from 3.0 to 3.2 and cannot detect a key changed at the same time.
   Identity 3.2 adds optional linked account indexes for [`me`](mcp-tools.md#find-your-own-documents-needs-v030). Older readers ignore them.
   The serving head (4.4) carries the same check value so sync workers need no
   extra storage read. Readers of 0.2 keep serving, but a 0.2 writer refuses to commit
   with `newer_release_required`.
5. Check the result:

   ```sh
   fyrr writer status
   fyrr writer verify
   fyrr reader check
   ```

### Go back to an older release

- **Readers** of the older release keep serving the [namespace formats](#namespace-formats) they support.
- **Writers** of the older release go on until the newer one has written a
  [metadata file](#refusal-codes) of a newer minor version. After that they fail with
  `newer_release_required`. To write again, put the newer release back.

- **A writer of 0.2.0** also [drops kept readers](#a-writer-of-020-drops-kept-readers).
  Check that before you go back.

**While no writer can publish, the rights are frozen too.** A revoked right, a removed
member and a user deactivated in the directory all keep their access.

These changes also affect older writers. Upgrade all readers and then all writers.

| Feature | What it writes | An older writer then |
| --- | --- | --- |
| [Hidden documents](cli.md#hide-one-document) | Policy 7.0 while any document is hidden. | A 0.2.1 writer refuses to sync, commit or maintain that namespace. |
| [Retryable writes](http-write.md#retrying-a-write) | An idempotency key needs a [serving head](#what-is-promised) of at least 4.3. A write that skips every row counts too. | Refuses every write to that namespace, ordinary ones included, if it supports heads only up to 4.2. |
| New write API namespaces [without some indexes](#indexes-that-a-namespace-can-leave-out) | A [content manifest](#what-is-promised) of version 6.1. | Refuses to publish to that namespace, if it supports only 6.0. |

Nothing takes the head back to 4.2, not even a restore.

### A writer of 0.2.0 drops kept readers

After 0.2.0, a `fixed` source whose `[[sources]]` block was deleted, or that was switched to
`sync`, [keeps its last published `readers`](blocked-sources.md#why-deleting-the-block-is-not-enough).
A writer of 0.2.0 does not know this. Its next commit drops them, and the documents are open to
the readers they were indexed for.

- **Upgrade every writer** before you delete such a block or switch such a source.
- **Before you go back to 0.2.0,** run `fyrr writer status`. For each source in
  `kept_reader_sources`, put its block back with `permissions = "fixed"` and the `readers` you
  want, or retire the source.
- **If you deleted a block or switched a source from `fixed` to `sync` while 0.2.0 was
  running,** the upgrade does not close its documents. [Do it by
  hand](blocked-sources.md#why-deleting-the-block-is-not-enough).

### Upgrade across a major

A build reads the majors it supports for each [namespace format](#namespace-formats) and migrates nothing.

1. [Copy](backup.md#backup-and-copy) the namespace with the release that wrote it, where a
   copy is supported. This is your way back. A newer release refuses to copy a namespace
   that its readers refuse.
2. [Switch to a fresh namespace](#switch-to-a-fresh-namespace) with the new release. If you
   got the code [`storage_root_old`](#refusal-codes), give it a new `storage.uri`.
3. [Delete the old namespace](#delete-the-old-namespace) with the release that wrote it. A
   newer release can refuse to.

**When only a waiting batch is refused**, a copy is enough. Readers go on serving, and only
the writer stops with `namespace_layout_old`. In place of step 2, copy the namespace with the
new release and switch the readers and writers to the copy. The copy takes no waiting batches,
and its sources are read again from the start.

### Settings that need a fresh namespace

`writer namespace create` records these settings from the configuration file. They are
fixed for the life of the namespace:

| Setting | Keys |
| --- | --- |
| Embedding | `model`, `dimensions`, the prefixes, `roles` and `send_dimensions` |
| Full text | `namespace.analyzer`, `fts_positions` |
| Vector index | `dense_metric`, `dense_element`, `dense_rq_bits`, `dense_partition_rows`, and the [named vectors](tuning.md#namespacevectors) |
| Retrieval | `[namespace.retrieval]` |
| Reranker | `model`, `candidates`, `weight` and `text_chars` |
| Write API | `text_attribute` and `open` of [`[namespace.write_api]`](tuning.md#namespacewrite_api). Changing `open` in the file does not change who can read a namespace that exists |

- A process whose file differs still serves the namespace with the settings that it was
  created with. `writer status` and `writer commit` name each setting that differs.
- **Keep `[namespace.rerank]` in the file of a namespace with a reranker.** The address of the
  reranker is only there. A reader without it fails with `incompatible_index`.
- `writer namespace create` with other settings fails with `namespace_settings_fixed`.
- You can add attributes and switch their indexes without a fresh namespace:
  [Changing the schema](http-write.md#changing-the-schema).

### Switch to a fresh namespace

Publish the new namespace next to the old one, check it, then switch the readers.

1. Copy the old configuration file to `fyrr-next.toml`. Give it a new `namespace.name` or
   a new `storage.uri`, and the new settings. For the write API, include the settings
   that clients supplied on their first write, including `write_api.open` and the
   [attribute types](tuning.md#namespaceattributes). Step 2 fixes the settings before
   clients send any rows.
2. Create the namespace:

   ```sh
   fyrr --config fyrr-next.toml writer namespace create
   ```

3. If you use [API keys](identity.md#identityapi_keys) and the storage is new, publish them.
   Readers answer every key with `503` until you do this:

   ```sh
   fyrr --config fyrr-next.toml writer keys
   ```

   In the same storage the keys are published already. Run the command there only to change
   them. **It replaces the keys of every namespace in the storage**, so `fyrr-next.toml` must
   declare them all. A key with a `namespace_prefix` works only if the new name starts with it.
4. If `[writer.credentials]` maps [stored credentials](cli.md#store-a-credential), store
   each of them again. They belong to one namespace.
5. If you use a directory, fill it:

   | Directory | What to do |
   | --- | --- |
   | Keycloak | `fyrr --config fyrr-next.toml writer sync --directory` |
   | Snapshot file | [Build it again](identity.md#build-a-directory-snapshot) if the namespace has a new name, because the name is part of every hash. Then run the same command. |
   | SCIM | Provision users and groups through `writer serve` with its administration listener. The groups get [new reader tokens](identity.md#other-directory-providers). |
6. Fill the namespace.

   - **With connectors**, read the sources and publish them:

     ```sh
     fyrr --config fyrr-next.toml writer sync
     fyrr --config fyrr-next.toml writer commit
     ```

   - **With the write API**, start `fyrr --config fyrr-next.toml writer serve` beside the
     old writer. On the same host, change `writer.serve.admin.listen` and, if set,
     `writer.serve.metrics_listen` to free addresses. Then let the clients [write their
     documents](http-write.md) again. fyrr has no other source for them. To stop changes
     to the old namespace meanwhile, [freeze it](http-api.md#freezing-a-namespace).

7. Check the result:

   ```sh
   fyrr --config fyrr-next.toml writer verify
   fyrr --config fyrr-next.toml reader check
   ```

8. Point the writers and readers at the new file. HTTP clients that name the namespace in the
   URL need the new name. Keep the old file: you need it to delete the old namespace.

### Delete the old namespace

**Deletion cannot be undone.**

1. Stop every writer of the old namespace.
2. Export it: copy every object of the namespace byte for byte into a directory. Keep the
   paths relative to the root of the namespace. You can leave out the
   [sidecars](operations.md#sidecars), because they are derived.
3. Delete it:

   ```sh
   fyrr --config fyrr-old.toml writer namespace delete --export EXPORT_DIR
   ```

   The command compares each exported object with storage before it deletes anything. To
   delete without an export, use `--delete-data NAME` with the name of the namespace.

What to expect:

- **It takes at least two minutes.** The command waits one minute for leases to expire,
  twice.
- **If it stops part way,** run the same command again.
- **Run one at a time.** Concurrent `namespace create` or `delete` commands for one
  namespace are not supported.
- **Versioned S3 buckets:** the command removes current objects only. Add a lifecycle rule
  for noncurrent versions.
- **`conditional_delete_unsupported`:** the S3 server does not honor `If-Match` on DELETE.
  The namespace stays in place. Use a backend that supports conditional deletion, then try
  again.
- **Sidecars written late:** the same run removes those written while it still works. A
  later one goes with the next delete, or with the first maintenance that finds it an hour
  later if the namespace was created again.

If you create the namespace again under the same name, one rare failure is possible. A
delete request of an earlier `writer maintain` can outlive both waits and arrive after the
new namespace exists. It can then remove a new object with the same key, and the writer
fails with `storage_unavailable`. A new name avoids this.

The [CLI reference](cli.md#namespace-deletion-failures) lists the other codes.

### When a commit or a sync is interrupted

| Code | What it means | What to do |
| --- | --- | --- |
| `head_cas_failed` | A commit could not confirm its last write. The publication may still be visible. | Run `fyrr writer commit` again: it resumes the waiting work. To check without writing, run `fyrr writer commit --receipt ENVELOPE_ID`. |
| `sync_lease_lost` | A sync could not prove that it still owns its source, so it stopped without moving on. | Run the sync again. |

## Compatibility

From v0.2.0 on, fyrr promises compatibility for what you build on and for what readers
serve. Stored data of v0.1.x is not covered: recreate it.

### Client and SDK versions

Use the clients with a reader and the connector SDK with a writer. The packages
have their own versions.

| fyrr | [Python `fyrr-client`](../clients/python/README.md) | [TypeScript `fyrr-client`](../clients/typescript/README.md) | `fyrr-connectors` |
| --- | --- | --- | --- |
| 0.2.0 and 0.2.1 | 0.1.0 from the matching checkout | 0.1.0 from the matching checkout | 0.1.4 from the matching release |
| 0.3.0 (planned) | 0.1.0 | 0.1.0 | 0.1.5 |

The client downloads need v0.3.0. For 0.2, [install the SDK wheel](deployment.md#install-the-connectors)
from the same GitHub release as the writer. SDK 0.1.0 does not work with the writers listed here.

### What is promised

Each contract has a version `major.minor`:

| Promised | Described by | Its version |
| --- | --- | --- |
| HTTP API | [`schemas/openapi.json`](../schemas/openapi.json) | `info.version`, 4.3 shared with the MCP tools (needs v0.3.0) |
| MCP tools | [MCP tools](mcp-tools.md), `fixtures/mcp/tools-list.json` | `_meta["fyrr/schema_version"]` of each tool |
| Configuration file | `schemas/config.schema.json` | `x-fyrr-schema-version` |
| Command line | [CLI](cli.md) | None of its own |
| Connector SDK contract | [Writing a provider](connectors/authoring.md#compatibility) | The SDK series, and the connector and provider contracts |
| Published namespaces: the serving head, the policy and identity artifacts, and what readers need of the content manifest | `schemas/` | `schema_version` in each document |
| The Lance table of a published namespace: its data and index files, as far as readers need them | `lance_version` and `files` of the content manifest | `schema_version` of that manifest. Readers check no other |
| The published API keys of a deployment (`api-keys.json`) | `schemas/api-keys-artifact.schema.json` | `schema_version` in the document |

The *serving head* is the object that names the served publication. The *content manifest*
describes the files of that publication. [Terms](architecture.md#terms) explains the
others.

**API key limits (needs v0.3.0).** Upgrade readers and writers before adding
[`expires_at` or `sources`](identity.md#identityapi_keys). Only a deployment with
such keys uses `api-keys.json` 1.1. It puts them in `limited_keys`. A 0.2.1 process
using its old configuration refuses those keys and still accepts ordinary keys.
Removing the last limit and publishing again restores 1.0. No namespace changes.

### Namespace formats

Readers from v0.3.0 can open two formats. Existing namespaces keep their format and
need no migration.

| Namespace | Content manifest | Policy | `settings.embedding` |
| --- | --- | --- | --- |
| With vectors, including vectors supplied by clients | 6.0 or 6.1 | 5.0 | Embedding profile |
| Keyword search only (needs v0.3.0) | [7.0](../schemas/content-manifest-vectorless.schema.json) | [6.0](../schemas/policy-artifact-vectorless.schema.json) | Explicit `null` |

**Before [hiding a document](cli.md#hide-one-document) (needs v0.3.0), upgrade
all readers and then all writers.** Both formats use [policy 7.0](../schemas/policy-artifact-hidden.schema.json)
while any document is hidden. At their next version check, within 60 seconds,
readers of 0.2.1 refuse policy 7.0 with `authorization_unavailable`. They already
refuse keyword-only manifests.
New readers accept all three policies. Showing the last hidden document restores
the policy version in the table. The content manifest and embedding settings
stay unchanged. There is no need to reindex.

**If you supply vectors (needs v0.3.0).** In 0.2 you could omit `[embedding]` and
still create a vector namespace. The new default is keyword search only. Before
creating a new namespace for a connector or HTTP client that supplies vectors,
add [`[embedding]`](configuration.md#without-an-embeddings-service) with the model
and dimensions. Leave out `endpoint`. An HTTP client can also select vectors
[in its first request](http-write.md#rows). Existing 0.2 vector namespaces still
work with the same configuration, including a repeated `writer namespace create`.

A keyword-only publication has no vector column or vector index. Readers of v0.2.0
and v0.2.1 refuse its manifest with `publication_invalid`. Upgrade all readers before
serving it. To add vectors later, [create a fresh namespace](#switch-to-a-fresh-namespace)
and read the sources again. Changing the reader's `[embedding]` section cannot change
the format of an existing namespace.

### How long it holds

- **Within a major, a contract only grows.** A new minor adds, for example, an optional
  field.
- **Any other change takes the next major**, and the [changelog](../CHANGELOG.md) records
  it. Only a release `0.x.0` raises a major, never a patch `0.x.y`.
- **A build reads what an older minor of its majors stored.**
- **A reader also reads a newer minor.** It ignores what it does not know.
- **A writer does not write over a newer minor**, because it would drop the fields it does
  not know. It fails with `newer_release_required`.

### What is not promised

Any release may change what one writer keeps for itself in its namespace. Nothing else
should read it:

- Waiting batches (envelopes), the stored cursors of connectors, and rejection markers.
- The fields of a content manifest that record which batches were taken or refused, such as
  `chains` and `open_rejections`.
- The `inputs` of an identity artifact, from which the writer builds the next one. Readers
  do not look at them. The digest of the artifact in the serving head tells whether it is
  damaged.
- The object keys under `members/`, `grants/` and `directory/`.

Before downgrading from v0.3.0, let the new writer publish pending batches.
An older writer cannot read a batch with the quarantine reason
`embedding_text_refused`, `pre_index_skipped` or `pre_index_failed`. It reports `envelope=unreadable` and lists the source in
[`blocked_sources`](blocked-sources.md#blocked-sources). Run the new writer to
publish the batch and unblock the source.

[Masking text](configuration.md#mask-text-before-indexing-needs-v030) writes
a 2.1 content cursor and 6.1 batches. A writer that supports only 2.0 cursors
cannot resume that source while masking is active. After removing the setting,
finish a content sync with the new writer to restore the 2.0 cursor and
publish all pending batches before downgrading.

### Refusal codes

fyrr describes a namespace in *metadata files*: the serving head, manifests, policies,
identities, cursors and envelopes. A build checks the version of each one before it reads the
rest. The commands of the CLI report these codes:

| Code | What it means | What to do |
| --- | --- | --- |
| `namespace_layout_old` | A metadata file has an older major. Readers and writer refuse the namespace, or only the writer if the file is a waiting batch. | [Upgrade across a major](#upgrade-across-a-major). |
| `storage_root_old` | v0.1.x or an earlier build wrote this local storage root. It holds `.fyrr-storage.lock` or `.fyrr-storage.stage`. | Create the namespace again in a new root. |
| `newer_release_required` | A newer release wrote a metadata file, and this build does not overwrite it. Readers go on serving. | Run the newer release. |
| `hashing_key_mismatch` (needs v0.3.0) | The key for `writer sync`, `writer commit` or `writer serve` differs from the one used for the published identity. Nothing was published. | Restore the original [`identity.hashing_key`](identity.md#the-two-keys) on every host and retry. |
| `cursor_invalid` | A stored cursor has another major or is damaged. The reads of its source fail, and readers go on serving. | See [blocked sources](blocked-sources.md#blocked-sources). |
| `publication_invalid` | A serving head or content manifest has a newer major or is damaged. | After an upgrade, look for a process of the older release that still runs. Otherwise check for a [damaged envelope](blocked-sources.md#a-damaged-envelope), or [copy a backup back](backup.md#copy-a-backup-back). |
| `authorization_unavailable` | A policy or an identity has a newer major or is damaged. | After an upgrade, look for a process of the older release that still runs. Otherwise [copy a backup back](backup.md#copy-a-backup-back). |

`newer_release_required` has two causes: the file has a newer minor, or the `inputs`
of an identity are absent or have a form that this build does not know. A connector batch
of a newer minor does not cause it. fyrr reads such a batch without the fields that it does
not know.

Over HTTP the codes differ:

| Code of the CLI | [Write API](http-write.md#writer-errors) |
| --- | --- |
| `namespace_layout_old`, `storage_root_old` | `409` with the code |
| `newer_release_required` | `503` with the code |
| `publication_invalid`, `authorization_unavailable` | `503 unavailable` |

The callers of a reader get `storage_unavailable` or `authorization_unavailable` instead.
SCIM answers `503` without a code when a newer release wrote the file.

**Published API keys of another major** stop only the API keys, not the namespace. HTTP
readers answer them with `storage_unavailable`, and the write API answers as in the table.
A reader that has no OIDC also answers `503` at `/readyz`. Run `fyrr writer keys` of the
newer release to publish the keys again.

### What an older writer refuses

After a newer release has written a newer minor, an older build refuses the commands below.
Commands that write nothing, such as `writer status`, go on.

**The serving head, which also holds the lock of the writer (the namespace lease).** Refused
before any write:

- `writer commit` and `writer serve`, also when they are idle.
- `writer maintain`, `restore`, `source`, `credential` and `sync --directory`.
- `writer namespace read-only`, `delete`, and `copy` from this namespace.
- SCIM changes, and the same operations over HTTP.
- `writer sync` of a source that has no cursor but has batches in the log, except of
  permissions.

A lease of the newer release still expires, but only a build that knows its head can take
it. The object `history-cut.json`, which records the oldest publication kept by maintenance,
stays at 4.2 even when the serving head uses 4.3 or 4.4.

**The policy, the identity or the content manifest.** The older build refuses
`writer commit`, also when it is idle, and `writer namespace copy`. It also refuses every other
command above that would write the next version of the file.

- `writer namespace delete` goes on, because it rewrites none of them.
- For an identity, the sync of permissions and members is refused too, and all of SCIM,
  its reads included.

**Other files:**

| Newer file | Refused | Goes on |
| --- | --- | --- |
| A stored cursor, which also holds the lease of its source | `writer sync` of the source, `writer namespace copy` | `commit`, `status`, `namespace delete` |
| The published API keys | `writer keys`, also for a newer major | |
| A stored directory, or the stored rights of folders, channels and other containers | `commit`, a directory pull and SCIM | |
| A stored credential | `writer credential` | |

### Indexes that a namespace can leave out

A new write API namespace can leave out the indexes on `author`, `project`, `updated_at`
and `attributes`, the labels of connector documents. The write API cannot fill these
columns. Connector namespaces have all four indexes from the first publication on.

This matters if you read the content manifest or run mixed releases:

- **In the manifest**, `stats.empty_metadata` holds one flag for each column. `true` means
  that no live document has a value there. For `attributes` it means that every list is a
  valid empty list, and not null.
- **A missing or `false` flag** says that the column is unknown. Only a column with a
  `true` flag can lack its index. Rows that fyrr keeps only to remember a deleted document do
  not count.
- **Copies and restores** take the flags of the version they use.
- **Typed attributes and access checks** never use these flags.
- **Upgrade first.** Such a namespace uses content manifest 6.1. Upgrade all readers, then
  all writers, before you create one. If you go back to a writer that supports only 6.0,
  no writer can publish to these namespaces.
- **Existing namespaces** that have all indexes keep them, and manifest 6.0.
