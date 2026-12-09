# CLI reference

> **In short**
>
> - Reference for every `fyrr config`, `fyrr reader` and `fyrr writer`
>   command, with flags, defaults and exit statuses.
> - The reader-only build has `reader` and `config` only.
> - Look a command up here; the task-oriented pages are
>   [deployment](deployment.md) and [operations](operations.md).

```
fyrr [OPTIONS] <COMMAND>
```

The only global option, `--config` (or `FYRR_CONFIG`), names the
configuration file; the default is `fyrr.toml`. `fyrr --version` prints the
version and the build (`full build` or `reader-only build`). Every
subcommand accepts `--help`.

Exit status: `0` success, `1` failure (also a `sync` with any failed source),
`2` usage error, `69` command unavailable in this build, `75` another
[committer](architecture.md#terms) holds the namespace lease, `78` invalid configuration. Usage
errors name the argument and the usage line; they never echo what was typed.

For storage failures, opt into private JSONL operation diagnostics with
`FYRR_OBJECT_STORE_DIAGNOSTICS=/absolute/private/objects.jsonl`; see
[object-store diagnostics](operations.md#object-store-diagnostics) for fields,
privacy rules and unavailable transport facts.

Terms such as serving head, publication and envelope are defined in
[How fyrr works](architecture.md#terms).

## `fyrr config`

| Command | Effect |
| --- | --- |
| `config check [--no-env]` | Validates the file, its cross-field rules and, in the full build, every source against the installed [provider](architecture.md#terms)'s schema; then checks that every referenced environment variable is set unless `--no-env`. Prints warnings and errors with key paths; exit 78 on invalid configuration, or 1 when installed providers cannot be discovered. |
| `config show` | Prints every effective value with its origin (`default`, `file`, `env`), sorted by key. Secret fields are redacted; in the reader-only build, or when a provider is unknown or refused, a source's whole `settings` and `scope` are redacted. |
| `config schema` | Prints the configuration JSON Schema; the full build embeds each installed provider's `settings` and `scope` schema and applies it to `sources[]` by `type`. |

## `fyrr reader`

| Command | Effect |
| --- | --- |
| `reader check` | Runs the startup path without modifying S3 or calling providers (it may create and populate the local mirror): reads the serving head, policy and identity, admits the pinned publication. Prints readiness JSON; exits nonzero when not ready. |
| `reader prewarm` | Verifies and prewarms the pinned immutable files into the mirror, without provider calls; prints readiness. |
| `reader search QUERY [--limit N] [--output metadata\|excerpt\|content]` | Runs one search as the configured stdio subject (`identity.stdio_user`), also when the file has `[reader.http]`, and prints the same JSON as the MCP `search` tool, with `--limit` (default 50) documents and `--output` (default `excerpt`) text per hit. A subject that is absent or not published is `authorization_unavailable`. A query is required; query-less listing exists only through the MCP tool. A query may start with `-`; put `--` before one that is exactly an option such as `--limit`. |
| `reader serve` | Serves MCP: over stdio for `identity.stdio_user`, or over Streamable HTTP at `/mcp` when `[reader.http]` is configured. |

## `fyrr writer`

The writer runs every provider in isolated `__worker` child processes. The
`__worker` subcommand is internal.

| Command | Effect |
| --- | --- |
| `writer providers` | Lists installed connector providers with distribution, version, SDK requirement and status (`ok` or a refusal reason); exits 1 if any is refused. |
| `writer namespace create` | Creates the namespace's policy, identity and serving head, and records its embedding, index and retrieval settings from the configuration file. Idempotent for the same settings; other settings fail with `namespace_settings_fixed`. |
| `writer namespace read-only ENABLED` | `ENABLED` is `true` or `false`. Freezes the namespace or thaws it, as a new policy generation under the namespace lease, and prints `{"read_only":…,"changed":…}`; a repeated call changes nothing. While it is frozen API writes and connector syncs of content or listings fail with `namespace_read_only`, syncs of permissions and members still run and commit, and envelopes prepared before the switch are still committed; maintenance and the switch itself still work. See [Freezing a namespace](http-api.md#freezing-a-namespace). |
| `writer namespace copy --to-config FILE` | Copies the configured namespace, as the one version its head serves when the command starts, into the `[storage]` of the configuration file `FILE` (another bucket or region), under the same name. The source is only read, so it can be written meanwhile. The copy has the source's policy, identity, document metadata, publication sequence and cursor sequences, so readers find the same documents with the same access and the next write of a source is newer than every row the copy holds. The keyed hashes in the rows are made with the name, so a copy cannot take another name, and `FILE`'s `identity.hashing_key` must be the source's (`hashing_key_mismatch` otherwise, before anything is written). A copy in the same storage, which would need another name, and one into a storage that contains the source's or lies inside it (a directory or S3 prefix, by path segment), where removing the outer one removes both, fail with `copy_same_storage` before anything is written. The copy is a namespace of its own and writable, also when the source is frozen. It has no publication history, receipts, envelopes or stored credentials, and its connector cursors restart from the beginning of their source. A namespace whose rights are synchronized (`permissions = "sync"` sources or a directory), or a `FILE` that synchronizes them, gives a copy behind a recovery gate: the source's snapshots are carried, sealed with `FILE`'s `identity.encryption_key`, and until the reads they came from are made again the copy serves only the readers `FILE` names literally to its stdio subject and API keys, less those scoped to a source the copy carried, and no row of such a source through the row's readers (`copy_source_unsupported` when a source could not be read again). The head is written last: a copy that stopped leaves no namespace, and running the command again removes what it left and starts over; once the copy exists the command fails with `namespace_exists`. Run at most one copy to a destination at a time. Prints `{"copied":true,"namespace":…,"publication_sequence":…,"lance_version":…,"files":…,"bytes":…,"seconds":…,"origin_scan_seconds":…,"credentials_not_copied":…,"recovery":…}`, `recovery` being `null` or the reads the gate requires, the number of snapshots it carries, the time of the oldest and the time of the copy (`copied_at`). See [Backup and copy](operations.md#backup-and-copy) and, for the recovery sequence, [Recovering synchronized rights](operations.md#recovering-synchronized-rights). |
| `writer namespace recovery confirm --directory` | For a copy behind a recovery gate whose directory is SCIM: run it once the identity provider has provisioned the directory again. The copy's SCIM API starts with no user of the source, and no SCIM change clears the gate's `directory` entry; this command clears it, for the directory the identity holds now, and the gate opens when nothing else is pending. With no SCIM change since the copy, it first publishes an empty directory; a run stopped after that finishes when run again. Prints `{"confirmed":"directory","object":…,"digest":…,"recovering":…}`, the directory object it confirmed and whether the gate is still closed; the log says the same. Fails with `recovery_not_pending` unless the directory is SCIM, the gate waits for it, and the directory the identity holds was read since the copy, names `scim`, and either holds SCIM state or is empty. |
| `writer namespace recovery accept-backup-rights` | Opens a copy's recovery gate with the rights the copy carried, for when the reads they came from will not come, as when the upstream system is gone. A read that followed the copy keeps what it read, also a grant set it found empty; what was carried of the other reads is served. The gate keeps only `rights_as_of`, the oldest read the carried rights came from, `copied_at` and `accepted_at`, which `writer status` shows under `recovery`, and a copy of this namespace keeps that `rights_as_of`. Prints `{"accepted":true,"rights_as_of":…,"accepted_at":…,"inputs":…}`. Fails with `recovery_not_pending` unless a gate is closed. |
| `writer namespace delete [--export DIR] [--delete-data NAME]` | Without either flag prints the deletion plan and deletes nothing. `--export DIR` checks the directory, a byte-for-byte export of the namespace's objects, against storage first; without it `--delete-data NAME` must repeat the namespace name (`delete_confirmation_invalid` otherwise). The command removes the serving head, then every object under the namespace's prefix, the deletion fence last, and prints `{"deleted":true}`. Run at most one `writer namespace create` or `delete` for a namespace at a time; concurrent administration commands on the same namespace are not supported. Stop every writer of the namespace first: the command waits until the fence is 1 minute old, the time a lease lives without a renewal, and, after the last pass, 1 minute more, and lists again. An object that appeared meanwhile is removed with `--delete-data` and fails the command with `export_invalid` with `--export`, which removes only the objects it verified. Only current objects are removed: on a versioned S3 bucket, noncurrent versions remain until a lifecycle rule expires them. An interrupted deletion finishes when the command is run again with the same confirmation (`--export` is then checked against the objects that remain); until then no source takes a cursor, and `writer namespace create` fails with `namespace_deleting` while any object remains under the namespace's prefix. Objects left by an interrupted `writer namespace create` are removed by the same command. Afterwards the name can be created again as a new namespace. The same deletion is [`DELETE /v1/namespaces/{namespace}`](http-api.md#deleting-a-namespace) on the writer listener. |
| `writer namespace list [--prefix P]` | Prints `{"namespaces":[...]}`: the namespaces of the storage root, in name order, that start with `P` (lowercase letters, digits and `-`, 1 to 63 characters). One delimited listing of `namespaces/`, no other request. A name is listed while any object exists under it, so a namespace whose deletion has not finished is listed. More than 10,000 matching names fail with `too_many_namespaces`. The same list is `GET /v1/namespaces` on the [reader](http-api.md#listing-namespaces). |
| `writer sync [SOURCES…] [--kind KIND]… [--full] [--dry-run] [--due] [--jobs N] [--timeout DURATION]` | Runs one worker per source (default: all configured sources), at most `--jobs` (default 4, 1–256) at once, each killed after `--timeout` (default `10m`), with a diagnostic naming the timeout and flag. For large initial loads use e.g. `--full --timeout 1h`. A permission read stores its cursor only when it completes, so one longer than `--timeout` never completes: raise `--timeout` for such a source. `--kind` selects `content`, `permissions`, `members` or `reconcile` (repeatable; default: every kind the provider implements and the connection type uses). `--full` prepares whole sources (bulk load). `--dry-run` runs the providers and validates their output without writing. `--due` runs only kinds whose configured interval has passed. The CLI rejects `--dry-run` combined with `--due`. |
| `writer sync --directory [--timeout DURATION]` | Pulls one complete directory snapshot from the configured directory provider. The pull holds the namespace lease from before the read until its publication. Source IDs and connector-only options such as `--full` and `--jobs` cause a usage error. |
| `writer commit [--stage-timings]` | Acquires the namespace lease and publishes pending envelopes in bounded groups. Prints the latest publication (ID, [Lance](architecture.md#terms) version, envelope IDs); a recovery-only publication has no envelope IDs. `--stage-timings` writes bounded stage timings to stderr. A competing committer exits 75 at once. |
| `writer commit --receipt ENVELOPE_ID` | Looks up the receipt of an earlier publication by envelope ID; writes nothing. One that no publication applied has no receipt: `receipt_unpublished`. `receipt_expired` is one that the oldest kept publication or one before it took and no kept one applied: it does not tell whether it was applied. A write of the write API has no envelope ID: its answer is its receipt. |
| `writer serve [--jobs N] [--timeout DURATION]` | Foreground scheduler: runs due source workers and directory pulls, at most `--jobs` (default 4, 1–256) at once, each killed after `--timeout` (default `10m`), and commits after each coalescing timer (`writer.commit.coalescing_timer`, default 60 s). `writer.serve.committer = false` keeps syncing without publishing. After a tick it runs maintenance, [in turns between the writes](operations.md#maintenance-and-waiting-writes), when the served manifest shows a vector index with more than 64 segments and two neighbors that fit one merge step, or, at most once an hour, a fragment with deletions or no maintenance for `writer.purge_window` minus 1 hour (or 3 days if shorter); with the write API it looks once an hour also at [the namespaces nobody writes to](operations.md#namespaces-nobody-writes-to). `writer.serve.maintenance = false` turns that off. `SIGINT`/`SIGTERM` stops the workers, finishes the current commit group or maintenance turn and releases the lease. |
| `writer status` | Prints envelope and pending-envelope counts, quarantined entries per reason, the data files (`fragments`) and the segments of each index (`index_segments`) of the served version, the directory's identity generation, the age of the last permission and member read per source (`source_reads`), the sources whose content, permissions or listing chain is broken (`blocked_sources`) and a value-free `warnings` list, relative to the printed `content_sequence`. On a copy behind a recovery gate it adds `recovery`: `rights_as_of`, `copied_at`, `accepted_at`, the reads the gate `required` and those `cleared`, and each read still `pending` as `{"entry":…,"reason":…}`, a snapshot directory's `stale_snapshot` entry with its `built_at` and `built_after`, its `snapshot_unverified` entry with its `cause` and `built_after` (see [Recovering synchronized rights](operations.md#recovering-synchronized-rights)). The gate is open once `recovery` is absent, or, after `writer namespace recovery accept-backup-rights`, once it has `accepted_at` set and an empty `pending`. Counts are exact in a quiescent namespace. |
| `writer maintain` | Runs maintenance in bounded steps: purges unreadable rows, compacts, appends or merges index deltas and cleans retired versions and old envelopes. It gives the namespace lease up [between steps](operations.md#maintenance-and-waiting-writes) from time to time and goes on to the end of the run, until its version cleanup is complete or gets no further. A namespace deleted, or deleted and created again, during the run ends it: the command exits 0 with what it did, and a new namespace is maintained by a run of its own. |
| `writer verify` | Scans the pinned publication completely: logical keys, document state, revisions, finite nonzero vectors, index coverage. Reports `incompatible_index` when index kinds, coverage or the publication's recorded analyzer and retrieval policy do not match the namespace's settings. A missing readers index remains `readers_index_missing`. Needs only namespace storage. |
| `writer repair-sidecars` | Writes the [sidecar](operations.md#sidecars) of every file of the served publication that has none, or one of the right length that does not hold, and waits until each is written. It reads every sidecar of the publication whole once, one `GET` each. It takes the namespace lease only to list `pages/` and gives it back before the first sidecar is read or written, so commits go on meanwhile. Prints `{"written":…}`. A delete that removed the head meanwhile fails it with `namespace_deleting`; one that failed does not stop it. |
| `writer restore PUBLICATION` | Publishes the Lance version of a retained publication of a write API namespace again, as a new version under the namespace lease: its documents come back with the readers they had then. A namespace of connector sources fails with `restore_unsupported`. Prints `{"restored":true,"lance_version":…,"from_publication":…}`. See [Restore](operations.md#restore). |
| `writer restore --missing-head` | When the head names a publication manifest that is missing from storage, publishes the head's version again under the namespace lease, in a namespace of either kind, after the newest publication still in storage whose chain is whole; no version is written and none goes back, so every write the version holds stays. What a connector wrote after that publication the next commit takes again: a change the version holds is skipped, and a delete of a document already gone is refused as `revision_conflict`, so the document stays deleted. A multi-vector attribute's longest list is not known after it, and the reader sizes the memory of its searches as for a namespace of an older release. A head whose manifest is there is left as it is (`{"restored":false}`). Prints `{"restored":true,"lance_version":…,"after_publication":…,"missing_publication":…}`. Fails with `head_unrecoverable` when it cannot. See [Restore](operations.md#restore). |
| `writer source retire SOURCE` | Denies the source to every reader from its next version check on and rejects its further envelopes. Final. |
| `writer source purge SOURCE [--confirm]` | Without `--confirm` prints the plan (rows, envelopes, cursors). With it retires the source and deletes its rows, state, envelopes and cursors; each step is idempotent, so an interrupted purge is run again. Delete its `[[sources]]` block [afterwards](operations.md#retiring-and-purging-sources). It is the only recovery for a source in `blocked_sources`, such as one whose permissions cursor is lost (`permission_cursor_lost`): cursor objects are internal, never deleted, copied or restored by hand. See [Blocked sources](operations.md#blocked-sources). |
| `writer keys` | Publishes the configured [API keys](identity.md#identityapi_keys) of the deployment as one artifact under the storage root, written by compare-and-swap: each key's keyed hash with its roles and namespace prefix, never a secret, name or reader token. The artifact replaces the published set and is not written again when current. If a secret is unset or malformed, or two keys share a secret, the command exits 1 (`configuration_invalid`) and leaves the published set unchanged. A competing publisher exits 75 (`committer_busy`). Needs no namespace and no lease. |
| `writer credential --name NAME --from-env VARIABLE` | Stores the variable's value as an encrypted credential record under the namespace lease; `[writer.credentials]` maps a provider's environment reference to it. The record is written by compare-and-swap over the one it read. A writer whose lease ran out exits 1 (`lease_lost`) and leaves the value the next holder stored; a write whose reply was lost is not an error. |

### Finding providers

See [provider installation and discovery](deployment.md#providers-in-the-image).

### Namespace deletion failures

| Code | Meaning |
| --- | --- |
| `conditional_delete_unsupported` | The S3 server did not prove that it honors conditional deletion. The serving head is retained; use a backend supporting `If-Match` on DELETE. |
| `delete_confirmation_invalid` | `--delete-data` does not repeat the namespace name; nothing was deleted. |
| `namespace_deleting` | Objects remain under the namespace's prefix, as after a deletion that removed the serving head and did not finish. Run `writer namespace delete` again before creating the namespace. From `writer namespace delete` itself: a listed object is not removed by a delete, such as the folder marker `x/` that an S3 console writes; remove it with the tool that made it and run the command again. |

### Restore failures

| Code | Meaning |
| --- | --- |
| `restore_horizon_expired` | The publication is not retained, or older than `writer.purge_window`, or a file the restored publication would list is gone: a data or deletion file of its version, or a file of an index it keeps; or such a file holds other bytes than the publication records; or Lance recorded no file list for an index it keeps, so its files cannot be checked. Nothing but the lease was written. Restore another retained publication, newer or older ([Restore](operations.md#restore) shows how to list them), or copy a backup back. |
| `restore_unsupported` | The namespace holds connector sources, or a source is retired and its purged rows would come back. A namespace of connector sources is a derived index: sync it again, or copy a backup back with `writer namespace copy`. Nothing was written. |
| `head_unrecoverable` | `writer restore --missing-head` found no publication manifest left whose chain is whole, a file of the head's version gone or an index of it that Lance recorded no file list for, a version written after the head's, or a permission or member read pending after the publication it would follow, which the next commit could publish over newer rights. Nothing but the lease was written. Delete the namespace and build it again, or copy a backup back. |

### Sidecar failures

`writer repair-sidecars` fails with these; a writer that writes sidecars in the background logs them as `sidecar_failed code=…`, with the file's path, and goes on.

| Code | Meaning |
| --- | --- |
| `file_digest_mismatch` | A file of the publication does not have the length and digest its manifest records: storage holds other bytes than the writer wrote. No sidecar is written for it. Run `writer verify`, and restore a retained publication or copy a backup back. |
| `sidecar_too_large` | A file is so large that writing its sidecar does not fit the writer's 64 MiB sidecar memory: a file of more than about 3.7 TiB, or on local storage, which has no multipart upload, of more than about 16 GiB. It has no sidecar, and readers read it as before. |
| `storage_unavailable` | A sidecar was still missing after 10 minutes of retries. Run the command again. |

### Namespace copy failures

| Code | Meaning |
| --- | --- |
| `copy_incomplete` | A file of the version is missing in the copy, as when the source removed it while Lance copied. Nothing was published; run the command again. |
| `copy_source_unsupported` | The copy could not read its synchronized rights again: a `permissions = "sync"` source of `--to-config` has a provider without a permissions read or a listing, or `--to-config` makes `fixed` a source whose synchronized rights the copy would carry. The error output names the source. Nothing was written. |
| `copy_same_storage` | `--to-config` names the source's storage, or one that contains it or lies inside it. Use a directory or S3 prefix beside the source's. A copy under another name would need new hashes and is not supported. |
| `copy_source_changed` | The source was deleted and created again while it was copied. Nothing was published. |
| `hashing_key_mismatch` | The `identity.hashing_key` of `--to-config` is not the source's. Nothing was written. |
| `recovery_not_pending` | `writer namespace recovery`: no recovery gate is closed, or, for `confirm --directory`, the directory is not SCIM, the gate does not wait for it, or the directory the identity holds was not read since the copy or does not name `scim`, or it holds no SCIM state and is not empty. Nothing was written. |
| `namespace_deleting` | Objects that are not a copy's own remain under the namespace's prefix in the destination, as after a deletion that did not finish. Run `writer namespace delete` for it first. |
| `namespace_exists` | The destination already holds the namespace. |
| `namespace_not_published` | The source has no content yet. |
