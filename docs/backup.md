# Backup and restore

> **In short**
>
> - **Restore** brings back an earlier version in the same storage. It works only for a
>   namespace written through the [write API](http-write.md), and by default only for one
>   day.
> - **Copy** writes the served version into another bucket, region or directory. A backup
>   is a copy that you make on a schedule.
> - A copy with [synchronized rights](connectors/access.md#synchronized-rights) hides
>   those documents until fyrr has read the rights again. This is the
>   [recovery gate](#recovering-synchronized-rights).

## Find what you need

| What happened | What to do |
| --- | --- |
| Wrong documents were written through the write API | [Restore](#restore) the publication before them. |
| Wrong documents came from a connector | Fix them at the source and sync again. A backup does not help here: a copy reads its sources again from the start, so the next sync brings the wrong documents back. |
| The bucket is lost | [Copy a backup back](#copy-a-backup-back) into a new storage. |
| The bucket is lost and you have no backup | [Create the namespace again](upgrades.md#switch-to-a-fresh-namespace). Sync its sources, or let the clients of the write API write their documents again. |
| `writer status`, `writer verify` and `reader check` all fail with `storage_unavailable`, and storage itself works | A [publication manifest may be missing](#when-the-publication-manifest-is-missing). |
| You want a copy elsewhere, or a nightly backup | [Backup and copy](#backup-and-copy). |
| Readers find nothing after a copy | [Recovering synchronized rights](#recovering-synchronized-rights). |

## Restore

For task memory, [close worker access](#restore-task-memory-needs-v030)
before restoring a publication or copying a backup back.

```sh
fyrr writer restore PUBLICATION_ID
```

The command publishes the documents of an earlier
[publication](architecture.md#terms) again, as a new version.

> **Restored documents have the readers they had then.** Somebody who lost access to a
> document after that publication can read it again. Correct the readers after the
> restore.

### Before you start

- The namespace was written through the write API. One with connector sources fails with
  `restore_unsupported`, and so does a copy of one.
- The namespace has no [retired source](blocked-sources.md#retiring-and-purging-sources).
  A restore would bring its purged rows back, so it fails with `restore_unsupported`.
- The publication is younger than `writer.purge_window`, one day by default.
- Its files are still in storage.

### Restore step by step

1. Stop the client that writes the wrong documents. A write that the API accepts during
   the restore is applied after it.
2. [Find the ID](#find-the-publication-id) of the last good publication.
3. Restore it:

   ```sh
   fyrr writer restore PUBLICATION_ID
   ```

4. Check the result. `writer verify` scans the whole served publication and needs only the
   namespace storage:

   ```sh
   fyrr writer verify
   fyrr reader check
   ```

Running readers switch to the restored version at their next
[version check](operations.md#reader-refresh).

### Find the publication ID

**The publication served now.** Its `publication_id` is in

- the output of `fyrr writer commit` and `fyrr reader check`,
- the [namespace report](http-api.md#namespace-report),
- the [metadata](mcp-tools.md#response-metadata) of a reader response in the default
  `structured` format.

Record it before a change that you may want to undo. A document write,
`fyrr writer serve` and `fyrr writer maintain` do not print it.

**An older publication.** No command prints its ID. Look at the manifests in storage, at
`<storage root>/namespaces/NAME/publications/PUBLICATION_ID.json`. The fields
`committed_at` and `sequence` say when each one was published. On local storage:

```sh
jq -r '[.committed_at, .sequence, .publication_id] | @tsv' \
  "$STORAGE_ROOT"/namespaces/NAME/publications/pub-*.json | sort
```

Do not take the one before the served one without a look:

- **It can hold the same documents.** Settings changes and maintenance steps are publications
  too.
- **It can lack good writes.** Several writes can share one publication, and a restore brings
  back or drops them together.

### What a restore brings back

| | After the restore |
| --- | --- |
| Documents | As they were in that publication |
| Who may read them | As it was in that publication |
| Settings, policy and identity of the namespace | Stay as they are |
| An attribute index switched off since then | Is dropped |
| An attribute index switched on since then | The next maintenance builds it |
| A string index of another [kind or analyzer](http-write.md#changing-the-schema) than the settings ask for | Serves until maintenance builds the one from the settings |

### When a restore fails

| Code | What it means | What to do |
| --- | --- | --- |
| `restore_horizon_expired` | The publication is older than `writer.purge_window`, or a file it needs is gone. Its manifest can still be there. | Choose another publication, or [copy a backup back](#copy-a-backup-back). |
| `restore_unsupported` | The namespace has connector sources or a retired source. | Sync the sources again, or [copy a backup back](#copy-a-backup-back). |
| `head_unrecoverable` | `writer restore --missing-head` cannot repair the namespace, for a reason listed [below](#when-the-publication-manifest-is-missing). | [Copy a backup back](#copy-a-backup-back) into a new storage. Without a backup, [create a fresh namespace](upgrades.md#switch-to-a-fresh-namespace) under a new name. |

fyrr checks that every file is there before it writes a version. The files are the data
and deletion files of the publication, and those of the indexes that the restore keeps.
Files of an index that you have switched off since are not needed. The
[CLI reference](cli.md#restore-failures) lists rarer causes.

### When the publication manifest is missing

The *serving head* is the object that names the served publication. If the manifest it
names is missing from storage, `writer status`, `writer verify` and `reader check` fail with
`storage_unavailable`. Repair it:

```sh
fyrr writer restore --missing-head
```

This works for connector and write API namespaces. If the manifest is not missing, the
command changes nothing and prints `{"restored":false}`.

- **No document goes back.** The command publishes the served version again and keeps every
  write in it, those of the write API included. The new publication follows the newest one
  whose history is still complete in storage.
- **Connector changes** made after that older publication are taken again by the next
  `writer commit`. It skips a change that the version already holds. It refuses the
  delete of a document that is already gone as `revision_conflict`, so the document
  stays deleted.
- **Multi-vector attributes:** the length of the longest list is not known afterwards.
  Searches of several vectors can then
  [reserve more memory](performance.md#lists-of-vectors-in-memory).

The command fails with `head_unrecoverable` when

- no publication with a complete history is left,
- a file of the served version is gone,
- a version was written after the served one, or
- a permission or member read is still waiting to be published after that older
  publication. The next commit could then publish an older right over a newer one.

fyrr checks this before it takes the namespace lease, the lock that one writer holds, and
then writes nothing. If the state changes between the check and the lease, it refuses
under the lease. It then writes only the lease itself.

## Backup and copy

```sh
fyrr --config prod.toml writer namespace copy --to-config backup.toml
```

The command copies the namespace of `prod.toml` into the `[storage]` of `backup.toml`. It
takes the one version that is served when it starts. The source is only read, so you can
write to it meanwhile.

### Copy step by step

1. Copy `prod.toml` to `backup.toml` and change `[storage]` to another bucket, region or
   directory. The new storage must not hold a namespace of this name.
2. Keep `namespace.name` and the value of `identity.hashing_key`. The stored reader hashes
   are made with both, so a copy cannot have another name. Another key fails with
   `hashing_key_mismatch` and writes nothing.
3. Keep every `[[sources]]` table, also of sources with `permissions = "fixed"`. Without
   its table, a `fixed` source keeps the `readers` that were published last, and nothing
   syncs it. For any other source that the file lacks, the copy waits behind the recovery
   gate. If the rights are synchronized, also keep `identity` and the encryption key
   complete. [What you need](#what-you-need) has the list.
4. Run the command. Run only one copy to a destination at a time.
5. Look at `recovery` in the output. If it is not `null`, the copy waits behind the
   [recovery gate](#recovering-synchronized-rights).
6. Check the copy:

   ```sh
   fyrr --config backup.toml writer verify
   fyrr --config backup.toml reader check
   ```

   Behind the gate, `reader check` can fail with `recovery_gate_closed`, because
   `identity.stdio_user` is not known yet. `writer verify` works there too.

### What the copy holds

The copy is a namespace of its own, and you can write to it. Point a reader or writer at
it with `backup.toml`.

| | In the copy |
| --- | --- |
| Documents of the copied version | Yes |
| Who may read them | `fixed` sources, stdio and API keys: as `backup.toml` says. A `fixed` source that it does not name keeps the published `readers`. Nobody reads one that it makes `sync` until its permissions have been read. Synchronized rights wait behind the [recovery gate](#recovering-synchronized-rights) |
| Earlier versions | No. `writer restore` reaches nothing older than the copied version |
| Where each connector stopped reading | No. Its sources are read again from their start |
| Credentials stored with `writer credential` | No. `credentials_not_copied` in the output counts them |
| Published [API keys](identity.md#identityapi_keys) | No. They belong to the storage root: run `writer keys` there |

### Make a nightly backup

A backup is a scheduled copy into a storage of its own. This script makes one every night and
keeps the seven newest.

1. Create a directory for the job and put `prod.toml` into it.
2. Add `backup.toml`: the same file with another `uri` that contains `DAY`, for example
   `s3://fyrr-backup/DAY`. The script replaces `DAY` with the date.
3. Run the script every night, with the variables that both files name:

```sh
#!/bin/sh
set -eu
name=docs                      # namespace.name in prod.toml
cd /srv/fyrr-backup            # holds prod.toml and backup.toml
mkdir -p nightly               # only this script writes here

day=$(date -u +%Y%m%d)
# Stops here if this day already has a backup.
(set -C; sed "s/DAY/$day/" backup.toml > "nightly/$day.toml")
fyrr --config prod.toml writer namespace copy --to-config "nightly/$day.toml"
echo "$day" >> nightly/completed

# Delete every completed backup except the newest seven.
head -n -7 nightly/completed > nightly/expired
while read -r old; do
  fyrr --config "nightly/$old.toml" writer namespace delete --delete-data "$name"
  sed -i "/^$old\$/d" nightly/completed
  rm "nightly/$old.toml"
done < nightly/expired
```

- **The script deletes only backups that it made itself.** It lists them in
  `nightly/completed`. Let nothing else write to the directory `nightly`.
- **When a copy fails,** the script stops and deletes nothing. It does not list that night, so
  delete by hand what an interrupted copy left. To try again on the same day, also delete
  `nightly/DAY.toml` of that day.
- **When a deletion fails,** the next night tries it again. Each deletion takes at least two
  minutes.

**Keep the configuration files and the values of both `identity` keys somewhere else
too.** They are not in the bucket. Without the same `hashing_key`, nobody can read the
documents of a backup.

**Do not give the bucket a lifecycle rule that expires current objects by age.** It would
remove files that a namespace still needs.

A copy transfers every file of the served version, and makes some more requests to check and
publish it. You pay for the requests and, between regions, for the transfer. To learn how long
your copies take, make one and look at `bytes` and `seconds` in its output.

### Copy a backup back

For task memory, [prepare the runner](#restore-task-memory-needs-v030) first.

1. Write `restored.toml`: your production file with a new `uri` in `[storage]`. To use the old
   one again, first [empty the original storage](#use-the-original-storage-again).
2. Copy with the backup as the source:

   ```sh
   fyrr --config nightly/DAY.toml writer namespace copy --to-config restored.toml
   ```

3. If you use `[writer.credentials]` for [stored credentials](cli.md#store-a-credential),
   store each one again:

   ```sh
   fyrr --config restored.toml writer credential --name NAME --from-env VARIABLE
   ```

4. If you use API keys and the storage is new, publish them:

   ```sh
   fyrr --config restored.toml writer keys
   ```

   **This replaces the keys of every namespace in that storage.** If it holds others,
   `restored.toml` must declare their keys too.
5. If `recovery` in the output of step 2 is not `null`, [open the gate](#open-the-gate).
6. **Bring the rights up to date. The backup gives access back to people who lost it since,
   and it brings deleted documents back.** The gate stops this only for synchronized rights.
   No check warns about it.

   - **API keys, stdio and `fixed` sources:** the copy has the `readers` of `restored.toml`.
     Check every one and publish what you change. Then read the sources again to find deleted
     documents:

     ```sh
     fyrr --config restored.toml writer commit
     fyrr --config restored.toml writer sync --kind content --kind reconcile
     fyrr --config restored.toml writer commit
     ```

     Without sources, the first command is enough.
   - **Write API:** start `writer serve` with `restored.toml`. Send every change of `readers`
     and every delete made since the backup again. No command lists them for you.
7. Check the result:

   ```sh
   fyrr --config restored.toml writer verify
   fyrr --config restored.toml reader check
   ```

8. Switch the readers and writers to `restored.toml`.

#### Use the original storage again

A copy needs a storage without a namespace of this name. So you delete the damaged one first.
**This cannot be undone.**

1. Stop the nightly script, so that it cannot delete the backup meanwhile.
2. Check that the backup can be copied back. Copy it to a temporary storage, and run
   `writer verify` on that copy. **Go on only if both succeed.** `writer verify` on the backup
   itself does not read the stored snapshots of permissions, members and directories.
3. Stop every writer of the damaged namespace.
4. Delete it. Without `--delete-data`, the command only prints what it would delete:

   ```sh
   fyrr --config prod.toml writer namespace delete --delete-data NAME
   ```

5. Follow the steps above, with `prod.toml` in place of `restored.toml`. The deletion keeps the
   published API keys, so leave out step 4.

### Restore task memory (needs v0.3.0)

Keep workers disconnected and stop writes. Follow the
[runner drill](../examples/software-factory/memory_proofs/README.md#restore-while-workers-are-disconnected)
with the current private SQLite journal kept independently of the backup.
Stop if it is missing or rolled back. Before switching storage, use
`begin_restore` to record the latest confirmed active findings, including
corrections. Keep unknown versions closed until verified or retired.
Use `correct_restore` offline to replace a mistaken list after verification.

Replay missing creations and corrections. Callers must retain withdrawals
across restarts until `withdrawn` confirms each ID. Retry unconfirmed requests
under the original assignment and author at the requested version after
replay, before running `purge_restored` to repeat deletes and verify the
remaining count and contents. Keep workers disconnected on any failure.

With the [memory administration example](../examples/software-factory/memory_admin/README.md),
keep the current review journal and copy inventory alongside the runner ledger.
Retry a lost withdrawal reply through `Admin.run` with the original job and
request. Before reconnecting, repeat the operator audit on the restored stores.
Check every review revision and its private approvals, even when the current
view is empty. A backup can bring those approvals back.

Recheck assignments and grants before reopening. A successful
purge verifies active records only. [Old files and copies](operations.md#what-a-delete-leaves-and-until-when)
have no guaranteed erasure time.

### When a copy fails

Run the same command again: it removes what an interrupted copy left and starts over.
`namespace_exists` means the target already holds a namespace of that name. Check
which one it is before you use or delete it.

| Code | What it means | What to do |
| --- | --- | --- |
| `copy_same_storage` | The target is the source's storage, contains it or lies inside it. Removing the outer one would remove both. | Put the copy beside the source. |
| `hashing_key_mismatch` | The two files have different values of `identity.hashing_key`, or the key differs from the published identity (needs v0.3.0). Nothing was written. | Use the source's original key in both files. |
| `namespace_exists` | The target already holds the namespace, for example from a copy that finished. | Use a new storage, or delete that namespace first. |
| `namespace_deleting` | A copy to this target was killed, and its claim lives for up to a minute. Or another copy is running. | Wait for a minute, or until the other copy ends. Then run the command again. |
| `copy_incomplete` | A file of the version is missing, for example because maintenance removed it. A version stays for at least one hour after a newer one serves. | Run the command again. It copies the version that is served then. |
| `authorization_unavailable` | The policy or the identity of the source is damaged, or its identity is missing. | Copy another backup. |
| `storage_unavailable` | One of the two storages failed. | Check the access to both, then run the command again. |
| `copy_source_unsupported` | The target file makes a synchronized source `fixed`, or its connector cannot read permissions or list documents. The error names the source. | Keep `permissions = "sync"` in the target file, and use a connector that can do both. |
| `encryption_key_missing` | The copy carries encrypted snapshots, and the target file has no `identity.encryption_key`. Nothing was written. | Add the key. |

The [CLI reference](cli.md#namespace-copy-failures) has every code.

### Change the encryption key

`identity.encryption_key` encrypts the snapshots of members and directories that fyrr
reads. To change it, copy the namespace and give the target file another key. The copy
opens the snapshots with the source's key and encrypts them again with the target's.

**Do not change the key in place.** A directory pull, a members read, `writer commit` or
`writer maintain` can then fail with `encryption_key_rotated` when it opens an existing
snapshot. A members read can still write a new snapshot with the new key. After that,
commits cannot go on with either key.

## Recovering synchronized rights

Rights are synchronized when a source has `permissions = "sync"` or when you use a
directory. A copy of such a namespace carries the rights as they were last read.
`rights_as_of` is the time of the oldest of these reads. Somebody may have lost access since
then.

The *recovery gate* protects against that. **The copy serves none of the carried rights
until fyrr has read them again after the copy.** It then serves the rights of today, not
those of the backup, and a reader who was removed after the backup does not get the
access back.

While the gate is closed:

- Only the [reader tokens](identity.md#reader-tokens) that the copy's configuration lists
  itself count: those in `identity.stdio_readers` and in the `readers` of API keys.
- The rows of a source that still waits are shown to nobody. They return when the
  permissions and `reconcile` reads of that source are published. `reconcile` lists all
  documents of the source, to find the deleted ones.
- A person whom only the carried rights knew is unknown to the copy.

Every copy of such a namespace starts behind the gate, a backup too. So does a copy whose
target file synchronizes rights. A copy made from a backup keeps its `rights_as_of` and
waits for the same reads.

### What you need

- **Both configuration files**, with the same `identity.hashing_key`.
- **`identity.encryption_key` in both files**, when the copy carries encrypted snapshots:
  the members a source read, or a directory. The two keys may differ.
- **Access to every synchronized source.** No copy holds stored credentials, so you store
  each one that `[writer.credentials]` of `restored.toml` maps. Do this whatever
  `credentials_not_copied` says: a copy of a backup prints `0`, because the backup had
  none.
- **The directory:**
  - Keycloak: the client credentials of the pull.
  - Snapshot file: a file that is [built after the copy](#snapshot-files).
  - SCIM: the identity provider, which must provision the copy again. That gives its
    groups [new reader tokens](identity.md#other-directory-providers).

fyrr refuses to load a target file without `identity.encryption_key` when the file has a
`permissions = "sync"` source, a snapshot or Keycloak directory, or
`[writer.serve.admin]`. The configuration error names the key, and nothing is written.

### Open the gate

Here `restored.toml` is the configuration of the new copy.

1. Store each credential that `[writer.credentials]` maps, if you have not done it yet:

   ```sh
   fyrr --config restored.toml writer credential --name NAME --from-env VARIABLE
   ```

2. See what is pending. `recovery.pending` lists each read with the
   [reason why it waits](#why-a-read-is-pending):

   ```sh
   fyrr --config restored.toml writer status
   ```

3. Read the rights of each source that `recovery.pending` names. Add `--kind members` if it
   lists that read:

   ```sh
   fyrr --config restored.toml writer sync SOURCE --kind permissions --kind reconcile
   ```

4. Read the directory, if you have one:

   | Directory | What to do |
   | --- | --- |
   | Keycloak or snapshot file | `fyrr --config restored.toml writer sync --directory` |
   | SCIM | Let the provider provision the copy. Then run `fyrr --config restored.toml writer namespace recovery confirm --directory` |

   For Keycloak, only a pull that starts after the copy counts. For SCIM, **check yourself
   that the provider has sent everybody** before you confirm. The command cannot know it. If
   nothing has arrived, it publishes an empty directory.

5. Publish what was read:

   ```sh
   fyrr --config restored.toml writer commit
   ```

6. Run `writer status` again. **The gate is open when the output has no `recovery` key.**
   Otherwise go back to step 2. `reader check` does not tell you: it can also pass while the
   gate is closed.
7. Run `reader check`, then point the readers and writers at the copy.

### Why a read is pending

| Reason | What it means | What to do |
| --- | --- | --- |
| `awaiting_read` | The read has not been made since the copy, or it is not committed. | Run the sync, then `writer commit`. |
| `awaiting_confirmation` | A SCIM directory waits for you. | Let the provider provision the copy, then run `writer namespace recovery confirm --directory`. |
| `kind_not_configured` | `restored.toml` has no `members` interval for the source, so the read never runs. | Add the interval. |
| `not_configured` | `restored.toml` lacks the source or the directory, so the read never comes. | Add it. |
| `not_sync` | `restored.toml` gives the source `permissions = "fixed"`, so the read never comes. | [See below](#a-source-that-is-not-synchronized). |
| `provider_unavailable` | The connector is not installed on this host, or fyrr refuses it. | Install it. `writer providers` shows its status. |
| `provider_lacks:KIND` | The connector does not make this kind of read. | The read never comes. See below this table. |
| `stale_snapshot` | The snapshot file is too old for this copy. | [Build it again](#snapshot-files) and pull it. |
| `snapshot_unverified` | `writer status` cannot check the snapshot file. `cause` says why. | [See below](#snapshot-files). |

If a read cannot come at all, you can
[accept the rights of the backup](#accept-the-rights-of-the-backup).

#### A source that is not synchronized

- **It was `sync` in the original:** set `permissions = "sync"` in `restored.toml`.
- **It was `fixed` in the original:** its `[[sources]]` table was missing, in the original too,
  and a writer of 0.2.0 dropped its published `readers`. Delete this copy, and make it again
  with the table in the file.

### Snapshot files

The snapshot file must be built after the copy. Another machine's clock may have written
its `built_at`, so fyrr adds a margin: `identity.directory.max_clock_skew`, 10 minutes by
default. `built_at` must be later than `built_after`, which is that margin plus the latest
of

- the time of the copy,
- its `rights_as_of`, and
- the directory that it carried.

`writer status` shows `built_after`. **Build the file after that time, then pull it.** A
file built after the copy but within the margin is stale too. fyrr publishes an older file,
such as one restored with the backup, but it does not open the gate.

`writer status` reads only a regular file. It reports `snapshot_unverified` for a FIFO, for
a missing file and for one that it cannot parse.

### Accept the rights of the backup

A source or directory may be gone for good, so that its reads will never come. You can then
open the gate with the rights that the copy carried.

> **This can give access back to people who have lost it.** It applies to every read that is
> still pending: whoever lost access at the source after `rights_as_of` keeps the access that
> the copy carried. That lasts until the next read of that source or directory. If it is gone
> for good, it lasts for good.

1. Make every read that can still come, as in [Open the gate](#open-the-gate).
2. **Publish them with `fyrr --config restored.toml writer commit`.** While a finished read
   waits for its commit, step 4 fails with `recovery_commit_required`.
3. Run `writer status`. `recovery.pending` must list only the reads that will never come. It
   must not list a source that was only `fixed` in the original:
   [copy it again with its table](#a-source-that-is-not-synchronized). Otherwise everybody it
   was indexed for can read it.
4. Accept the rights of the backup for those:

   ```sh
   fyrr --config restored.toml writer namespace recovery accept-backup-rights
   ```

The choice stays visible. `writer status` still shows `recovery`, with `rights_as_of`,
`accepted_at` and an empty `pending`. The gate is open.
