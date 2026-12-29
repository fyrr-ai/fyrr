# Retired and blocked sources

> **In short**
>
> - **To stop serving a source**, retire it. To delete its data too, purge it. Both are
>   final. Delete its `[[sources]]` block only afterwards.
> - **A blocked source** has lost part of its sync state. Readers keep the last published
>   documents and rights of it, and the other sources go on.
> - Most blocked sources recover with their next sync. The others must be purged and added
>   again under a new `id`.

| You want to | Read |
| --- | --- |
| Stop serving a source, or delete its data | [Retiring and purging sources](#retiring-and-purging-sources) |
| Know why `blocked_sources` is not empty | [Blocked sources](#blocked-sources) |
| Know who can still read a blocked source | [What readers see](#what-readers-see) |
| Look up an error code | [Codes and reasons](#codes-and-reasons) |
| Repair a blocked source | [Recover a blocked source](#recover-a-blocked-source) |

## Retiring and purging sources

| | Retire | Purge | Only delete the block |
| --- | --- | --- | --- |
| Command | `fyrr writer source retire SOURCE_ID` | `fyrr writer source purge SOURCE_ID --confirm` | None |
| Readers | Lose the source at their next version check | Lose the source at their next version check | **The last published readers of a `fixed` source keep reading it** |
| Stored data | Stays | Deleted | Stays |
| Can you undo it? | No | No | Yes, put the block back |
| Use it when | You must end access at once | You want the data gone, change `permissions`, or recover a blocked source | Never on its own |

Readers check for a new version every `reader.version_check_interval`. The
[security model](security.md#revocation) gives the longest delay.

### The commands, in order

**A purge deletes the documents of the source from fyrr, and neither a purge nor a
retirement can be undone.** The `id` stays retired for the life of the namespace. To
index the same content again, use a new `id`. A namespace can retire 1,024 sources, purged ones
included. One more fails with `retired_sources_full`, and you then need a new namespace.

1. Look at the plan. This command changes nothing. It prints how many rows, envelopes and
   cursors the purge would delete:

   ```sh
   fyrr writer source purge SOURCE_ID
   ```

2. Purge the source, or only retire it:

   ```sh
   fyrr writer source purge SOURCE_ID --confirm  # retires it and deletes its data
   fyrr writer source retire SOURCE_ID           # only stops serving it
   ```

   If a purge is interrupted, run it again. It continues where it stopped. You can also
   purge a source that you retired earlier.
3. Delete the `[[sources]]` block of the source, and restart `fyrr writer serve`.

While the block of a retired source is still in the file:

- `fyrr writer sync` reports `source_retired` for it and exits 1. The other sources sync.
- `fyrr writer status` warns `retired_source_configured` and lists the source in
  `retired_sources_configured`.

### What happens to storage

A purge deletes the rows of the source in a new version. It also deletes its waiting
batches ([envelopes](architecture.md#terms)) and its cursors.

Older versions still hold the text until maintenance deletes them.
[What a delete leaves](operations.md#what-a-delete-leaves-and-until-when) says how long
that takes. No reader is served the source from them. A copy you made earlier with
`fyrr writer namespace copy` keeps its own data.

### Why deleting the block is not enough

Without its block, a source is no longer synced, but it is not retired either:

- **With `permissions = "fixed"`**, the documents stay in the index, and the last published
  `readers` go on reading them. Nobody else can. Retire or purge the source before you
  delete its block. `fyrr writer status` warns `fixed_readers_kept` and lists the source in
  `kept_reader_sources`.
- **With `permissions = "sync"`**, the stored rights stop granting access at the next
  commit that applies the configuration, or when a changed directory is published. A
  directory sync that finds no change leaves the published rights in effect. If you put the
  block back, the stored rights apply again until the next permissions and members reads
  replace them.

Do not change the mode of a source: purge it and add it under a new `id`. From `sync` to
`fixed`, the stored rights stop granting access in the same way, and `readers` applies.
From `fixed` to `sync`, the last published `readers` apply until a complete permissions
read is committed. **Restart `fyrr writer serve` and stop every other sync that still has
the old file:** it could index new documents with the old `readers`. After that read,
nobody reads a document that the read does not name. Until then the source stays in
`kept_reader_sources`. **If its connector reads no permissions, that read never comes**
and the old `readers` stay: purge the source. `fyrr config check` warns about such a
connector.

If `fyrr writer status` warns
`unsynced_source_inputs`, a `sync` source was removed or switched without being retired.
Check the sources in `unsynced_sources` ([sources](configuration.md#sources)).

**A block that you deleted while fyrr 0.2.0 was running** left no published `readers` to keep.
The documents are then open to the readers they were indexed for, also to those you removed
from the list later, and no warning names the source. Do one of these:

- Put the block back with the `readers` you want, and run `fyrr writer commit`.
- Retire or purge the source.

**A source that you switched from `fixed` to `sync` while fyrr 0.2.0 was running** has the same
problem. Documents that its permissions reads never named are open to the readers they were
indexed for, and no warning names the source. An upgrade alone does not close them. Purge the
source and add it under a new `id`, or repeat the switch with every writer upgraded:

1. Set `permissions = "fixed"` with the `readers` you want for now, and run
   `fyrr writer commit`.
2. Set `permissions = "sync"` again, and run `fyrr writer commit`.
3. Run `fyrr writer sync SOURCE_ID --kind permissions`, then `fyrr writer commit`. From then
   on, nobody reads a document that this read does not name.

Restart a running `fyrr writer serve` after each change of the file.

## Blocked sources

fyrr keeps the sync state of each source in two kinds of objects:

- A **cursor** says how far the source has been read. There is one for each source and sync
  kind: `cursors/SOURCE_ID-KIND.json`.
- An **envelope** is one batch that waits for the commit: `envelopes/ID.json`. The ID
  starts with `env-SOURCE_ID-KIND-`. Each envelope names the one before it.

If one of them is missing or damaged, the writer cannot tell whether it would skip a
change, for example a removed right. It then blocks the source instead of guessing.

**Never delete, copy, edit or restore cursors and envelopes by hand.** An older copy of a
cursor can lose changes, revoked rights included
([details](#an-older-cursor-was-put-back)). The one exception is a
[damaged envelope](#a-damaged-envelope): you may put its original, unchanged object back.

### How to see it

- `fyrr writer status` lists the source in `blocked_sources`. Alert when this list is not
  empty. It also names a source that is no longer in your configuration.
- The same command and the committer log
  `telemetry chain=blocked source=SOURCE_ID kind=KIND` to stderr. The kind is `content`,
  `permissions`, `members` or `reconcile` (the full listing that finds deleted documents).
- For a damaged envelope it logs `telemetry envelope=unreadable id=ID`.
- The [metrics](operations.md#writer-metrics)
  `fyrr_writer_blocked_chain_observations_total{kind}` and
  `fyrr_writer_unreadable_envelope_reads_total` count these lines.

Some damage shows only later. A broken `members` or `reconcile` state is not listed until
an envelope of that kind waits. The same is true for a kind of which nothing was ever
published, as in a new source or a copied namespace.

### What readers see

Readers keep what was last published. The kind says what waits:

| Blocked kind | What waits | What goes on |
| --- | --- | --- |
| `content` | New and changed documents | Rights, members and listings |
| `reconcile` | Listings, so documents deleted at the source stay | Everything else |
| `permissions` | Permissions, content and listings | Members |
| `members` | Everything of the source, while a members envelope waits or is damaged | Nothing |

- **Lost rights stay in force.** While `permissions` or `members` waits, people who lost
  access at the source can still read its documents in fyrr. If access must end now,
  [retire the source](#retiring-and-purging-sources). Retiring is final.
- **New group members use the old rights.** While only `permissions` waits, a person who
  joins a group reads what the group could read by the last published permissions. This
  includes documents that the group has lost since.
- **Other sources are not affected.** Waiting content counts only toward the limit of its
  own source (`content_backpressure`, [`writer.commit`](reader-writer.md#writercommit)).

### Codes and reasons

The kinds are those of the `telemetry chain=blocked` line. The codes are errors of
`fyrr writer sync`, `commit` and `status`.

| Code or reason | What it means | What to do |
| --- | --- | --- |
| `kind=content`, cursor lost | fyrr no longer knows how far it read the content | Sync the source. It [reads all content again](#after-a-lost-content-cursor) |
| `kind=reconcile`, cursor lost | The same for the listing | Sync the source. The next listing reads every document again |
| `kind=members`, cursor lost | The same for the members | Sync the source. It stays blocked until one members read completes |
| `permission_cursor_lost` | The permissions cursor is lost. A new one could skip a revoked right | [Purge the source](#recover-a-blocked-source) |
| An envelope was deleted | A change that was read is gone | [Purge the source](#recover-a-blocked-source) |
| `cursor_invalid` | A cursor is damaged, or a build of [another major version](upgrades.md#compatibility) wrote it | Use the matching build. If the cursor is damaged, purge the source |
| `cursor_behind` | Somebody put back a cursor that is older than what is published | [Purge the source](#recover-a-blocked-source). Another copy put back by hand can lose changes too |
| `publication_invalid` | An [envelope is damaged](#a-damaged-envelope) | Put the original envelope back, or purge its source |
| `immutable_object_conflict` | A listing met an envelope that a lost or older cursor left behind | Sync again. Each failed read gets past one leftover |
| `committer_busy` | Another writer held the namespace lease when the sync needed to create a cursor or confirm pending GitLab group permissions | Retry after the other writer finishes or its lease expires |

### Recover a blocked source

1. Find the source and the kind:

   ```sh
   fyrr writer status    # stderr: telemetry chain=blocked source=SOURCE_ID kind=KIND
   ```

2. Read that kind again, then publish. This repairs a lost `content`, `reconcile` or
   `members` cursor. `fyrr writer serve` does it on its own when
   the kind is next due:

   ```sh
   fyrr writer sync SOURCE_ID --kind KIND && fyrr writer commit
   ```

3. Run `fyrr writer status` again. If the source is still in `blocked_sources`, look
   up the error of the sync [above](#codes-and-reasons). Some need only another sync, and a
   damaged envelope can be put back. **Purge the source only if nothing else helps. This
   deletes its documents from fyrr and cannot be undone:**

   ```sh
   fyrr writer source purge SOURCE_ID --confirm
   ```

4. **Only after a purge:** give the source a new `id` in its `[[sources]]` block, then sync and
   commit. It reads
   its content and rights from the start. Accounts of the form
   `usr:profile:SOURCE_ID:NAME` contain the `id`, so
   [connect them again](connectors/access.md#connect-accounts-to-people).

A permissions cursor that is lost before the first content was published is an exception.
If nothing waits of what it had read, the next permissions read starts over on its own.

### After a lost content cursor

The connector reads the source again from the start. This costs time and API requests but
loses nothing. Until that read is published, the content of the source waits.

A connector that replays an old log can bring a deleted document back. With
`permissions = "sync"` nobody can read it until a permissions read names its readers
([deletes and returns](connectors/authoring.md#deletes-and-returns)).

### An older cursor was put back

- **Older than what is published:** fyrr notices. Every read fails with `cursor_behind` and
  the source is blocked. Such a read adds no envelope and does not move the cursor.
- **Not older than what is published:** fyrr cannot notice. The reads made after the copy
  are lost, revoked rights included, until the connector reports those changes again.
- **A listing cursor** never deletes a document by mistake. Listings made after the copy do
  not count, and the next ones can fail with `immutable_object_conflict`.

### A damaged envelope

A damaged envelope usually blocks only its own source, and the other sources go on. The
content and permissions reads of its source fail until you put the original envelope back
or purge the source.

- **It can stop every source.** When no cursor leads to the envelope and no source is
  blocked, `fyrr writer commit` and `fyrr writer status` fail with `publication_invalid`
  **for every source**. Put the original back, or purge the source that the ID names.
- **The cursor is lost too:** fyrr cannot make a new cursor while a damaged envelope of the
  same source and kind is stored. The read fails with `publication_invalid`. A listing fails
  this way only after a listing of the source was published, or while the namespace lease is
  held.

A purge deletes every damaged envelope of the source. Retiring the source first is safe: the
other sources go on.

### Content that waits but is not blocked

- **A rejected read.** When the committer rejects a permissions or members read, the content
  of the source waits until a newer read is published. You need to do nothing: the worker
  reads again on its own.
- **A failed read.** Batches of content that were finished before the failure are
  published, and the next read goes on after them. Nothing else of the failed read is
  published: no unfinished batch, right, member or listing.
