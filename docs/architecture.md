# How fyrr works

> **In short**
>
> - fyrr copies documents from your services into one index. A **writer** fills the
>   index, and **readers** answer searches from it. Between them there is only a bucket
>   or a directory.
> - A search looks only at documents that the caller may read. A document they may not
>   read is never returned.
> - This page explains what happens between a sync and a search result. All other pages
>   use its [terms](#terms).

## The two halves

![fyrr architecture](assets/architecture.svg)

- The **writer** reads your sources, prepares their documents and publishes them. It
  needs the credentials of the sources.
- The **reader** answers agents over MCP or HTTP. It only reads from storage, and never
  sees a credential of a source.
- **Storage** is an S3 bucket, or a [local directory](configuration.md#local-storage)
  when everything runs on one machine.

The two halves never talk to each other. When you stop the writer, readers go on
answering from the last published version. Readers do not know about each other, so you
can add as many as you need.

There are two builds of `fyrr`. The full build does both jobs. The reader-only build
contains no writer and no Python.

## From a change to a search result

1. **Sync.** `fyrr writer sync` asks each source what changed. It checks the documents,
   turns their text into vectors and stores them as waiting batches. Readers do not see
   them yet.
2. **Commit.** `fyrr writer commit` publishes the waiting batches as a new version. A very
   large load becomes [several versions](limits.md#publication-groups), one after the
   other. Readers get a version whole or not at all, never half of a change.
3. **Serve.** Each reader looks for a new version every 30 seconds
   (`reader.version_check_interval`). It prepares the version in the background and
   switches to it between two requests. A request that is running finishes on the
   version it started with.

`fyrr writer serve` repeats the first two steps for you.

| What changes | When readers see it |
| --- | --- |
| A document is new or changed | After the next content sync and commit, when the reader has prepared the new version. With `permissions = "sync"`, fyrr may first have to [confirm who may read it](connectors/access.md#what-readers-see-when-something-changes) |
| A document is deleted at its source | After a sync that is sure it is gone, and a commit |
| Somebody loses access at the source | With `permissions = "sync"`: after the next sync of permissions and members and a commit, within two checks of the reader. With `"fixed"`: only when you edit `readers` |
| You edit `readers` in `fyrr.toml` | After you restart a running `fyrr writer serve` and commit, within two checks of the reader |

[The security model](security.md#revocation) explains the last two rows.

## Terms

The words you meet most often:

| Term | Meaning |
| --- | --- |
| namespace | One index: everything stored under one `namespace.name`. A configuration names one. Over HTTP, one deployment can [serve many](deployment.md#many-namespaces-behind-a-load-balancer). |
| source | One `[[sources]]` entry: a connector, what it reads (`scope`) and who may see it (`permissions`). |
| connector, provider | The program that reads one service, such as Slack. *Provider* is the general word: a directory provider supplies people and groups, an embeddings provider turns text into vectors. |
| reader token | The right to read as somebody: `usr:<id>` for a person, `grp:<id>` for a group. A document lists the tokens that may read it, and a person holds some. It is not a login token. |
| publication, version | What one commit published: the documents, the rights and the settings that belong together. It never changes afterwards. |
| quarantine | Where a document goes that fyrr cannot accept, for example because it is damaged or too large. With `permissions = "fixed"`, readers keep its last good version. With `sync`, that [depends on the connector](connectors/access.md#what-readers-see-when-something-changes). |
| `root_id`, `record_id` | The stable ID of a document within its source, and the ID of one piece of text in it. |
| directory | The list of people and their groups that fyrr uses, for example from Keycloak. |
| principal, canonical user | One person as fyrr knows them. Their login and their accounts at the sources are linked to it. |

Words about the inside of fyrr, which appear in messages, metrics and settings:

| Term | Meaning |
| --- | --- |
| serving head | The one small object in storage that names the current version. A commit replaces it in a single step. |
| envelope | A batch that a sync has prepared and that waits for the next commit. |
| cursor | The writer's bookmark in a source: where the next sync continues. |
| lease | The right to do one job, such as committing. One process at a time holds it, and it expires if the process dies. |
| committer | The writer process that holds the lease of the namespace and publishes. |
| pin | The version that one request reads from start to finish. |
| admission | The reader's check, at the start of a request, that it knows the caller and may serve its version. |
| mirror | The reader's local copy of the files it has read (`reader.mirror_path`). |
| manifest | The list of files that make up one version, with their sizes and digests. |
| incarnation | A random mark that a namespace gets when it is created. It tells a namespace from an earlier one with the same name. |
| lexical, dense | The two ways to search: by words, and by meaning. |
| Lance | The file format and search library that hold the text, the vectors and the indexes. |

## Publication

What the writer guarantees while it syncs and commits:

- **Sources do not disturb each other.** Every source runs in a worker process of its own.
  A lease for each source and kind of sync stops two workers from doing the same job.
- **An interrupted sync continues.** A batch is checked and embedded, then stored. Only
  after that does the source's cursor move. What was stored before an interruption is
  not lost.
- **One bad document does not stop a source.** It goes into quarantine, and the rest is
  published.
- **Only one writer commits at a time.** A second `fyrr writer commit` exits instead of
  waiting.
- **Rights come before content.** A commit publishes changes of permissions and group
  members first.
- **A commit takes effect in one step.** The writer uploads all files of a new version,
  then replaces the serving head with one conditional write. If somebody else changed the
  head in the meantime, the write fails with `head_cas_failed` and the writer stops.

Old versions stay in storage for `writer.purge_window`. You can
[restore](backup.md#restore) one if the namespace is written through the
[write API](http-write.md).

Every stored file states the version of its format. A build refuses a format it does not
know instead of guessing. [Compatibility](upgrades.md#compatibility) lists the promises
and the refusals.

### When a model refuses a text (needs v0.3.0)

A dense CSV, an embedded image or a long passage in Hebrew or Georgian can exceed
the model's token limit. After a `400`, `413` or `422`, the writer checks a short fixed
text. If that works, it tries the inputs separately. It halves a refused piece up
to three times, on UTF-8 boundaries, and averages the vectors of the parts. For
cosine search it scales the result to unit length. Record IDs and text stay the
same. Every call counts against `[embedding.spend]`.

A refusal of the check, or a `401`, `403` or `404` on an embedding request, stops the
sync. A document that still has a refused piece goes into quarantine.
`writer sync` and `writer status` count it as `embedding_text_refused`.
`writer sync --dry-run` makes no embedding calls, so it cannot predict these refusals.

The next scan reads the file again. The writer remembers refused inputs in its
[local vector cache](configuration.md#the-vector-cache) until eviction. To try the
same text again after the service changes, point `embedding.local_cache` at a fresh
private directory and scan again. Other vectors missing there cost calls too.

## Authorization

First the reader learns who is asking: the configured user over stdio, or the owner of
the [API key or login token](http-users.md) over HTTP. The published identity data says
which reader tokens this person holds. Storage never holds a token in plain text, only a
keyed hash of it (HMAC-SHA256 with `identity.hashing_key`).

Then every `search`, `fetch`, `list_filters` and `aggregate` passes three checks:

1. **Before the work: admission.** The reader refuses the request when it does not know
   the caller, or cannot be sure that its version and its rights are the current ones.
2. **During the work: the permission filter.** Both searches run only over rows that the
   caller may read. Other rows are never returned or counted. They only take part in the
   [word statistics](security.md#score-statistics) behind the scores. For a source with
   `permissions = "fixed"`, the filter uses the published `readers` list, so one commit
   applies an edit to every document.
3. **Before the answer: the final check.** If the reader learned about new rights while
   the request ran, it refuses the request. It does not answer under the old rights.

| The reader finds | The caller gets |
| --- | --- |
| Somebody who is not in the identity data, or who holds more than `identity.max_tokens_per_user` tokens | `authorization_unavailable` |
| Rights or identity data that are missing, damaged or from another namespace | `authorization_unavailable` |
| New rights, which it noticed while the request ran | `authorization_unavailable`. Ask again |
| Storage that it cannot read, or a version that has expired | `storage_unavailable`. Somebody who signed in over HTTP gets `authorization_unavailable` |
| A document that the caller may not read | The same empty result as for a document that does not exist |
| A [retired source](blocked-sources.md#retiring-and-purging-sources) | Results without it, and no message |

**How fresh are the rights?** A request uses what the last version check found, so it
costs no extra storage request. If that check is older than two intervals, the request
reads the serving head itself. A change of rights therefore takes effect at most two
intervals after it was published. When a document lost readers and a reader still
holds the version before that, it stops answering until the newer version is ready.

**Rights do not expire on their own.** The reader has no clock for them. It serves what
was published until something newer is published. So a loss of access at a source needs a
sync that reads it and a commit that publishes it. A change that happens while a sync is
running [can be missed until the next one](security.md#source-polling).

A namespace that is deleted and created again under the same name is a new namespace. A
reader that still holds the old one stops serving it at its next check and prepares the
new one.

## Retrieval

A `search` with a text query runs two searches over the rows that the caller may read:

- **By words** (lexical): a full-text search with BM25 scores.
- **By meaning** (dense): the query becomes a vector, and fyrr looks for the nearest
  vectors.

Then it makes one list:

1. It brings both scores to one scale and adds them, by default with equal weight.
2. It keeps one hit for each document, with an excerpt of up to 1200 characters around
   the words of the query.
3. It spreads the first places over the sources, so that one large source does not fill
   the top of the list.
4. If you configured a [reranker](tuning.md#namespacererank), a second model puts the
   documents in their final order. It sees only documents that the caller may read.

`fetch` then returns a whole document, or a part of it.

**Without vectors, search still works.** If `embedding.reader_live` is `false`, or the
embedding call fails, the reader answers from the words alone. The answer then says
`degraded: ["dense"]`.

**Some settings are fixed.** The weights, the text analyzer, the embedding model and the
settings of the vector index are recorded when a namespace is created. Every reader and
writer uses the recorded ones, [whatever its own file says](tuning.md#what-is-fixed), so
they always rank the same way. A reader refuses an index that does not match them, with
`incompatible_index`. [Namespace settings](tuning.md) explains them, and
[Search over HTTP](http-search.md) and [MCP tools](mcp-tools.md) list what a request can
ask for.

## Storage details

You need this section only when you look into the storage itself or wonder why the first
search of a reader is slower.

### Checksums

The manifest of a version names every file with its size and a SHA-256 digest. The digest
is the root of a tree over pages of 4 KiB, so one page can be checked as well as the whole
file. For a file over 1 MiB the writer also stores that tree beside the data, as a
[sidecar](operations.md#sidecars). Readers do not use sidecars yet.

### The mirror of a reader

A reader keeps what it has read in its mirror, up to `reader.mirror_max_bytes`:

- It copies a file of up to 2 MiB whole. From a larger file it takes only the pages of
  4 KiB that it needs, and checks each page before it uses it.
- When a request first needs the vector index of a new version, the reader copies the
  files of that index whole, if they fit into the free room. So the first search after a
  start or a large commit takes longer than the next ones.
- The first vector search of a person over HTTP also works out where in the index their
  documents are. For the stdio user this happens when the reader opens a version.
- A file whose size differs from the manifest is not used. The read fails, and the pages
  that were kept are dropped.

### Local storage

A `file://` directory holds the same objects as a bucket.
[Configuration](configuration.md#local-storage) says what the directory must fulfil.

- **Writes are atomic.** fyrr writes an object under `.fyrr-storage.stage.d/`, flushes it
  and then renames it. It reports success only after the directory is flushed too.
- **Every object carries its version** in an extended attribute. fyrr refuses an object
  without one, so copy the directory with its extended attributes.
- **Writers wait only for the same object.** If a process was stopped in the middle of
  replacing one, others wait up to five seconds for it. Then they fail with
  `storage_unavailable`, `head_cas_failed` or `sync_lease_lost`, depending on the job.
- **Leftovers clean themselves up.** Later writes and deletes remove the staged files of a
  killed writer. Maintenance and a purge of a source remove abandoned uploads that are
  older than ten minutes, except while a source is being synced.
- **A directory of an older build is refused** with `storage_root_old`, because that build
  could still write to it ([compatibility](upgrades.md#compatibility)).
