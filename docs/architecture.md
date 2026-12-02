# How fyrr works

> **In short**
>
> - fyrr has two halves, a writer and a reader, that share nothing but an S3
>   prefix or a local directory.
> - This page defines the terms the other pages use and explains publication,
>   authorization and retrieval.
> - Read it when you want to know what happens between a sync and a search
>   result.

![fyrr architecture](assets/architecture.svg)

fyrr has two halves that share nothing but an S3 prefix (`storage.uri`), or
on a single host a [local directory](configuration.md#local-storage):

- The **writer** (full build) runs connector providers, prepares their
  output and publishes it.
- The **reader** (reader-only build, or the full build) serves the published
  data over MCP. The reader-only build links no Python and no writer code;
  `scripts/check-reader-only` proves it in CI.

## Terms

| Term | Meaning |
| --- | --- |
| namespace | One deployment's data under `storage.uri`, named by `namespace.name`. Every writer and reader of a deployment uses the same namespace. |
| source | One `[[sources]]` entry: a connector type, what it syncs (`scope`) and how its readers are decided (`permissions`). |
| reader token | A user or group grant on a row: `usr:<id>` or `grp:<id>`. Stored only as an HMAC digest. Not to be confused with OIDC access tokens, which authenticate HTTP callers. |
| publication | One immutable, published version of the namespace: the Lance content plus the policy and identity it is served with. |
| serving head | The single control object that names the current publication, policy and identity. Each commit replaces it in one conditional write. |
| pin | The publication one request reads from start to finish. |
| envelope | A durable batch a sync has validated and embedded, waiting for the committer to publish it. |
| mirror | The reader's local cache of immutable published files (`reader.mirror_path`). |
| admission | The reader's check, at the start of every request, that the caller is known and the pinned publication may be served. |
| Lance | The table storage and retrieval engine used for published text, vectors and indexes. |
| `root_id` / `record_id` | A source's stable document ID / the ID of one text record within that document. |
| principal / canonical user | The deployment's user identity to which source accounts and authenticated subjects are linked. |
| committer | The writer holding the namespace lease while publishing prepared work. |
| incarnation | A new identity assigned when a namespace is created, distinguishing it from earlier namespaces at the same URI. |
| quarantine | Withholding an invalid document revision while retaining its last good published revision, if any. |
| provider | A connector provider reads source content and access rights; a directory provider supplies canonical users and groups; an embeddings or reranker provider processes text for retrieval. |

## Publication

1. **Sync.** `fyrr writer sync` runs each source in its own worker process
   under an expiring S3 lease per source and sync kind. Every batch is
   validated against the connector contract (Arrow schema, row rules, cursor
   chain, size bounds), embedded, and written as a durable envelope. The
   source's cursor advances only after its envelope is durable. An invalid
   or oversized document is quarantined and its last good revision stays
   visible.
2. **Commit.** `fyrr writer commit` takes the namespace lease, which lives
   in the serving head; a second committer exits instead of waiting. The
   committer publishes permission and membership changes before content,
   appends rows and index deltas to the Lance dataset, writes an immutable
   content manifest and replaces the serving head with one conditional
   write (compare-and-swap on the object version). A failed conditional
   write leaves the writer refusing to continue (`head_cas_failed`).
3. **Serve.** Each reader request pins one publication. Readers notice new
   publications in the background (`reader.version_check_interval`, 30 s,
   or `SIGHUP`) and switch between requests; in-flight requests keep their
   pin. Each request checks its grants against the serving head before it
   starts and before it answers, as the latest version check read it, so a
   published change of grants reaches a reader with its next version
   check, at the latest two intervals after it was published. A
   reader whose pin predates a published revocation it has seen stops
   serving until it has prepared the newer publication. Each namespace creation
   writes a new random incarnation into the serving head and every
   publication; a reader whose pin belongs to a namespace that was deleted
   and created again at the same storage URI stops serving when it next
   reads the head and prepares the new namespace's publication.

Published versions are retained for `writer.purge_window`; those of a
namespace written through the write API can be restored, see
[operations](operations.md#restore).

Every artifact carries a `major.minor` contract version, and a build refuses
another major than its own; [compatibility](operations.md#compatibility) says
which formats are promised and how a refusal is named. A publication whose indexes or
settings do not match the settings recorded in the namespace's policy artifact
is refused with `incompatible_index`. The exact formats are generated into
`schemas/` and `fixtures/`.

## Local storage

A `file://` root stores the same namespace objects and Lance dataset as S3.
Each write stages its object in `.fyrr-storage.stage.d/`, flushes it, gives
it its name with an atomic rename and flushes the directory before it
reports success. An object's version is a random 128-bit tag in an extended
attribute; an object without one is refused.

Writes to different objects never wait for each other. Creating an object
takes no lock. Replacing or removing one (the serving head, a lease, a
cursor) locks that object only for the comparison and the rename, never
while flushing. A process stopped inside that step blocks later changes to
that one object: they wait up to five seconds and then fail with
`storage_unavailable`, `head_cas_failed` or `sync_lease_lost`, depending on
the operation.

A reader can see an object before its writer has flushed the directory, so a
writer that publishes a reference to something it only observed flushes it
first. Lance uses an atomic create-exclusive link. Staging files of a killed
writer are removed by later writes and by every delete; a stopped writer
keeps its file. A root that an earlier build wrote holds
`.fyrr-storage.lock` or `.fyrr-storage.stage`; this build refuses it with
`storage_root_old`, since that build can still write there
([compatibility](operations.md#compatibility)). Maintenance and confirmed
source purge reap abandoned multipart uploads (`name#digits`), protecting
files younger than ten minutes and namespaces with live source leases, and
reaping nothing while a cursor does not parse, since it may hold a live lease;
purge plans count them as `namespace_staging_files`. Reader mirrors copy immutable files and preserve
in-flight pins across purge, bounded by `reader.mirror_max_bytes`. A data
or index file of up to 2 MiB is copied whole on its first read when the
mirror has room for it. A read of part of a
larger data or index file fetches only the 4 KiB pages it lacks and keeps
them with a digest of each page, checked once per process before the page is
served. A response whose size differs from the content manifest, or whose
ETag differs from the first, fails that read and drops the kept pages.
Version and transaction files are copied whole, and warming replaces pages
with the complete file. The first request of a publication that reads rows
opens the vector index, and the first search of an HTTP subject that probes it
builds the subject's partition map (that of the stdio user is built when the
reader opens a publication), which walks every partition of the index. The
opening first copies the files of the vector index whole, one request each instead of several per partition, when the
mirror has free room for them; it asks nothing for a file it has no room for,
and reads pages as before; the room is reserved before the request, so two
files that do not fit together are not both fetched. A copy whose size is not
the manifest's is not kept, and a complete copy of another length than the
manifest states is removed when it is read. The manifest also records the
SHA-256 of each file as the writer wrote it (`files[].digest`): a complete copy
whose bytes differ is not kept either, the read or the warming that downloads it
fails with `storage_unavailable`, and the reader reports no `warm_ready` for that
publication. Its pages are dropped, and a `.refused` mark in the mirror makes
every reader of it download the file whole again, never in pages, until the
recorded bytes are back. An object of another size than the manifest records is
refused the same way, also one larger than the mirror. A pinned file the mirror
has no room for is not read past it: warming reports the mirror full, and a read
fails with `storage_unavailable`. A copy is
bound to the digest it was checked against, so two publications that record
other bytes at one path (after a restore) never share it. A page read before
the complete file is first downloaded is checked only against the digest the
reader took when it fetched the page, not against the writer's, and a file
larger than `reader.mirror_max_bytes`, read from storage without being kept, is
not checked at all. A restore takes the files of the older publication back
with the digests recorded there, after it has read each file the served
publication does not record alike, and a copy keeps the source's digests and
checks the bytes it copied: a file that is gone or whose bytes changed since
refuses the restore (`restore_horizon_expired`) or the copy (`copy_incomplete`)
before either writes its head. The size of a pinned data file comes from the
content manifest, so asking for it reads nothing.

## Authorization

The writer replaces every reader token with an HMAC-SHA256 digest keyed by
`identity.hashing_key` before it is stored. A published *identity artifact*
maps each subject (the stdio user, or an OIDC subject over HTTP) to the
hashed reader tokens it holds.

Every `search`, `fetch`, `list_filters` and `aggregate` call passes three gates:

1. **Admission.** The reader checks the serving head, policy and
   identity. It checks the head its last version check read
   (`reader.version_check_interval`, 30 s), not a read of its own, so a
   warm request makes no storage request; a request reads the head itself
   only if that read is older than two intervals, which bounds how late
   a published change of grants takes effect. A malformed head, a head from another namespace, or missing or
   malformed policy or identity refuses with `authorization_unavailable`.
   An unreadable head or expired pin gives `storage_unavailable` on stdio.
   Admission also refuses a subject
   that is not in the identity artifact or holds more than
   `identity.max_tokens_per_user` reader tokens. A retired source is
   excluded silently. The reader has no clock: nothing it serves expires
   between publications.
2. **Permission predicate.** Lexical and dense candidates are generated under
   a filter on the row's hashed readers, so a row the caller may not read is
   never scored, counted or returned. For `permissions = "fixed"` sources
   the filter checks the readers in the current policy, not the stored rows.
   `aggregate`, `list_filters` and a listing (a `search` without a query)
   scan under this filter alone: they build neither the subject's set of rows
   nor its partition map. Over HTTP, a `fetch`, a search without a dense lane,
   of a named vector attribute or with `exact` builds the set of rows, and no
   partition map.
3. **Final check.** Before a result or error is returned, the reader checks
   the serving head again, as its latest version check read it. If the policy
   or identity it shows changed during the request, the
   request is refused rather than answered under the old grant.

Unknown and denied documents look the same to `fetch`: an empty result.
Source revocations require a successful sync that reads the changed rights
and a commit that publishes them; [in-run changes can be missed](security.md#source-polling).

## Retrieval

A `search` runs two candidate lanes over the permission-filtered rows:

- **lexical**: native full-text search (BM25) on the Lance `fts_idx` index;
- **dense**: IVF vector search on the query embedding. The query is embedded
  only after admission and only when `embedding.reader_live = true`;
  otherwise, or when the embedding call fails, the lexical lane answers
  alone and the response reports `degraded: ["dense"]`. Under a request
  filter, a small selection is scanned exactly and a large one is searched
  through the index ([tuning](tuning.md#dense-search-under-a-request-filter)).

The two score lists are normalized, fused (weight 0.5 lexical, 0.5 dense
by default) and grouped to one hit per document. A soft per-source cap
spreads the top of the list across sources; remaining slots may still come
from the same source. An optional reranker (`[namespace.rerank]`) reorders
the authorized documents. Excerpts are passages of up to 1200 codepoints
around the query terms (the tokens of the text index when the namespace has
an analyzer, stemming or folding); `fetch` returns whole documents or a window of one
record.

Fusion weights, analyzer settings, the embedding profile and the vector index
settings are recorded in the namespace's policy artifact when it is created and fixed for its life. Each version's manifest
records the settings it was built with, and a reader refuses a version that
differs from the policy, so readers and writers cannot disagree about ranking. The tuning keys are in
[tuning](tuning.md); the tool arguments and outputs are in
[MCP tools](mcp-tools.md).
