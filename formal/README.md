# Protocol checks

Run `scripts/ci --step="formal verification"` to check all nine TLA+ models.
Quick and full CI run this step. On pull requests and merge groups it runs
in `quick-checks`, once outside the prebuilt test shards. The runner downloads
[Everystate](https://github.com/mattzcarey/everystate) into `target/tools/`
and verifies its SHA-256 against [the pins](../scripts/pins.env).

Each model has a normal configuration with `Fault = "none"`. The search
must finish with an empty queue. [The runner](../scripts/check-formal) then
injects one fault at a time and requires the expected exit code, property
name and a trace. Each negative check isolates one property so another
failure cannot mask it.

CI saves the JSON results in `formal/` under the run's log directory.
For a local run and the steps leading to a stale publication, use

```sh
scripts/check-formal
jq '.trace[] | {action, state}' target/formal/Publication.ignoreCAS.Durable.json
```

## Checking the scan-based connectors

[SourceScan](SourceScan.tla) checks the deletion decision shared by the
[scan-based providers](../connectors/src/fyrr_connectors/_snapshot.py).
The formal step runs [the Python fixture](../connectors/tests/test_snapshot.py)
in the environment prepared by `scripts/doctor`. It compares successful and
interrupted scans, emitted deletes and the final listing flag with the
model. Reversing the flag must produce a mismatch on each trace. The SDK
tests also enumerate failed, duplicated and reordered reads and restart
after every durable batch.

The [delegated access test](../connectors/tests/test_asana.py) checks
the production permission iterator against an independent intersection
of two readers' views with the primary and indexed document. Each of the
three accounts can return the same document, a redaction, no document or
a partial read on each pass. The 4,096 combinations cover reader isolation,
disagreement between passes and the revision attached to each grant.
The [Confluence test](../connectors/tests/test_confluence.py) covers
both permission outcomes on each pass for a matching, stale or missing
indexed revision. It also checks the request limit before any permission
call and skips checks for ineligible revisions.
These synthetic inputs do not verify a service's own access decisions.

## Comparing Rust runs to the models

The [case manifest](../scripts/ci-cases.json) names the traces required from
eight integration tests in both tiers. Each worker records fresh JSON
arrays in its own log directory. [The case runner](../scripts/ci-cases)
passes them to `everystate conform` with the same model and configuration
as the exhaustive check. This runs on the worker that owns the test, including
prebuilt shards. Cargo builds and ordinary test runs need no checker.

| Trace | Observations from Rust |
| --- | --- |
| Publication | Lease takeover, the new manifest's writer and epoch, the stale holder's result and the surviving head. A separate CAS test replaces the lease directly and compares object versions. |
| Recovery | A lost PUT response, another publication, a history cut and both HTTP outcomes. The accepted write can have a receipt. The rejected write has none. |
| BatchRecovery | Two skipped writes share a head update. The proxy loses the response. The trace records which receipts survive, both HTTP results and a retry after restart. One run mixes keyed and unkeyed writes. The other evicts only the first receipt. |
| NamespaceCopy | Two CLI processes pause at their final claim renewals. The clock advances past the first claim's expiry. The second takes over, the first stops without publishing or changing the claim, and the second publishes and releases it. |
| Revocation | Five MCP calls, including a failing call. The proxy observes the identity at admission and at output. The response must withhold the result after the change. |
| Purge | The first CLI process pauses after removing the head. Another takes over and fails export verification. The trace checks the changed fence version, the first process's refusal, the empty prefix after recovery and the new incarnation. |
| VerifiedAccess | Twelve observations of content, permission and maintenance operations, including a return to a previous revision. |
| SyncReplay | The connector's logical positions, durable envelopes, published watermark and row readers through deletion, cursor loss and the return of the document. |

The fixture supplies the order of operations. The observations constrain
selected state variables. Unobserved variables can take any value allowed by
the model. Purge permits up to eleven hidden steps for the final takeover,
entry check, waits, lists and two abstract batches. NamespaceCopy permits
two for the second copy's renewal and head PUT. The traces cannot establish
the order of storage requests inside those commands.

CI rejects missing or truncated traces and requires every observation to
match. It also changes the final outcome in a copy of each trace and requires
a mismatch at that step. This exercises the comparison without rebuilding
Rust. For a failure, inspect `*.json.result` beside the trace. To replay a
saved run without starting the application, use

```sh
scripts/check-formal --conform /path/to/traces-*/Publication.json
```

A matching finite trace shows that the model permits those observations.
It cannot prove equivalence, cover every interleaving or establish progress.

## Model boundaries

| Model | What a failure means | Implementation and executable checks |
| --- | --- | --- |
| [Publication](Publication.tla) | A superseded lease publishes, a confirmed write vanishes from the current history, a request publishes twice, or the writer replies or retries without evidence. | [LeaseGuard](../crates/fyrr-writer/src/lease.rs), [coordination tests](../crates/fyrr/tests/dense_path/coordination.rs) |
| [Recovery](Recovery.tla) | The writer credits another holder's publication, repeats an uncertain write after history pruning, or ignores a retained receipt. | [Tried::published and group](../crates/fyrr-writer/src/commit/direct.rs), [lost HTTP answers](../crates/fyrr/tests/dense_path/write_api/lost_answers.rs) |
| [BatchRecovery](BatchRecovery.tla) | A receipt confirms an unkeyed neighbour or an evicted write, recorded counts differ, or a retry can repeat a committed write. | [Tried::published](../crates/fyrr-writer/src/commit/direct.rs), [retry lookup](../crates/fyrr-writer/src/write_api/retry.rs), [HTTP batch tests](../crates/fyrr/tests/dense_path/write_api/lost_answers.rs) |
| [NamespaceCopy](NamespaceCopy.tla) | An expired copy overwrites or releases its successor's claim, publishes after takeover, or replaces a creator's head. | [CopyClaimGuard and publish_copied_head](../crates/fyrr-writer/src/commit/copy.rs), [copy tests](../crates/fyrr/tests/dense_path/namespace_copy.rs) |
| [Revocation](Revocation.tla) | A pinned request discloses a row or a row-dependent error after the reader has observed a revoke, a missing head or a replacement. | [authorization](../crates/fyrr-reader/src/search/authorization.rs), [delivery](../crates/fyrr-reader/src/serve/request.rs), [row revocation](../crates/fyrr/tests/dense_path/incremental/rights.rs), [tool results and errors](../crates/fyrr/tests/dense_path/tools.rs) |
| [Purge](Purge.tla) | A cleanup releases its fence early, removes an object of the replacement or clears a newer fence. | [namespace lifecycle](../crates/fyrr-writer/src/commit/namespace.rs), [deletion tests](../crates/fyrr/tests/dense_path/namespace_delete.rs) |
| [SourceScan](SourceScan.tla) | A provider deletes an ID or completes a listing after an incomplete scan, or deletes an ID that one of the two scans found. | [Snapshot](../connectors/src/fyrr_connectors/_snapshot.py), [scan and replay tests](../connectors/tests/test_snapshot.py) |
| [VerifiedAccess](VerifiedAccess.tla) | A permission check opens a different revision or a replacement inherits earlier readers. | [Row permissions](../crates/fyrr-writer/src/apply/row_state.rs), [writer trace](../crates/fyrr/tests/dense_path/incremental/replay.rs) |
| [SyncReplay](SyncReplay.tla) | A cursor outruns durable data, recovery skips a change or stalls, content passes a pending revoke, or replay restores pre-delete access. | [cursor recovery](../crates/fyrr-writer/src/sync_lease.rs), [chain classification](../crates/fyrr-writer/src/commit/chain.rs), [watermarks](../crates/fyrr/tests/dense_path/incremental/watermark.rs), [replay tests](../crates/fyrr/tests/dense_path/incremental/replay.rs) |

## Assumptions

- **Publication** has two writers, one restart with a fresh request, two
  attempts per request and one deletion and recreation. A unique version
  identifies the lease and its lineage. CAS is atomic. Expiry permits a
  takeover. A delayed PUT can still land until the version changes. Only
  the observer sees the durable commit record across deletions.
- **Recovery** follows one accepted and one rejected request in a content
  publication with a lost storage reply under a later lease. Up to three
  sequences can exist. A receipt proves only the matching key and payload.
- **BatchRecovery** covers the head-only case in one incarnation. Two
  requests were skipped. Keys are issued at generation zero. Slot one may
  instead hold another writer's response with different counts, a conflicting
  payload or another key. The model groups unrelated successes up to the
  16-receipt boundary and the two evictions. It classifies a client retry
  of the first request before execution. Requeued requests still go through
  normal validation.
- **NamespaceCopy** starts after staging and the deletion fence check.
  Two distinct holders race to renew the destination claim. A creator
  admitted earlier can still publish. Claim updates and releases are
  conditional on the holder's version. The model assumes a sent head PUT
  settles within the reserved third of the lease lifetime. It abstracts
  file transfer and debris cleanup, and does not model source permissions.
- **Revocation** separates storage publication, observation, pin switch and
  delivery. One request checks its grant at admission and hand-off. The
  model covers identity, row policy and key revocation. Observation latency
  and transport after hand-off are outside the check.
- **Purge** numbers up to three runs by their successful fence writes.
  Another run can take over between a write and the first check in `purge`.
  Each run must present its own write token. Using the version read at
  that check (`reread`) lets two runs delete under the same fence.
  Each takeover restarts the lease wait. The model requires both the
  token check and the wait before listing. Rust waits before checking.
  A batch can pause after its fence check; one checked against a replaced
  fence is sent or dropped before the new holder's wait ends, which stands
  for the half-interval deadline in `purge` and for a sent request settling
  within the other half. A second run that adopts the same fence (`adopt`),
  or a batch without that deadline (`noDeadline`), lets a delayed batch
  delete a replacement object. A request that storage applies later than
  half a lease interval after it was sent is outside the model.
- **VerifiedAccess** models one document, two revisions and one reader.
  Each complete check reads twice. A read reports the matching revision or
  zero for no access, and only what both report is granted. A failed check
  leaves the state unchanged. A deletion clears the current proof.
  Maintenance can discard unreadable text while retaining the revision for
  a fresh grant. The `losePurged` fault drops that grant and prevents a
  matching refetch from restoring access. The `keepPurgedGrant` fault
  restores a stale grant when an earlier revision returns after a
  replacement. The model assumes distinct revisions for different
  representations and a trustworthy credential binding. It does not model
  the comparison of all readers of the two reads, provider APIs, network
  errors or account ownership.
- **SourceScan** starts with two known IDs. Each scan can see either ID,
  repeat one or fail. Only an ID that two successful scans both miss is
  removed. The source can omit the same ID twice. The model does not
  assume that the upstream lists are accurate or atomic.
- **SyncReplay** follows three logical changes of one document and one
  cursor loss. A replayable source supplies outstanding changes again.
  One permissions chain can break and heal. A grant after deletion is fresh
  by publication order. The connector must supply current permissions.

All models allow quiescence. Only SyncReplay checks eventual progress.
It assumes weak fairness of the next step and a finite number of faults.
These bounded checks complement the [Rust guarantees](../docs/guarantees.md).
They cannot establish that the implementation matches the model.
