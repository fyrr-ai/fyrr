# Protocol checks

Run `scripts/ci --step="formal verification"` to check all five TLA+ models.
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

## Comparing Rust runs to the models

The [case manifest](../scripts/ci-cases.json) names the traces required from
six existing integration tests in both tiers. Each worker records fresh JSON
arrays in its own log directory. [The case runner](../scripts/ci-cases)
passes them to `everystate conform` with the same model and configuration
as the exhaustive check. This runs on the worker that owns the test, including
prebuilt shards. Cargo builds and ordinary test runs need no checker.

| Trace | Observations from Rust |
| --- | --- |
| Publication | Lease takeover, the new manifest's writer and epoch, the stale holder's result and the surviving head. A separate CAS test replaces the lease directly and compares object versions. |
| Recovery | A lost PUT response, another publication, a history cut and the HTTP outcome with and without a matching write key. The trace follows the accepted write of the group. |
| Revocation | Five MCP calls, including a failing call. The proxy observes the identity at admission and at output. The response must withhold the result after the change. |
| Purge | The first CLI process pauses after removing the head. Another takes over and fails export verification. The trace checks the changed fence version, the first process's refusal, the empty prefix after recovery and the new incarnation. |
| SyncReplay | The connector's logical positions, durable envelopes, published watermark and row readers through deletion, cursor loss and the return of the document. |

The fixture supplies the order of operations. The observations constrain
selected state variables. Unobserved variables can take any value allowed by
the model. Only Purge permits hidden steps, up to eleven for the final
takeover, entry check, waits, lists and two abstract batches. The trace
cannot establish the order of storage requests inside that command.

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
| [Revocation](Revocation.tla) | A pinned request discloses a row or a row-dependent error after the reader has observed a revoke, a missing head or a replacement. | [authorization](../crates/fyrr-reader/src/search/authorization.rs), [delivery](../crates/fyrr-reader/src/serve/request.rs), [row revocation](../crates/fyrr/tests/dense_path/incremental/rights.rs), [tool results and errors](../crates/fyrr/tests/dense_path/tools.rs) |
| [Purge](Purge.tla) | A cleanup releases its fence early, removes an object of the replacement or clears a newer fence. | [namespace lifecycle](../crates/fyrr-writer/src/commit/namespace.rs), [deletion tests](../crates/fyrr/tests/dense_path/namespace_delete.rs) |
| [SyncReplay](SyncReplay.tla) | A cursor outruns durable data, recovery skips a change or stalls, content passes a pending revoke, or replay restores pre-delete access. | [cursor recovery](../crates/fyrr-writer/src/sync_lease.rs), [chain classification](../crates/fyrr-writer/src/commit/chain.rs), [watermarks](../crates/fyrr/tests/dense_path/incremental/watermark.rs), [replay tests](../crates/fyrr/tests/dense_path/incremental/replay.rs) |

## Assumptions

- **Publication** has two writers, one restart with a fresh request, two
  attempts per request and one deletion and recreation. A unique version
  identifies the lease and its lineage. CAS is atomic. Expiry permits a
  takeover. A delayed PUT can still land until the version changes. Only
  the observer sees the durable commit record across deletions.
- **Recovery** follows one content write with a lost storage reply under a
  later lease. Up to three sequences can exist. A receipt represents an
  exact key and payload match. Mixed batches and receipt-only writes are
  outside this model.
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
- **SyncReplay** follows three logical changes of one document and one
  cursor loss. A replayable source supplies outstanding changes again.
  One permissions chain can break and heal. A grant after deletion is fresh
  by publication order. The connector must supply current permissions.

All models allow quiescence. Only SyncReplay checks eventual progress.
It assumes weak fairness of the next step and a finite number of faults.
These bounded checks complement the [Rust guarantees](../docs/guarantees.md).
They cannot establish that the implementation matches the model.
