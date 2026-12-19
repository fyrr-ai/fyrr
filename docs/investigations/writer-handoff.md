# Bounded API batch handoff

An API request and its committer share a process. Hand the prepared Arrow batch
to the namespace queue and keep it through retries. A connector still hands off
durable, digest-bound fragments across processes. Check both kinds of input
against the declared documents, then apply revisions and rights once. Return
rows to the committer, which writes each envelope separately. Combining files
across envelopes would change when a deleted document leaves retained versions.

Reserve at most 512 MiB of Arrow array memory per write service, independently
of HTTP body admission. Cap that budget at a quarter of worker memory and
half of the maximum commit group size. Charge retained buffers, including
slices, before the handoff. Never wait for bytes while an earlier request
can be waiting for this request to release them. When a batch does not fit, use the existing file
handoff. Keep the reservation with the queued write, even if its client times
out. This bounds additional retained arrays, not peak memory during preparation,
index construction or compaction.

The commit group limit counts Arrow array bytes for queued batches and file
bytes for staged fragments. Compression can make those sizes differ, so a
group may close earlier and require another publication under load.

If a schema change appends attributes while a batch waits, the committer
fills the new columns with nulls in table order, as a fragment scan does.

## Visibility and recovery

Keep the existing lease and head publication protocol. A write succeeds
only after publication. If the head response is lost, resolve the attempt from
history before replay. A crash before publication loses the volatile request
just as it did with an unstored API envelope. Clients still retry. The on-disk
format is unchanged.

Large batches and requests arriving while the budget is exhausted still need
the staged-file checks, rejection cleanup and unread-file handling. Removing
those paths would require a separate decision about backpressure or local
spill storage.

## Measurements from the full prototype

The comparison is of the combined prototype (including columnar application,
embedding scope isolation and scheduling changes) with `95f49b6147`, so it
does not isolate the effect of this handoff.

Run `scripts/bench-write --binary PATH --storage local --writes 8` with the
same build profile on each side: 128 dimensions, one row per write, no
maintenance during the measurement.

Not yet measured: the runs of both builds committed no results file, so the
requests per operation and write latencies are not published here.

The two storage budget tests cover warm writes with and without a condition.
Both fail on the base binary and pass with this change.
