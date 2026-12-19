# Directory pulls and write latency

The scheduled Keycloak pull keeps the namespace lease from the start of
its read through publication. While the provider answers, the same service
can publish queued document writes under that lease. The lease still orders
pulls across processes, even when the most recent pull changes nothing.

The service polls the read first. Once the read ends, no new group starts.
A group in progress finishes before the pull uses the latest head to
publish rights. If a write loses the lease, the pull cannot publish over
the new holder. A stop cancels the read and lets a publication finish.
Manual commands, schema changes and maintenance still need their own lease.

To compare, run the two writes in `serve-directory-pull-writes` on local
storage with the same 4 s membership delay on `4bb6d0c4a` and on a build with
the shared lease, three trials per build, and time the configured namespace's
write, the other namespace's write and the service's storage requests. Both
builds must publish the same directory and documents. Not yet measured: the
earlier trials committed no results file.

## What makes a write wait

On `c8204fcd1`, run the local test-store build with the fixture from
`scripts/diff-vs-main.d/serve-directory-pull-writes.toml`. It runs
`writer serve --jobs 1` with maintenance off, one user and one group.
Compare zero delay with a 4 s delay on each membership request.

One second after service readiness, run `writer commit` and then
`writer sync --directory` in separate processes for the configured
namespace. Then send both document writes from the scenario concurrently.
Time each HTTP call from send to response.

Not yet measured: these single trials committed no results file. With the
delay, both CLI commands exit 75 and report `committer_busy` while the
configured namespace's write waits for the pull; without it, both exit 0.
Both writes return 200 either way.

Repeat with the pull alone. Time the interval between the successful head
writes that acquire and release the lease, and within it the membership page
and the count. The count follows the page to catch incomplete results, so
with a delay per request the pull holds the lease for at least two delays.
Running both together would lose the check after the page.

Different users already run concurrently. Increasing concurrency would put more load
on the provider without helping the one-user case. Measure page latency,
count latency and retries against the actual provider before changing the
read.

## Why comparing the snapshot is insufficient

Suppose the published directory has no grant for a user.

1. Process A reads a new grant and stalls.
2. The directory removes the grant. Process B sees the removal, finds no
   difference from the published state and returns `Unchanged`.
3. Process A resumes. If it can publish its old result, the grant reappears.

The stored snapshot digest and timestamp do not record B's read. A lock
on a separate object can expire between checking ownership and updating
the namespace head.

## Alternative considered for overlapping reads and writes

A pull could reserve its place by conditionally writing an expiring owner
ID and namespace incarnation into the head before reading. Other pulls,
including manual ones, would wait or fail while it is live. Every head
writer would have to preserve the reservation.

After reading, the pull would take the publication lease and check the
owner, expiry and incarnation again. The same conditional head write
that publishes or confirms an unchanged result would retire the
reservation. A stopped pull would release only its own reservation. After
a crash a successor could replace an expired reservation. A process
resuming with an old head could no longer publish over that change.

This would require a compatible rollout to all writers. It would also
leave a completed pull waiting behind an in-flight write. Sharing the
current lease within one process allows that overlap without a format
change.

Any replacement must test two processes with both changed and unchanged
newer reads, a pause past expiry, and a stop during read and publication.
Compare the final rights, revocation time and storage requests with main
under concurrent writes and maintenance.
