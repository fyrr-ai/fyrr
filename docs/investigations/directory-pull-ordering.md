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

With the same 4 s membership delay on both builds, the configured
namespace's HTTP write took 7.01–7.03 s on `4bb6d0c4a` and 0.19–0.21 s
with the shared lease. The other namespace's write took 0.19–0.25 s
across both builds. These were three trials per build on local storage
with the two writes in `serve-directory-pull-writes`. The service made
377 storage requests instead of 383, including four head writes instead
of six. Both builds published the same directory and documents.

## What makes a write wait

On `c8204fcd1`, run the local test-store build with the fixture from
`scripts/diff-vs-main.d/serve-directory-pull-writes.toml`. It runs
`writer serve --jobs 1` with maintenance off, one user and one group.
Compare zero delay with a 4 s delay on each membership request.

One second after service readiness, run `writer commit` and then
`writer sync --directory` in separate processes for the configured
namespace. Then send both document writes from the scenario concurrently.
Time each HTTP call from send to response.

| Delay per request | Commit exit | Sync exit | Write to configured namespace | Write to other namespace |
| --- | ---: | ---: | ---: | ---: |
| None | 0 | 0 | 0.88 s | 0.92 s |
| 4 s | 75 | 75 | 7.38 s | 0.63 s |

Both writes returned 200 in both trials. With the delay, both CLI commands
reported `committer_busy`. These are single trials with an artificial delay.

Repeat with the pull alone. Time the interval between the successful head
writes that acquire and release the lease. With no delay it took 102 ms.
With the delay it took 8.075 s, of which the membership page took 4.000 s
and the count took 4.001 s. The count follows the page to catch incomplete
results. Running both together would lose the check after the page.

Different users already run concurrently. At 250 ms per request, one user
took 0.583 s, sixteen took 0.616 s and seventeen took 1.088 s. Increasing
concurrency would put more load on the provider without helping the
one-user case. Measure page latency, count latency and retries against the
actual provider before changing the read.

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
