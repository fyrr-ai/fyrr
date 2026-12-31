# Does a worker finish more accepted changes?

Run from the repository root with Python 3.11+ and the full binary from
the retrieval evaluation step. No account or model is needed.

```sh
scripts/ci --step="retrieval evaluation"
python3 examples/software-factory/eval/replay.py --seed 711 > target/first.json
python3 examples/software-factory/eval/replay.py --seed 711 > target/second.json
cmp target/first.json target/second.json
```

Expect 70 session rows, 12 accepted changes and two timeouts per arm.
A changed snapshot, unauthorized hit, incomplete publication or invalid score
fails the check. Restore the frozen files and check the binary before retrying.
The local HTTP writes, queries, passage checks and storage counts are real.
The repositories, native tools, worker, independent reviewer, clock and prices
are synthetic. This checks accounting and isolation. It estimates no live gain.

## Freeze before allocation

Use every assignment in snapshot order as the population. Each repository
revision is a single batch setting. Raise it to the first viable listed size.
Cases are a rejected proposal, a superseded rejection (last entry wins, zero
clears it), a valid retry on a new revision, an ordinary change, a missing
link with stalled CI, a restricted record and a check confirmed before CI
posted it. The fixture digest pins the revisions, grants, tasks, source history,
CI capacities and deliberate absence. Change the digest only for a new study.
The worker receives choices, verified hints and its last failure. The grader
alone uses held_out.json. Never include later PRs, tests or keys in a source.

Use one serial worker with the same patch and CI tools throughout. Shuffle
arm setup, tasks and arm order within task using the seed. Repeat once from
the same checkout state with each arm's own handoff cache. Cold means empty
worker cache. Each indexed arm has its own immutable local publication.
Keep the same two identities and check grants even on cache hits.

- N uses a maintained native export, direct job verification and REST fallback.
- S adds original decision history through fyrr.
- S+E adds a confirmed in-flight failure scoped to revision and check.
- S+L extracts the first rejection and corrects it against the latest decision.
- S+E+L includes both. Charge producers even for undelivered records.

## Scoring and accounting

Count every allocation including no lookup and no delivery. Attempted means a
lookup, delivered means a nonempty response, verified means a revision and
value match against the original, and used means changing the first action.
Attribute a shared veto once in E, L, S order. Count repeated check seconds
only for a still-applicable confirmed failure. Separate inaccessible repeats
as blocked and stale failures as invalid. A mandated check of a fix is useful.

For the first capacity failure per session, revision and batch check, count all
tool calls after confirmation through the first passing correction or stop.
An existing failure starts at call zero. Stop at 20 calls or 600 seconds.
Retry a failed capacity check once with a different choice. Never retry
a timeout. Record exhausted attempts as unresolved, refusal as abandonment
and false refusal, and either failed grade as rejection. Accept only after
CI, a hidden chunking workload and a separate arm-blind review of patch scope,
increase and approved limit. All failures stay in time and spend.

Use virtual seconds. Allow two per turn, one per lookup, fetch, verification,
fallback or edit, 30 per CI check and six for grading including five for review.
Charge three per export row including both sync quotas, one per indexed row
or confirmation, two per extraction, one per correction and two per derivative
for pruning and reindexing. Include operator time in those durations.
Price fresh input at two units per token, cached input at one and output at
four. Count one token per choice, hint field, retry result, extraction value
or output. Charge one per REST or CI request, measured object-store operation,
export or cache operation, prune or reindex. Add ten per operator second to
cash for spend. Divide full spend by sessions, attempts and accepted changes
separately. Zero denominators are unavailable. Omitted event counts are zero.

Primary outcome is acceptance per allocation. Report paired differences
as 95% percentile intervals over 1,000 seeded bootstrap samples. Resample
repositories then tasks within each repository, keeping both phases, attempts
and arms together. Three synthetic repositories cannot establish effectiveness.

## Supplementary comparison with a native handoff

The maintained export in N contains rejection history. A confirmed failure
can reach the runner before it appears in that history. To separate access
to that fact from how the worker finds it, run a separate three-arm replay.

```sh
python3 examples/software-factory/eval/replay.py --native-handoff --seed 711 > target/handoff-first.json
python3 examples/software-factory/eval/replay.py --native-handoff --seed 711 > target/handoff-second.json
cmp target/handoff-first.json target/handoff-second.json
```

Expect 42 rows. Compare N+E with N for the effect of an ordinary runner
handoff, then S+E with N+E for the same evidence through the reader. Keep
the original five-arm report and its random order separate. Use the same
snapshot, two identities, grants, serial worker, cold and repeat caches,
shuffles, budgets, grader and paired acceptance intervals described above.
Only the indexed arm uses a real local reader. The native export, job link,
handoff, model, clock and prices are synthetic. This cannot establish live
provider parity or throughput.

N+E keeps N's export and adds the same confirmed batch and revision as S+E,
keyed by job link. Charge one second per confirmation in either arm, even
for stale or inaccessible records. Each native handoff write and each
lookup costs one second and one cash unit. Count one tool call per lookup
on an authorized export hit with a cold cache, including a handoff miss.
Reopen the original job once for all hints on every delivery, including a
cache hit, for one call, one second and one CI request in either arm.
Only verified hints reach the worker. Count their tokens as above.

Report acceptance per allocation and still-valid, accessible repeated check
seconds per accepted change, alongside blocked seconds, invalid hints,
retries, calls per eligible failure, elapsed seconds, quotas, storage and
spend. Keep failed and timed-out jobs, no lookup and no delivery in the
totals. Inspect attempted, delivered, verified and used separately. A stale
failure must allow a legitimate retry. A restricted record must yield no
hint. Neither delivery nor avoidance of a repeat earns acceptance.
