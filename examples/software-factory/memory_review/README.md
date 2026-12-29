# Review competing findings

See one rule with all its permitted sources, inspect conflicting branches
and recover the evidence for a past decision. Needs v0.3.0. From the repository
root with uv and the full `fyrr` on PATH, run the [replay](../../../clients/python/tests/test_factory_memory_review.py).

```sh
cd clients/python
uv sync --locked
uv run --locked pytest tests/test_factory_memory_review.py
```

Expect `1 passed`. Two readers see different evidence for the same topic.

## Use the journal

Keep one private SQLite file per repository beside the trusted runner from
[task memory](../task_memory/README.md). Keep it across restarts, including
withdrawals. Configure [Decisions](../decisions/README.md), reserve
`review/memory/` for the journal and construct `Journal(book, database)`.
Only the runner selects identities, checkout, audience, topics and relations.
Keep receipts, the database and owner access away from workers and models.

1. Call `submit` with a stable retry key per author and Unix validity interval
   `[valid_from, valid_until)`. Group related claims by topic. The exact scope,
   claim and replacement condition identify a rule. Each submission must
   independently support it. Cite **all** required passages together.
2. Inspect `view(topic, reader)`. A missing approval time means a proposal.
   Label links at submission as `contradiction`, `refinement`, `narrower_scope`
   or `replacement`. Only the human owner calls `review` with the returned ID
   and version. Confirm or amend against the current default branch. Confirm
   a replacement before superseding its predecessor. Pinning never grants
   access. Reject, supersede and withdraw permanently close that ID.
3. For recall supply `current=scope` and optionally `query=text` for search.
   Use only this result for summaries and references. Conflicts abstain.
   To explain a past answer, pass `as_of` in Unix seconds and its checkout.
   Every call checks the cited revisions with the reader's current grants.
   On `stale_edit`, inspect again before retrying. On read failure withhold
   the answer and retry the lookup. Never serve a saved result.
