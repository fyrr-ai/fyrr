# Review competing findings

See one rule with all its permitted sources, inspect conflicting branches
and recover the evidence for a past decision. Needs v0.3.0. From the repository
root with uv and the full `fyrr` on PATH, run the [replay](../../../clients/python/tests/test_factory_memory_review.py).

```sh
cd clients/python
uv sync --locked
uv run --locked pytest -qs tests/test_factory_memory_review.py
```

Expect `2 passed`. Two readers see different evidence for the same topic.
The restore test prints HTTP and storage counts. It runs again (`3 passed`)
when `FYRR_READER_BIN` points to a reader-only binary or the full binary
has a sibling build at `../reader/fyrr`.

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
   Use one exact `start` and `end` window per document. The set must fit
   [one fetch page](../../../docs/mcp-tools.md#long-documents) of at most
   five distinct documents and 64 KiB of text. Shorten the windows if needed.
2. Let authorized reviewers compare proposals with `view(topic, reader)`.
   A missing approval time means a proposal.
   Label links at submission as `contradiction`, `refinement`, `narrower_scope`
   or `replacement`. Only the human owner calls `review` with the returned ID
   and version. Confirm or amend against the current default branch.
   Each independent set of citations needs access for the owner and every
   intended reader. A missing, invalid or oversized passage excludes its
   whole set. Authorization and service errors abort the action.
   Confirm a replacement before superseding its predecessor. Pinning never
   grants access. Reject, supersede and withdraw permanently close that ID.
3. After a restart or `stale_edit`, authenticate the owner and call
   `inspect(topic, key, actor)` with the owner's reader ID. Compare `reviewed`
   and `pending` evidence before retrying with the returned `version`.
   Even if no evidence remains, the owner can still withdraw the finding.
4. For workers always supply `current=scope` and optionally `query=text` for search.
   Use only this result for summaries and references. Conflicts abstain.
   To explain a past answer, pass `as_of` in Unix seconds and its checkout.
   Every call checks the cited revisions with the reader's current grants.
   A view spanning publications returns no findings. On read failure
   withhold the answer and retry the lookup. Never serve a saved result.

Budget one owner read and one read per intended reader to confirm each
distinct citation set and audience. Each view of an approved set costs
one owner read for the approval and one worker read for the passages.
Owner inspection charges both reads to the owner. Keep topics small
enough for the owner's per-minute limit and a single publication.

## Restore offline

Disconnect workers and drain writes. Keep the **current** private SQLite
journal independently of the [namespace backup](../../../docs/backup.md).
An older journal can lack withdrawals and replacements. If the current
journal is missing or uncertain, keep access closed.

Restore into fresh storage with a new mirror. Reapply current source grants,
revisions and the owner's authoritative document list before serving reads.
Reopen the current journal and check versions with `inspect`. A missing
amendment stays hidden until the owner verifies the original sources and
approves the correction again. If the publication changes during an amendment
(`_Changed`), retry the whole review. Check each audience's `view` before reconnecting.
