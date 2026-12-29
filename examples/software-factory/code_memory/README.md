# Check a lesson against today's code (needs v0.3.0)

A rename can leave a payment rule intact. An edit to the check it relies
on can invalidate it. Replay both from the repository root with Git, uv
and the full `fyrr` binary on PATH.

```sh
cd clients/python
uv sync --locked
uv run --locked pytest tests/test_factory_code_memory.py
```

Expect one passing test per reader build. The full binary runs the writer
and the first reader. Set `FYRR_READER_BIN` to the reader-only binary or
put it at `../reader/fyrr` relative to the full binary's directory to run
the second pass. An empty override uses the same lookup.

From the repository root, `scripts/eval-retrieval --binary "$(command -v fyrr)"`
runs the same Git history with two workers. The fixture supplies compiler
identities, resolved references and spans. It checks direct lookup and
startup recall after a move, rename, behavior change, revert, duplicate
name, deletion and revocation. A 429 response or a reader write fails
the replay. Only this fixture disables background writer maintenance so
the evidence stays on one publication during review.

## Use the runner

1. Keep one `Memory` in the trusted owner process per [published source](../code_publication/).
   Serialize updates and reads. Map authenticated identities to private
   clients, including the owner under `owner_id`. Never expose the underlying
   [review store](../decisions/) or let a worker select its identity.
2. After publication call `update` with the branch, complete original bytes
   and a trusted build for that commit. Supply [qualified definitions](../code_symbols/)
   with UTF-8 byte ranges and signatures. Set `references_digest` to a
   digest of the compiler-resolved targets for each definition or file.
   Include import bindings so redirecting an alias changes the digest.
   Hash the empty set when there are no references. Missing resolution
   gives `unknown`. Keep an identity across moves
   only with independently verified continuity. Give a replacement a fresh
   identity, even with identical text. A file uses empty name and signature
   and its entire byte range. Pass `None` for incomplete compiler coverage
   or missing branch data. On error withhold results and retry the update.
3. Promote each review under a fresh topic, including the owner in its
   audience. Use the first scope path for the target, one symbol for a
   declaration, remaining paths for dependencies and check IDs for test
   paths. Include every relevant input. Call `bind(lesson, topic, review)`.
   Bind a superseding counterexample to the same lesson for an exception.
4. Use `lookup(reader, (path, qualified_name))` for a file and its hints or
   `recall(reader)` at startup. Only confirmed `current` or verified `moved`
   advice can be actionable. For `changed` or `removed`, review the suggested
   correction and evidence. Resolve `ambiguous` identities or restore
   missing evidence for `unknown`. Only the owner can `inspect` prior reviews
   while authorized. Discard each response after use.

Links live in memory. After a restart, create a new `Memory` and call
`replay(branch, files, build)` for each trusted historical snapshot in
order. Use the original bytes and matching build from your archive.
Call `bind` for the reviews approved at each snapshot. This checks current
permissions without republishing old code. Finish with `update` on the
current publication. Until that succeeds, reads return no results.
Never fall back to cached advice.
