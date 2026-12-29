# Which tests could a helper change affect?

Run from the repository root with a full `fyrr` on PATH (needs v0.3.0).
The last test starts a temporary local deployment. If startup fails, check
that `fyrr --version` works and the binary includes the writer.

```sh
cd clients/python
uv run --locked pytest -qs ../../examples/software-factory/code_impact tests/test_factory_code_impact.py
```

The example finds both callers of `service::retry` and follows an alias to
`app::start`. The printed tuples give average precision over distinct files,
misses, false positives and UTF-8 excerpt bytes including repeated hops.
They exclude metadata and handles. The baselines use lexical search for
`retry` and fixed-string grep for `service::retry` on the same fixture.

Use [Build.run](test_impact.py) as a runner adapter. Supply [impact](__init__.py)
with fresh [SCIP inputs](../code_scip/README.md), current file grants and
reader records for the exact indexed bytes. Choose a project and SCIP symbol,
a definition site, approved files or a revision range with a trusted diff.
Each request visits up to 100 roots and follows up to 100 edges and links
in total, at most eight hops deep. Inspect `gaps` before relying on either view.
For changed files, callable definitions come first and local bindings are skipped.
`unresolved_calls` means some visible calls have no confirmed target, so the
caller list may be incomplete.

- `pre_edit` cites definitions and runner-linked constraints and decisions.
- `post_edit` explains incoming uses and lists test targets with excerpts.
  Supply import sites, test definitions and independent evidence links.
  Only a measured hit on the exact source site and test with matching source
  revision and build ID establishes coverage. A passing check alone leaves it unknown.

Reauthorize each `evidence_ref` before reading its window. The runner owns
execution, review and acceptance.
