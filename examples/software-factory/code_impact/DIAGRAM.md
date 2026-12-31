# Which calls lead to the changed code?

Run the [Python example](test_diagram.py) from the repository root with a
full `fyrr` on PATH (needs v0.3.0). It starts an isolated local writer and
reader. Set `FYRR_READER_BIN` to choose another reader executable.

```sh
cd clients/python
uv run --locked pytest -qs ../../examples/software-factory/code_impact/test_diagram.py
```

The first tree asks for direct callers of the exact Rust symbol for
`service::retry`. A bare `retry` returns `unavailable`. The other definition
in `unrelated.rs` has its own identity.

```text
[1] service.rs "retry"
  <- confirmed_call [2] bridge.rs "retry" in [3] "rust-analyzer cargo bridge . forward()."
  <- confirmed_call [4] shop.rs "retry" in [5] "shop"
gaps unknown_coverage
```

The second tree starts from the approved change to `service.rs` and follows
two hops. The first branch shows how `app` imports `forward` and calls it as
`rerun`. Each arrow points to its parent.

```text
[1] service.rs "retry"
  <- confirmed_call [2] bridge.rs "retry" in [3] "rust-analyzer cargo bridge . forward()."
    <- import [4] app.rs "forward" in [5] "rust-analyzer cargo app . crate%2F"
    <- confirmed_call [6] app.rs "rerun" in [7] "rust-analyzer cargo app . start()."
  <- confirmed_call [8] shop.rs "retry" in [9] "shop"
```

The full output also includes the crate definition at offset zero and a
`reference` to that crate. Repeated numbers identify the same sites. The
[SCIP chain](../code_scip/README.md) supplies the three crates. The
[fixture](test_impact.py) supplies synthetic edges for the shop and
namesake controls. The diagram inherits those evidence classes. A test
association alone draws no arrow. Coverage stays unknown.

For each changed definition, the report shows one path per caller.
When the same function imports or references a target and then calls it,
the first confirmed call to that target supplies the evidence. The fanout
limit still counts uses in order. A later call can improve an existing
row without adding another caller or clearing the truncation warning.

For each request, the trusted runner checks current grants and source bytes,
runs [impact](__init__.py) with current build stamps and passes the result
directly to [diagram](diagram.py). Each number indexes `evidence` from one.
The example reopens all eleven sites with `fyrr context read`. After the
writer revokes access to the bridge, the affected reader sees only the
shop call. The other reader still sees both paths. Discard the report,
tree and handles after each request. The formatter cannot authorize saved
reports. Recheck access when opening evidence.

The tree allows 20 rows of definitions and uses, at most 19 arrows and
39 handles of up to 1024 ASCII bytes each. A site with an oversized handle
loses its entire branch. Labels use up to 64 characters before percent
encoding. Check `truncated`, `omitted_link` and the other report gaps before
drawing conclusions. A missing path cannot rule out impact.

This is a plain-text presentation in the trusted Python example. It adds
no CLI command, MCP tool, hosted renderer or runtime trace. It does not
generate sequence diagrams or infer calls through missing links.
