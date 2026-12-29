# Follow references in a small build

This offline example checks which definition a call names. Run from the repository root.

```sh
cd connectors
uv run --locked --all-extras --with tree-sitter==0.27.0 --with tree-sitter-rust==0.24.2 \
  --with tree-sitter-typescript==0.23.2 pytest -q ../examples/software-factory/code_scip
```

The six tests use real SCIP protobufs. The Rust fixtures come from rust-analyzer
1.100.1 with the adjacent project manifests. For `b.scip` only the import in
`src/lib.rs` changes to `use b::retry as rerun;`. The chain splits one build
by crate to model three separately authorized repositories. The TypeScript
excerpt retains the file, constructor, transport and timeout symbols from
scip-typescript 0.6.2 on `clients/typescript` at `94fd1698d`. If the client
changes, regenerate the excerpt and source digest together in an approved build.
All fixtures omit machine paths.

- **Syntax** costs one local Tree-sitter parse per file. A possible invocation has
  a byte span but no verified target. No compiler or service runs here.
- **Compiler evidence** costs an isolated build plus hashing and decoding.
  Supply `load` with immutable sources and a trusted manifest binding the build
  stamp, source SHA-256 digests and artifact SHA-256 to the approved bytes.
  Include the full dependency closure in the stamp and pin cross-project builds.
  A direct call needs a unique SCIP function definition and matching syntax.
  Taking a function value is a reference. Methods and indirect calls stay uncertain.
  Invalid input raises `ValueError`. Omit the artifact for syntax alone.
- **Traversal** rebuilds a filtered view per request with current branch heads
  and file grants. Discard it after the request. Missing or stale pins suppress
  compiler evidence. Coverage counts parsed and confirmed calls separately.
  `matched` only compares supplied snapshots. Publication and live invalidation
  are outside this example.

Each project fits in 256 files, 1 MiB of source and 1 MiB of packed-range SCIP.
A view accepts 32 projects. A walk scans visible edges per visited definition,
up to eight hops and 100 results.
