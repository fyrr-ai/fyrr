# Fuzz targets

Coverage-guided fuzzing ([libFuzzer] through [cargo-fuzz]) of the parsers that
take untrusted bytes or text. This directory is its own Cargo workspace: the
root workspace excludes it, `scripts/ci` does not build it, and it needs a
nightly toolchain, which the pinned stable one in `rust-toolchain.toml` is not.

Each target asserts a property, not only that nothing panics:

| Target | Input | Property |
| --- | --- | --- |
| `config_parse` | Configuration text (`fyrr_core::config::parse`, `validate`, `missing_secrets`, `effective_values`) | A parsed configuration writes back to TOML that parses to the same configuration; no issue quotes a string value of the file. |
| `filter_sql` | The JSON `filter` of a search (`Filter`, `fyrr_reader::filter_sql`) | A parsed filter writes back to JSON that parses to the same tree; the SQL of every accepted filter parses, optimizes and plans with Lance's planner; a comparison of a string attribute with a text answers as documented on a row that holds that text. |
| `ipc_decode` | Arrow IPC stream bytes from a provider host (`python/ipc.rs`) | An accepted stream is one batch of the contract's schema within the row bound, with valid arrays; the decode allocates at most a fixed 8 MiB beyond the frame's size. |
| `wire_frame` | Provider-host frames (`python/wire.rs`), delivered in pieces with interrupted reads | The result is exactly what the frame format says of the bytes; a frame read writes back to the bytes it took. |
| `connector_batch` | Connector batch and cursor documents (`parse_contract`) | An accepted document writes back to a document that parses to the same value; no refusal quotes a string value of the document. |
| `document_changes_schema` | Edits of the contract's Arrow schema (structured input through `arbitrary`) | `check_document_changes_schema` accepts exactly what its documentation allows. |
| `write_body` | The body of a write API request (`write_api.rs`, the checks that read no storage) | It is accepted or refused with a 4xx status, never a server error. |
| `reader_call` | Bodies of the reader's JSON routes and MCP tool arguments (`http.rs`, `serve/mcp.rs`) | The parse answers a call or `invalid_argument`, never another error. |

Private parsers are reached through `fuzzing` modules that exist only under
`--cfg fuzzing`, which `cargo fuzz` sets; no other build compiles them.

## Known findings

- `connector_batch`: a section vector element beyond the `f32` range (such as
  `1e47`) parses to an infinity, which `DocumentChange::validate` accepts
  although the field documents finite elements, and `write_contract` writes it
  as `null`, which no longer parses. A content batch's header carries no
  changes in production (its rows travel as Arrow), so the target skips such
  documents until the contract refuses them.

## Install

```sh
export PATH="$HOME/.cargo/bin:$PATH"
rustup toolchain install nightly --profile minimal
cargo install cargo-fuzz --locked
```

## Run

From this directory. The first directory after the target name is the
working corpus, which libFuzzer writes to; the others are read-only seeds.

```sh
cd fuzz
cargo +nightly fuzz build                       # every target
cargo +nightly fuzz run filter_sql corpus/filter_sql seeds/filter_sql
```

For a bounded run, here 10 minutes on four processes:

```sh
cargo +nightly fuzz run ipc_decode corpus/ipc_decode seeds/ipc_decode -- \
  -max_total_time=600 -rss_limit_mb=2048 -max_len=65536 -fork=4
```

The golden contract documents and the example configuration are seeds too:

```sh
cargo +nightly fuzz run connector_batch corpus/connector_batch \
  ../fixtures/contracts/connector-batch ../fixtures/contracts/connector-cursor \
  ../fixtures/contracts/compat -- -max_total_time=600
cargo +nightly fuzz run config_parse corpus/config_parse seeds/config_parse ../config -- \
  -max_total_time=600
```

`document_changes_schema` takes structured input and needs no seeds.

## Crashes

A failing input is written to `artifacts/<target>/crash-<sha1>` (or `oom-`,
`timeout-`, `leak-`). Reproduce, minimize and print it:

```sh
cargo +nightly fuzz run filter_sql artifacts/filter_sql/crash-<sha1>
cargo +nightly fuzz tmin filter_sql artifacts/filter_sql/crash-<sha1>
cargo +nightly fuzz fmt document_changes_schema artifacts/document_changes_schema/crash-<sha1>
```

Fix a real defect at its root and add the minimized input as a regression
test in the normal suite, next to the parser's own tests. `corpus/`,
`artifacts/` and `coverage/` are not committed; `seeds/` stays small.

[libFuzzer]: https://llvm.org/docs/LibFuzzer.html
[cargo-fuzz]: https://github.com/rust-fuzz/cargo-fuzz
