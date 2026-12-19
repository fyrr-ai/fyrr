# `Config` for the process and for one namespace

Design note for #1087. The owner decided on 2026-12-09:

- The change is made together with #892 on the writer and #1064 on the reader.
- It comes after `config.rs` is split (#1084) and when no open writer branch is in its way.

This note changes no code. Counts and lines are of `0fe378ed`.

## Today

`Config` (`crates/fyrr-core/src/config.rs:125`) is the configuration file. Its `[namespace]` section does two jobs:

- It names the namespace the process is configured for (`namespace.name`).
- It holds the defaults for a namespace that is created.

A namespace that exists keeps its settings in its policy artifact as `NamespaceSettings` (`crates/fyrr-core/src/publication.rs:37`): the `[namespace]` settings, the embedding identity and the reranker's settings.

Code that works on one namespace builds a whole `Config` for it, in one of two ways:

- `Config::with_settings` (`config.rs:1299`) clones the file and lays the namespace's policy settings over it. There are 10 calls outside tests:
  - reader: `reader/open.rs:155`, `storage/control.rs:202`;
  - writer: `commit.rs:248`, `commit/copy.rs:122`, `commit/direct.rs:551`, `commit/group/schema.rs:65`, `maintenance.rs:398`, `python/prepared.rs:130`, `sweep.rs:111`, `write_api/execute.rs:199`.
- `write_api::named` (`crates/fyrr-writer/src/write_api.rs:78`) clones the file and sets the name. There are 5 calls outside tests: `admin.rs:159`, `serve/namespace.rs:424` (each turn), `serve/namespace.rs:495` (each round, per namespace), `sweep.rs:65`, `write_api.rs:466` (each write request).

A write request clones the file twice before its publication: `write_api.rs:466` and `write_api/execute.rs:199`. Its publication clones it again for each namespace in the round (`commit/direct.rs:551`).

The cost that matters is not run time: `with_settings` is a clone and an overlay, and its bench in `docs/investigations/contract-load.md` has not yet been measured with a committed result. The cost is in reading and changing the code:

- A function that needs one namespace takes the whole file, so its signature does not say what it reads.
- No type says which keys can differ between namespaces.

The reader has made the split by hand already. `PreparedReader` holds the namespace's `config` and the `process_config` it was laid over (`crates/fyrr-reader/src/search.rs:111-113`), both built in `reader/open.rs:151-156`.

## Which keys belong to whom

| keys | belong to | today |
|---|---|---|
| `namespace.name` | the namespace | The file's names the configured namespace; `named` replaces it for any other. |
| `namespace.*` settings (`retrieval`, `fts_positions`, `analyzer`, `dense_*`, `attributes`, `attribute_indexes`, `vectors`, `write_api`) | the namespace | The file's are the defaults for a creation; the policy's are in force (`with_settings`). |
| `namespace.rerank.{model, candidates, weight, text_chars}` | the namespace | As above. |
| `namespace.rerank.{endpoint, api_key, deadline, spend_limit_microusd, max_call_cost_microusd}` | the process | `with_settings` keeps them, and refuses a namespace with a reranker when the file has none. |
| `embedding.{model, dimensions, send_dimensions, roles}` | the namespace | The file's are the defaults for a creation; the policy's embedding identity is in force. |
| `embedding.{endpoint, api_key, batch_size, timeout, spend, local_cache, reader_live}` | the process | |
| `storage.*`, `identity.*`, `reader.*`, `writer.*` | the process | `identity.directory` is pulled for the configured namespace only. |
| `sources` | the process | They write the configured namespace. A namespace of the write API inherits them through `named`, and `commit/direct.rs:548` refuses its writes when they are not empty. |

`schemas/config.schema.json` has 108 leaf keys, 31 of them under `namespace`. They are counted along `properties` with each `$ref` resolved; an array or a map counts as one leaf. #1087 counted 123 by another rule.

## What functions read

The counts are of functions outside test modules and test files that take `&Config`. A script reads each function's body:

- **direct reads:** `config.<field>` accesses. A key that belongs to the namespace, by the table above, counts as namespace. Each other field counts as process.
- **transitive needs:** the needs of the functions it passes `config` to, resolved by name until nothing changes.

Resolution by name merges functions of the same name, and a call through a closure or a trait is missed. The counts are estimates, not exact.

| crate | functions | direct: namespace only | process only | both | passes it on only | unused |
|---|---|---|---|---|---|---|
| fyrr-writer | 352 | 71 | 49 | 20 | 201 | 11 |
| fyrr-reader | 56 | 7 | 13 | 14 | 22 | 0 |
| fyrr-core | 18 | 1 | 13 | 4 | 0 | 0 |

| crate | transitive: namespace | process | both | unresolved |
|---|---|---|---|---|
| fyrr-writer | 87 | 36 | 141 | 88 |
| fyrr-reader | 6 | 9 | 32 | 9 |
| fyrr-core | 1 | 13 | 4 | 0 |

Most functions that need both reach `namespace_store` (`crates/fyrr-reader/src/storage/stores.rs:44`). It reads `storage` and `namespace.name`, and every read or write of a namespace's objects goes through it. A value for one namespace therefore has to carry the process's configuration, not stand beside it.

The writer holds no `Arc<Config>`. The reader holds 8: `auth.rs:110`, `auth.rs:173`, `http.rs:51`, `http/namespaces.rs:10`, `:54`, `:150`, `search.rs:111`, `:113`.

## Proposed types

`Config` stays the type of the file: its serde form and its schema do not change. Beside it, in `fyrr-core`:

```rust
/// One namespace as this process serves it.
#[derive(Debug, Clone)]
pub struct Namespace {
    /// The file: every key that belongs to the process.
    process: Arc<Config>,
    name: String,
    /// Its policy's settings, or the file's defaults for a namespace that is
    /// to be created (`namespace_settings`, now in the writer).
    settings: Arc<NamespaceSettings>,
    /// The process's endpoint, credentials and limits with the namespace's
    /// profile, built once.
    embedding: EmbeddingConfig,
    rerank: Option<RerankConfig>,
}

impl Namespace {
    /// `None` where `with_settings` is `None`: a reranker the file cannot reach.
    pub fn new(process: Arc<Config>, name: &str, settings: Arc<NamespaceSettings>) -> Option<Self>;
    /// The configured namespace with the file's defaults.
    pub fn configured(process: Arc<Config>) -> Self;
    pub fn name(&self) -> &str;
    pub fn settings(&self) -> &PersistedSettings;
    pub fn embedding(&self) -> &EmbeddingConfig;
    pub fn rerank(&self) -> Option<&RerankConfig>;
    pub fn process(&self) -> &Config;
}
```

- A function that reads only process keys keeps `&Config`. One that reads a namespace's keys, alone or with process keys, takes `&Namespace`.
- `with_settings` and `named` are deleted. Their callers build a `Namespace` once per policy they read, or clone an `Arc<Namespace>`.
- The file's `[namespace]` defaults and embedding profile stay reachable only through `Namespace::configured`, `process()` and the creation path (`namespace_settings`). Code for an existing namespace then cannot read the file's defaults by mistake.

A newtype `Process` over `Config` would go further: it would hide the file's `[namespace]` settings and embedding profile from code that holds the process. It is left for later. Without it, `process()` still reaches them.

## Signatures touched

With the transitive counts above:

- **writer:** 228 of 352 take `&Namespace` (87 + 141); 36 keep `&Config`. Most of the 88 unresolved take `&Namespace` too, since they pass the value on to storage.
- **reader:** 38 of 56 take `&Namespace`, 9 keep `&Config` and 9 are unresolved.
- **fyrr-core:** 5 of 18 take `&Namespace`.

The change is mechanical at most call sites, a type and an argument. It is also wide: most writer files change. That is why it waits for #1084 and for a writer without open branches.

## What #892 and #1064 need from it

- **#892 (writer, one task per namespace).**
  - The namespace task holds an `Arc<Namespace>`, built from its policy and rebuilt when the head's policy changes. Its rounds and turns use it, in place of `named` at `serve/namespace.rs:424` and `:495`.
  - `Shared::config` becomes the process's `Arc<Config>`.
  - The write API builds one `Namespace` per request, from the settings with the attributes the request adds (`write_api/execute.rs:198-199`). The clone at `write_api.rs:466` goes.
- **#1064 (reader, a request as a task over a shared generation).**
  - The generation holds one `Arc<Namespace>` in place of the pair `config` / `process_config` (`search.rs:111-113`, built in `reader/open.rs:151-156`). A request's context borrows it.
  - `storage/control.rs:202` returns a `Namespace`.
  - The other six `Arc<Config>` of the reader are the process's and stay.

## Order

1. After #1084, add `Namespace` in `fyrr-core`, with a test that each of its keys equals the one `with_settings` gives, for the policy fixtures and for a namespace without a reranker.
2. Reader, with the first step of #1064: the generation and `storage/control.rs`.
3. Writer, with #892: the namespace task, the write API, then the signatures from `namespace_store` outward, one module per commit.
4. Delete `with_settings` and `named`.

Each step leaves the behaviour unchanged: `scripts/ci` and the serve and storage rows of `scripts/diff-vs-main`.
