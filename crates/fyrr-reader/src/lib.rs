//! fyrr reader: read-only serving over published Lance versions.
//!
//! `fyrr reader serve | check | search` share the dense serving path.
//! This crate never writes to remote storage: readers use
//! read-only credentials and pin exact versions, never `latest`.

#![deny(
    unreachable_pub,
    clippy::unwrap_used,
    clippy::cast_possible_truncation,
    clippy::manual_let_else,
    clippy::map_unwrap_or,
    clippy::semicolon_if_nothing_returned,
    clippy::ignored_unit_patterns,
    clippy::assigning_clones,
    clippy::format_push_string,
    clippy::items_after_statements
)]
// Test fixtures assert successful setup and make failures stop at the assertion.
#![cfg_attr(test, allow(clippy::unwrap_used))]

mod auth;
mod boost;
mod cap;
pub mod cli;
pub mod embedding;
mod error;
mod excerpt;
mod file_digest;
mod generation;
mod hashing;
mod http;
pub mod listener;
pub mod metrics;
mod mirror;
mod provider;
mod readiness;
mod rerank;
mod response_budget;
mod retrieval;
mod routing;
pub mod search;
mod serve;
pub mod storage;
mod sync;
mod telemetry;
#[cfg(test)]
mod test_support;
mod tools;

pub use error::{IndexVerificationError, ReaderError};
pub use excerpt::{analyzer_params, fts_params};
/// Entry points of the fuzz targets in `fuzz/`; `cargo fuzz` alone builds them.
#[cfg(fuzzing)]
pub use http::fuzz as fuzzing;
pub use http::{V1_ROUTES, bearer};
pub use tools::filter_sql;

/// The repository root, read at run time: a path compiled into the test
/// executable would tie it to one checkout.
#[cfg(test)]
fn repo() -> std::path::PathBuf {
    let manifest = std::env::var_os("CARGO_MANIFEST_DIR")
        .expect("CARGO_MANIFEST_DIR: set by Cargo and scripts/ci-cases");
    std::path::Path::new(&manifest)
        .join("../..")
        .canonicalize()
        .unwrap()
}
