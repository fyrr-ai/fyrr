//! fyrr reader: read-only serving over published Lance versions.
//!
//! `fyrr reader serve | check | search` share the dense serving path.
//! This crate never writes to remote storage: readers use
//! read-only credentials and pin exact versions, never `latest`.

#![deny(unreachable_pub, clippy::unwrap_used, clippy::cast_possible_truncation)]
// Test fixtures assert successful setup and make failures stop at the assertion.
#![cfg_attr(test, allow(clippy::unwrap_used))]

mod auth;
pub mod cli;
pub mod embedding;
mod error;
mod excerpt;
mod file_digest;
mod filter;
mod generation;
mod head_cache;
mod http;
pub mod listener;
mod lru;
pub mod metrics;
mod mirror;
mod provider;
mod readiness;
mod response_budget;
mod retrieval;
mod routing;
pub mod search;
mod serve;
mod shared;
mod sync;
mod telemetry;
#[cfg(test)]
mod test_support;
mod tools;

#[cfg(feature = "writer-support")]
pub use auth::PublishedKeys;
pub use auth::{MAX_BEARER_BYTES, bearer};
pub use error::{IndexVerificationError, ReaderError};
pub use excerpt::{analyzer_params, fts_params};
pub use filter::filter_sql;
pub use head_cache::{artifact, artifact_fresh};
pub use http::V1_ROUTES;
/// Entry points of the fuzz targets in `fuzz/`; `cargo fuzz` alone builds them.
#[cfg(fuzzing)]
pub use http::fuzz as fuzzing;
pub use provider::{BodyError, bounded_body};
#[cfg(feature = "writer-support")]
pub use serve::{serve_diagnostics, serve_folder};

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
