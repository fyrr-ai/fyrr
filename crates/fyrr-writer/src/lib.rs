//! fyrr writer: sync, commit, maintenance and administration.
//!
//! Linked only into the full build (cargo feature `writer` of the `fyrr`
//! binary); the reader-only build never depends on this crate, and CI proves
//! it. No crate links Python. Each source's connector provider runs in a
//! Python host process that its own worker process starts; its Arrow output
//! is validated at the boundary and written as envelopes that the
//! namespace's single committer publishes.

// A turn of maintenance runs in a task of `writer serve`: proving its future `Send` goes deep
// into Lance's decoder types.
#![recursion_limit = "256"]
#![cfg_attr(
    not(test),
    warn(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::cast_possible_truncation,
        unreachable_pub,
    )
)]
#![cfg_attr(
    test,
    allow(
        clippy::format_push_string,
        clippy::items_after_statements,
        clippy::manual_let_else,
        clippy::semicolon_if_nothing_returned,
    )
)]

mod error;
mod io;
#[cfg(test)]
mod io_probe;
pub use error::{ProviderReason, PullCause, Result, StorageCause, WriterError};

pub mod apply;
mod batch;
mod check;
pub mod chunk;
pub mod cli;
pub mod code;
pub mod commit;
pub mod confirmed;
pub mod directory;
mod embedding;
mod envelopes;
mod failures;
pub mod folder;
pub use folder::project;
mod keys;
pub mod lease;
mod maintenance;
mod membership;
pub mod memory;
pub mod prepare;
mod providers;
mod python;
mod recovery;
mod scheduler;
mod scratch;
mod serve;
mod sidecars;
mod source;
mod sweep;
mod sync;
pub mod sync_lease;
mod telemetry;
mod threads;
mod worker;
pub use worker::WORKER_MALLOC_CONF;

/// Entry points of the fuzz targets in `fuzz/`; `cargo fuzz` alone builds them.
#[cfg(fuzzing)]
pub mod fuzzing {
    pub use crate::python::fuzz::*;
    pub use crate::write_api::fuzz::check_body;
}

/// 16 cryptographically random bytes from the OS CSPRNG.
pub(crate) fn random_bytes_16() -> Result<[u8; 16]> {
    let mut bytes = [0u8; 16];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut bytes)
        .map_err(|_| WriterError::RuntimeUnavailable)?;
    Ok(bytes)
}

/// 16 cryptographically random bytes formatted as 32 lowercase hex digits.
pub(crate) fn random_hex_16() -> Result<String> {
    Ok(hex::encode(random_bytes_16()?))
}

use fyrr_core::config::{Config, Issue};

/// Provider issues of every source (`fyrr config check`); discovers the
/// providers the sources name in worker processes. No sources, no Python.
pub fn check_providers(config: &Config) -> Result<Vec<Issue>, String> {
    if config.sources.is_empty() {
        return Ok(Vec::new());
    }
    let discovery = sync::discover_configured(config, sync::DISCOVERY_JOBS)?;
    let mut issues = providers::check_sources(config, &discovery);
    issues.extend(providers::check_use(config, &discovery));
    Ok(issues)
}

/// What `fyrr config show` redacts beyond the key heuristic, as (path
/// prefix, replacement): fields a source's provider marks secret, and every
/// `settings`/`scope` value of a source whose provider is unknown, refused or
/// undiscoverable (fail closed).
#[allow(clippy::print_stderr)]
pub fn config_show_redactions(config: &Config) -> (Vec<(String, &'static str)>, Vec<Issue>) {
    if config.sources.is_empty() {
        return (Vec::new(), Vec::new());
    }
    let discovery = sync::discover_configured(config, sync::DISCOVERY_JOBS)
        .inspect_err(|error| {
            eprintln!("note: {error}; every source's settings and scope are redacted");
        })
        .ok();
    let issues = discovery.as_ref().map_or_else(
        || vec![Issue::error("sources", "provider discovery failed")],
        |d| providers::check_sources(config, d),
    );
    (
        providers::show_redactions(config, discovery.as_ref()),
        issues,
    )
}

/// The configuration schema with the installed providers joined in.
pub fn effective_config_schema() -> Result<serde_json::Value, String> {
    let mut schema = fyrr_core::schemas::config_schema();
    providers::extend_config_schema(
        &mut schema,
        &sync::discover(worker::DEFAULT_MEMORY, sync::DISCOVERY_JOBS)?,
    );
    Ok(schema)
}

pub mod secrets;

mod directory_pull;

mod admin;
mod scim;
mod write_api;

// Native IDs and wire positions retain their established low-bit encodings.
#[allow(clippy::cast_possible_truncation)]
fn narrow_u32(value: u64) -> u32 {
    value as u32
}
#[allow(clippy::cast_possible_truncation)]
fn narrow_usize(value: u64) -> usize {
    value as usize
}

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

#[cfg(test)]
mod narrowing_tests {
    #[test]
    fn narrowing_preserves_existing_low_bits() {
        for (value, low) in [
            (0, 0),
            (u64::from(u32::MAX), u32::MAX),
            (1u64 << 32, 0),
            (u64::MAX, u32::MAX),
        ] {
            assert_eq!(super::narrow_u32(value), low);
            assert_eq!(super::narrow_usize(value), value as usize);
        }
    }
}
