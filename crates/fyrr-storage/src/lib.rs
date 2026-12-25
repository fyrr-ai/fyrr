//! Opening published Lance datasets on S3 or a local directory with options
//! from the configuration.

#![deny(unreachable_pub, clippy::unwrap_used, clippy::cast_possible_truncation)]
// Test fixtures assert successful setup and make failures stop at the assertion.
#![cfg_attr(test, allow(clippy::unwrap_used))]

pub use lance::Dataset;
#[cfg(feature = "writer-support")]
mod conditional;
mod diagnostics;

mod control;
mod dataset;
#[cfg(feature = "writer-support")]
mod durability;
mod hashing;
mod listing;
pub use listing::NamespacePageRequest;
#[cfg(any(test, feature = "test-store"))]
pub mod hooked;
mod stores;
#[cfg(feature = "writer-support")]
pub mod written;
#[cfg(feature = "writer-support")]
pub use conditional::{conditional_put_unimplemented, probe_conditional_put};
pub use control::*;
pub use dataset::*;
#[cfg(feature = "writer-support")]
pub use durability::*;
pub use hashing::*;
pub use stores::*;

#[cfg(all(feature = "test-store", not(debug_assertions)))]
compile_error!("test-store must not be enabled in shipping builds");
#[cfg(feature = "test-store")]
pub mod test_store;

/// The listed bytes of envelope bodies a writer keeps for a commit: `held`, or a test's
/// own bound.
#[cfg(feature = "writer-support")]
pub fn envelope_bytes_held(held: u64) -> u64 {
    #[cfg(feature = "test-store")]
    if let Some(bytes) = test_store::envelope_bytes() {
        return bytes;
    }
    held
}

/// Rows of one publication group: [`fyrr_core::limits::MAX_GROUP_ROWS`]. A test build
/// takes fewer from its configuration.
#[cfg(feature = "writer-support")]
pub fn group_max_rows() -> u64 {
    #[cfg(feature = "test-store")]
    if let Some(rows) = test_store::group_rows() {
        return rows;
    }
    fyrr_core::limits::MAX_GROUP_ROWS
}

/// How long a lease lives: [`fyrr_core::limits::LEASE_TTL`]. A test build takes less
/// from its configuration.
#[cfg(feature = "writer-support")]
pub fn lease_ttl() -> std::time::Duration {
    #[cfg(feature = "test-store")]
    if let Some(ttl) = test_store::lease_ttl() {
        return ttl;
    }
    fyrr_core::limits::LEASE_TTL
}

/// The storage codes, the one list of them: `$callback! { $args Variant =>
/// "wire", ... }`. [`StorageError`] is made from it, and so are the `From`
/// impls of the reader's and the writer's codes, which spell each the same.
#[macro_export]
macro_rules! with_storage_errors {
    ($callback:ident ! $args:tt) => {
        $callback! { $args
            StorageConfigurationInvalid => "storage_configuration_invalid",
            StorageUnavailable => "storage_unavailable",
            PublicationInvalid => "publication_invalid",
            AuthorizationUnavailable => "authorization_unavailable",
            StaleCursor => "stale_cursor",
            PublicationUnavailable => "publication_unavailable",
            TooManyNamespaces => "too_many_namespaces",
            /// The local root was written by v0.1.x or an earlier build: it holds
            /// `.fyrr-storage.lock` or `.fyrr-storage.stage`. [`code_hint`] says what to do.
            StorageRootOld => "storage_root_old",
            /// A stored contract was written by v0.1.x or an earlier build: an older
            /// major, or a connector namespace without the typed connector columns.
            /// [`code_hint`] says what to do.
            NamespaceLayoutOld => "namespace_layout_old",
        }
    };
}

/// `impl From<$from> for $to`, each variant to the one of the same name: for a
/// list of `with_storage_errors!` or `with_embedding_errors!`.
#[macro_export]
macro_rules! from_same_variants {
    (($from:path => $to:path) $($(#[$attr:meta])* $variant:ident => $wire:literal),* $(,)?) => {
        impl From<$from> for $to {
            fn from(error: $from) -> Self {
                type Source = $from;
                match error { $(Source::$variant => Self::$variant),* }
            }
        }
    };
}

macro_rules! storage_error {
    (() $($(#[$attr:meta])* $variant:ident => $wire:literal),* $(,)?) => {
        /// Fixed diagnostics shared by reader and writer storage operations.
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum StorageError { $($(#[$attr])* $variant),* }
        impl StorageError {
            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $wire),* }
            }
        }
    };
}
crate::with_storage_errors!(storage_error!());

impl std::fmt::Display for StorageError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}
impl std::error::Error for StorageError {}

const OLD_LAYOUT_HINT: &str = "the namespace was written by v0.1.x or an earlier build, in a stored format v0.2.0 does not read. Recreate the namespace under a new name with v0.2.0 (writer namespace create), sync its sources again and write again what was written through the API; or, after stopping every writer of this namespace and keeping a recoverable copy, delete its namespaces/<name>/ prefix and recreate it under the same name.";
const OLD_ROOT_HINT: &str = "the local storage root was written by v0.1.x or an earlier build (it holds .fyrr-storage.lock or .fyrr-storage.stage). Recreate its namespaces in a new root with v0.2.0; remove those files only once no older writer runs.";

/// What an operator does about an error code that needs more than its name,
/// for the command line to print under `error: <code>`.
pub fn code_hint(code: &str, config: Option<&fyrr_core::config::Config>) -> Option<String> {
    let hint = match code {
        code if code == StorageError::StorageRootOld.as_str() => OLD_ROOT_HINT,
        code if code == StorageError::NamespaceLayoutOld.as_str() => OLD_LAYOUT_HINT,
        "recovery_commit_required" => {
            "finished reads wait for a commit. Run `fyrr writer commit` first."
        }
        "hashing_key_mismatch" => {
            "Restore the original identity.hashing_key on every host and retry. See docs/identity.md for recovery after an upgrade. To change it, rebuild under a new storage.uri."
        }
        "configuration_changed" => {
            "the configuration file names other rights than this service loaded. Restart it."
        }
        "authorization_unavailable" => {
            if let Some(key) = config.and_then(|config| config.identity.hashing_key.as_ref()) {
                return Some(format!(
                    "Check that {} (identity.hashing_key) is set to the same key the writer used.",
                    key.env
                ));
            }
            "Check that identity.hashing_key names the same key for the reader and writer."
        }
        "namespace_unavailable" => {
            "Check namespace.name and storage.uri, then run `fyrr writer namespace create` if the namespace does not exist yet."
        }
        "publication_unavailable" => {
            "Check namespace.name and storage.uri, then run `fyrr writer sync` and `fyrr writer commit` if you have not published any documents yet."
        }
        "namespace_has_no_vectors" => {
            "This keyword-only namespace refuses vectors. Omit vectors from the source or add [embedding] and create a new namespace."
        }
        "embedding_provider_unavailable" => {
            if config.is_some_and(|config| container_loopback(&config.embedding.endpoint)) {
                "Check that the service at embedding.endpoint is running; without host networking, a loopback address points at the container itself, so use the service name or an address reachable from the container."
            } else {
                "Check that the service at embedding.endpoint is running and reachable from this machine."
            }
        }
        _ => return None,
    };
    Some(hint.to_owned())
}

// Check only the parsed host, without resolving it or printing the URL.
fn container_loopback(endpoint: &str) -> bool {
    let Ok(url) = url::Url::parse(endpoint) else {
        return false;
    };
    let loopback = match url.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => std::net::IpAddr::V6(ip).to_canonical().is_loopback(),
        Some(url::Host::Domain(name)) => name.trim_end_matches('.') == "localhost",
        None => false,
    };
    loopback
        && (std::path::Path::new("/.dockerenv").exists()
            || std::path::Path::new("/run/.containerenv").exists()
            || std::env::var_os("container").is_some()
            || std::env::var_os("KUBERNETES_SERVICE_HOST").is_some())
}

mod local;
pub use local::e_tag as local_file_e_tag;
pub use local::new_tag as random_tag;
pub use local::{is_private_directory, private_directory};

mod sync;
mod telemetry;
#[cfg(all(test, feature = "writer-support"))]
mod test_support;
#[cfg(test)]
mod tests;

/// The repository root, read at run time: a path compiled into the test
/// executable would tie it to one checkout.
#[cfg(all(test, feature = "writer-support"))]
fn repo() -> std::path::PathBuf {
    let manifest = std::env::var_os("CARGO_MANIFEST_DIR")
        .expect("CARGO_MANIFEST_DIR: set by Cargo and scripts/ci-cases");
    std::path::Path::new(&manifest)
        .join("../..")
        .canonicalize()
        .unwrap()
}
