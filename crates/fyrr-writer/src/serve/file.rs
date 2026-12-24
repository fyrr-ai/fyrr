//! The rights that the configuration file names, compared with those `writer serve` loaded: a
//! service that kept the older ones would publish them over newer ones.

use crate::{Result, WriterError};
use fyrr_core::config::{Config, IdentityConfig, PermissionsMode};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, PartialEq)]
struct Rights {
    identity: IdentityConfig,
    sources: BTreeMap<String, (PermissionsMode, Vec<String>)>,
}

impl Rights {
    fn of(config: &Config) -> Self {
        let sources = config.sources.iter();
        Self {
            identity: config.identity.clone(),
            sources: sources
                .map(|s| (s.id.clone(), (s.permissions, s.readers.clone())))
                .collect(),
        }
    }
}

struct Loaded {
    path: PathBuf,
    rights: Rights,
    changed: AtomicBool,
    stop: Box<dyn Fn() + Send + Sync>,
}

/// Set by `writer serve` alone: every other command reads the file as it starts.
static LOADED: OnceLock<Loaded> = OnceLock::new();

/// `config` is what the service loaded from `path`, and `stop` stops it.
pub(super) fn loaded(config: &Config, path: &Path, stop: impl Fn() + Send + Sync + 'static) {
    let _ = LOADED.set(Loaded {
        path: path.to_owned(),
        rights: Rights::of(config),
        changed: AtomicBool::new(false),
        stop: Box::new(stop),
    });
}

/// Whether the service stopped because the file names other rights.
pub(super) fn changed() -> bool {
    LOADED
        .get()
        .is_some_and(|loaded| loaded.changed.load(Ordering::Acquire))
}

/// Refuses a publication that derives rights from the configuration, and stops the service, when
/// the file names other rights than it loaded. A commit and a directory change ask under the
/// namespace lease: whoever published newer rights from the same file edited it before. The
/// creation of a namespace, which has no lease yet, asks before its first head. A file that does
/// not load refuses the publication alone.
pub(crate) fn unchanged() -> Result<()> {
    let Some(loaded) = LOADED.get() else {
        return Ok(());
    };
    let now =
        fyrr_core::config::load(&loaded.path).map_err(|_| WriterError::ConfigurationInvalid)?;
    if Rights::of(&now.config) == loaded.rights {
        return Ok(());
    }
    loaded.changed.store(true, Ordering::Release);
    (loaded.stop)();
    Err(WriterError::ConfigurationChanged)
}
