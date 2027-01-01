//! Superseded copies of the private worktree index, removed by namespace maintenance.
use super::Index;
use crate::maintenance::{self, age};
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::limits::VERSION_GRACE;
use fyrr_core::publication::ContentManifest;
use std::fs;
use std::io;
use std::path::PathBuf;

/// Whether maintenance is due and a copy can be past its grace, judged from
/// the served manifest alone. An index younger than the grace has none.
pub(super) fn due(config: &Config, manifest: &ContentManifest) -> bool {
    age(manifest.stats.first_published_at).is_some_and(|age| age >= VERSION_GRACE)
        && maintenance::due(config, manifest).run.is_some()
}

/// The caller has verified the served `publication_id` and holds the worktree's
/// exclusive lock. Every reader of this index keeps that lock until it exits, so
/// none uses an older copy. Any doubt before maintenance starts keeps every copy.
pub(super) async fn run(index: &Index, publication_id: String) -> Result<()> {
    index.verify_storage()?;
    let root = index.project.state.join("index");
    tokio::task::spawn_blocking(move || without_links(root))
        .await
        .map_err(|_| WriterError::RuntimeUnavailable)?
        .map_err(|_| WriterError::StorageUnavailable)?;
    index.verify_storage()?;
    Box::pin(maintenance::maintain_exclusive(
        &index.loaded.config,
        publication_id,
    ))
    .await?;
    Ok(())
}

// The local object store follows links when it lists. Never let a cleanup
// reach files outside this index through one.
fn without_links(root: PathBuf) -> io::Result<()> {
    let mut directories = vec![root];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() {
                directories.push(entry.path());
            } else if !kind.is_file() {
                return Err(io::ErrorKind::InvalidData.into());
            }
        }
    }
    Ok(())
}
