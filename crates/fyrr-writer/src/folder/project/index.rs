//! Only a complete, authorized Git snapshot can feed the worktree reader.
use super::{Project, snapshot};
use crate::folder::{EXCLUDES, Root, install_key, prepare};
use crate::sync_lease::CursorLease;
use crate::{Result, WriterError};
use fyrr_core::config::{LoadedConfig, Severity};
use fyrr_core::connector::SyncKind;
use fyrr_core::http_api::QueryRequest;
use fyrr_core::mcp::{Comparison, Filter, Op};
use fyrr_core::units::ConfigDuration;
use fyrr_reader::cli::SearchArgs;
use fyrr_reader::search::PreparedReader;
use std::fs::File;
use std::io::ErrorKind;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;

pub(super) struct Index {
    pub(super) project: Project,
    pub(super) loaded: LoadedConfig,
    directory: File,
    /// The index root as it was when the lock was taken.
    storage: File,
}

impl Index {
    /// Call before starting Tokio. Never read a config from the repository,
    /// reuse the live MCP publication, or create a missing project binding.
    /// Without `create`, a missing index is `PublicationUnavailable`, any other
    /// damage an error, and nothing is written.
    pub(super) fn open(create: bool) -> Result<Self> {
        let project = super::open().map_err(|_| WriterError::ConfigurationInvalid)?;
        if (create && project.revision.is_none()) || project.state.to_str().is_none() {
            return Err(WriterError::SourceInvalid);
        }
        let directory = open_directory(&project.state)?;
        directory
            .lock()
            .map_err(|_| WriterError::StorageUnavailable)?;
        verify(&project, &directory)?;
        let path = project.state.join("index");
        if !create
            && path
                .symlink_metadata()
                .is_err_and(|error| error.kind() == ErrorKind::NotFound)
        {
            return Err(WriterError::PublicationUnavailable);
        }
        let root = Root::open(&project.root).ok_or(WriterError::SourceInvalid)?;
        let excludes: Vec<_> = EXCLUDES.split_ascii_whitespace().collect();
        let (_, key, text) = prepare(&root, &project.state, &excludes, create)
            .map_err(|_| WriterError::StorageUnavailable)?;
        let storage = open_directory(&path)?;
        if create {
            directory
                .sync_all()
                .map_err(|_| WriterError::StorageUnavailable)?;
        }
        let mut loaded =
            fyrr_core::config::parse(&text).map_err(|_| WriterError::ConfigurationInvalid)?;
        // Git can rebuild any copy, and no other process reads one while the
        // lock is held. Keep old copies little longer than the fixed grace.
        loaded.config.writer.purge_window = ConfigDuration::from_secs(61 * 60);
        if loaded
            .validate()
            .iter()
            .any(|issue| issue.severity == Severity::Error)
        {
            return Err(WriterError::ConfigurationInvalid);
        }
        if !install_key(key) {
            return Err(WriterError::RuntimeUnavailable);
        }
        Ok(Self {
            project,
            loaded,
            directory,
            storage,
        })
    }

    pub(super) fn verify(&self) -> Result<()> {
        verify(&self.project, &self.directory)
    }

    /// Also require the same index root, never a link or a replacement.
    pub(super) fn verify_storage(&self) -> Result<()> {
        self.verify()?;
        if !holds(&self.storage, &self.project.state.join("index"))? {
            return Err(WriterError::StorageUnavailable);
        }
        Ok(())
    }

    /// The scanner owns the only call to sync_git_snapshot. Never turn
    /// inspection failure into an empty scan, or fall back to the last index.
    pub(super) async fn refresh(&self) -> Result<snapshot::Snapshot> {
        self.verify()?;
        crate::commit::create(&self.loaded.config).await?;
        let tree = Box::pin(snapshot::refresh(self, true)).await?;
        self.verify()?;
        Ok(tree)
    }

    pub(super) async fn query(
        &self,
        args: &SearchArgs,
        mut request: QueryRequest,
    ) -> Result<String, &'static str> {
        let tree = self.refresh().await.map_err(WriterError::as_str)?;
        if tree.unpublished() {
            // An answer names its publication, and there is none yet.
            return Err(
                "this commit has no eligible text file to search; commit one, then search again",
            );
        }
        let config = &self.loaded.config;
        let mut reader = PreparedReader::open(config)
            .await
            .map_err(fyrr_reader::ReaderError::as_str)?;
        self.check_publication(&reader)
            .await
            .map_err(WriterError::as_str)?;
        let skipped = tree.skipped();
        if !skipped.is_empty() {
            // The reader selects rows by this filter before it ranks them. It
            // is never parsed from JSON, so the bound on its values does not apply.
            request.search.filter = Some(Filter::Compare(Comparison {
                field: "root_id".into(),
                op: Op::NotIn,
                value: serde_json::json!(skipped),
            }));
        }
        let query = request.search.query.clone().unwrap_or_default();
        args.checked_search(&mut reader, request, skipped.len(), |hits| {
            hits.iter().all(|hit| hit.source_id == "folder")
                && tree.authorize(&self.project, hits, &query).is_ok()
        })
        .await
        .map_err(fyrr_reader::ReaderError::as_str)
    }

    /// Look up one exact name in the file that a search of this commit cited.
    /// This repeats the checks of a search but opens no reader and writes nothing.
    pub(super) async fn definition(&self, uri: &str, name: &str) -> Result<String> {
        let file = if snapshot::is_current(&self.project, uri) {
            match Box::pin(snapshot::refresh(self, false)).await {
                Ok(tree) => tree.cited(&self.project, uri)?,
                // Only a search or `fyrr init` may publish this commit.
                Err(WriterError::PublicationUnavailable) => None,
                Err(error) => return Err(error),
            }
        } else {
            None
        };
        let revision = self.project.revision.as_deref().unwrap_or_default();
        let reply = crate::code::lookup(file, revision, name);
        Ok(fyrr_reader::cli::context::bounded(reply).to_string())
    }

    // A confirmed cursor can precede publication, including after a crash.
    // A hit's revision is a record digest, not a Git object ID.
    async fn check_publication(&self, reader: &PreparedReader) -> Result<()> {
        let kind = SyncKind::Content;
        let cursor = CursorLease::peek(&self.loaded.config, "folder", kind)
            .await?
            .ok_or(WriterError::CursorInvalid)?;
        let revision = super::RENDERERS
            .cursor_revision(cursor.cursor.as_deref().ok_or(WriterError::CursorInvalid)?)?;
        let served = reader
            .manifest
            .chains
            .get("folder")
            .and_then(|chain| chain.get(&kind));
        let head = self.project.revision.as_deref();
        if head.is_none_or(|oid| super::RENDERERS.revision(oid) != revision)
            || served.is_none()
            || served != cursor.last.as_ref()
            || !reader.manifest.open_rejections.is_empty()
        {
            return Err(WriterError::PublicationUnavailable);
        }
        Ok(())
    }
}

fn open_directory(path: &Path) -> Result<File> {
    File::options()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
        .map_err(|_| WriterError::StorageUnavailable)
}

/// Whether `path` itself, not the target of a link, is still `directory`.
fn holds(directory: &File, path: &Path) -> Result<bool> {
    let held = directory
        .metadata()
        .map_err(|_| WriterError::StorageUnavailable)?;
    let live = path
        .symlink_metadata()
        .map_err(|_| WriterError::StorageUnavailable)?;
    Ok((live.dev(), live.ino()) == (held.dev(), held.ino()))
}

fn verify(expected: &Project, directory: &File) -> Result<()> {
    let current = super::open().map_err(|_| WriterError::AuthorizationUnavailable)?;
    if !holds(directory, &current.state)? || &current != expected {
        return Err(WriterError::AuthorizationUnavailable);
    }
    Ok(())
}
