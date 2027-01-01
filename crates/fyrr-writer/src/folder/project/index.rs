//! Only a complete, authorized Git snapshot can feed the worktree reader.
use super::{Project, snapshot};
use crate::folder::{EXCLUDES, Root, install_key, prepare};
use crate::sync_lease::CursorLease;
use crate::{Result, WriterError};
use fyrr_core::config::{LoadedConfig, Severity};
use fyrr_core::connector::SyncKind;
use fyrr_core::http_api::QueryRequest;
use fyrr_core::mcp::{Comparison, Filter, Op};
use fyrr_reader::cli::SearchArgs;
use fyrr_reader::search::PreparedReader;
use std::fs::File;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};

pub(super) struct Index {
    project: Project,
    loaded: LoadedConfig,
    directory: File,
}

impl Index {
    /// Call before starting Tokio. Never read a config from the repository,
    /// reuse the live MCP publication, or create a missing project binding.
    pub(super) fn open() -> Result<Self> {
        let project = super::open().map_err(|_| WriterError::ConfigurationInvalid)?;
        if project.revision.is_none() || project.state.to_str().is_none() {
            return Err(WriterError::SourceInvalid);
        }
        let directory = File::options()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(&project.state)
            .map_err(|_| WriterError::StorageUnavailable)?;
        directory
            .lock()
            .map_err(|_| WriterError::StorageUnavailable)?;
        verify(&project, &directory)?;
        let root = Root::open(&project.root).ok_or(WriterError::SourceInvalid)?;
        let excludes: Vec<_> = EXCLUDES.split_ascii_whitespace().collect();
        let (_, key, text) = prepare(&root, &project.state, &excludes)
            .map_err(|_| WriterError::StorageUnavailable)?;
        directory
            .sync_all()
            .map_err(|_| WriterError::StorageUnavailable)?;
        let loaded =
            fyrr_core::config::parse(&text).map_err(|_| WriterError::ConfigurationInvalid)?;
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
        })
    }

    pub(super) fn verify(&self) -> Result<()> {
        verify(&self.project, &self.directory)
    }

    /// The scanner owns the only call to sync_git_snapshot. Never turn
    /// inspection failure into an empty scan, or fall back to the last index.
    pub(super) async fn refresh(&self) -> Result<snapshot::Snapshot> {
        self.verify()?;
        crate::commit::create(&self.loaded.config).await?;
        let tree = Box::pin(snapshot::refresh(&self.project, &self.loaded)).await?;
        self.verify()?;
        Ok(tree)
    }

    pub(super) async fn query(
        &self,
        args: &SearchArgs,
        mut request: QueryRequest,
    ) -> Result<String, &'static str> {
        let tree = self.refresh().await.map_err(WriterError::as_str)?;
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
        args.checked_search(&mut reader, request, skipped.len(), |hits| {
            hits.iter().all(|hit| hit.source_id == "folder")
                && tree.authorize(&self.project, hits).is_ok()
        })
        .await
        .map_err(fyrr_reader::ReaderError::as_str)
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

fn verify(expected: &Project, directory: &File) -> Result<()> {
    let current = super::open().map_err(|_| WriterError::AuthorizationUnavailable)?;
    let held = directory
        .metadata()
        .map_err(|_| WriterError::StorageUnavailable)?;
    let live = current
        .state
        .symlink_metadata()
        .map_err(|_| WriterError::StorageUnavailable)?;
    if &current != expected || (live.dev(), live.ino()) != (held.dev(), held.ino()) {
        return Err(WriterError::AuthorizationUnavailable);
    }
    Ok(())
}
