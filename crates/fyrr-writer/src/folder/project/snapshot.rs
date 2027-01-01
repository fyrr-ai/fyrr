//! Prepare a whole authorized revision before the first publication call.
mod git;
#[cfg(test)]
mod tests;
use super::Project;
use crate::prepare::{self, ContentChange, Judged};
use crate::{Result, WriterError};
use fyrr_core::config::{Config, LoadedConfig, PermissionsMode, SourceConfig};
use fyrr_core::connector::{ChangeOp, DocumentChange, DocumentMetadata, SyncKind};
use fyrr_core::limits::{Json, digest_json, record_revision, try_json_len};
use fyrr_core::mcp::SearchHit;
use reqwest::Url;
use rustix::fs::{Mode, OFlags, openat};
use serde_json::{Map, json};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read};

fn reopen(expected: &Project) -> Result<Project> {
    let current = super::open().map_err(|_| WriterError::AuthorizationUnavailable)?;
    if current.root != expected.root
        || current.state != expected.state
        || current.shared != expected.shared
        || current.worktree_id != expected.worktree_id
        || current.branch != expected.branch
        || current.revision != expected.revision
        || current.revision.is_none()
    {
        return Err(WriterError::AuthorizationUnavailable);
    }
    Ok(current)
}

fn check_config(current: &Project, config: &Config) -> Result<()> {
    let index = Url::parse(&config.storage.uri)
        .ok()
        .and_then(|url| url.to_file_path().ok())
        .ok_or(WriterError::StorageConfigurationInvalid)?;
    if config.namespace.rerank.is_some()
        || index.parent() != Some(current.state.as_path())
        || !index
            .symlink_metadata()
            .is_ok_and(|m| fyrr_storage::is_private_directory(&m))
        || config.identity.stdio_user.as_deref() != Some("me")
        || config.identity.stdio_readers != ["usr:me"]
        || !config.embedding.omitted
        || !config.namespace.settings.vectors.is_empty()
    {
        return Err(WriterError::ConfigurationInvalid);
    }
    Ok(())
}

fn source(config: &Config) -> Result<&SourceConfig> {
    let [source] = config.sources.as_slice() else {
        return Err(WriterError::SourceInvalid);
    };
    if source.id != "folder"
        || source.provider != "local-files"
        || source.permissions != PermissionsMode::Fixed
        || source.readers != ["usr:me"]
        || source.pre_index.is_some()
        || source.retention_days.is_some()
    {
        return Err(WriterError::LocalFilesReadersInvalid);
    }
    Ok(source)
}

fn source_uri(worktree: &str, revision: &str, path: &str) -> io::Result<String> {
    let invalid = io::ErrorKind::InvalidData;
    let mut uri = Url::parse(&format!("fyrr-git://{worktree}/{revision}")).map_err(|_| invalid)?;
    uri.path_segments_mut()
        .map_err(|()| invalid)?
        .extend(path.split('/'));
    Ok(uri.to_string())
}

fn content_rows(revision: &str) -> String {
    format!(
        "source_id = 'folder' AND source_revision = {}",
        fyrr_storage::sql(&super::git_revision(revision))
    )
}

// A record's ref is where it was first published. Checking out the same
// commit under another name must not rewrite provenance or change the parser's
// metadata budget. The live branch stays on Snapshot and is always rechecked.
// The writer accepts a replay only if the entire reconstructed digest matches.
async fn origin(project: &Project, config: &Config) -> Result<Option<String>> {
    let bad = WriterError::PublicationUnavailable;
    let revision = project.revision.as_deref().ok_or(bad)?;
    let head = fyrr_storage::optional_head(config).await?.ok_or(bad)?;
    if head.content.is_none() {
        return Ok(project.branch.clone());
    }
    let dataset = fyrr_storage::pinned(config, &head).await?;
    let row = dataset
        .scan()
        .project(&["connector_map"])?
        .filter(&content_rows(revision))?
        .limit(Some(1), None)?
        .try_into_batch()
        .await?;
    if row.num_rows() == 0 {
        return Ok(project.branch.clone());
    }
    let maps = row
        .column_by_name("connector_map")
        .and_then(|column| {
            column
                .as_any()
                .downcast_ref::<arrow_array::LargeBinaryArray>()
        })
        .ok_or(bad)?;
    let map: serde_json::Value = serde_json::from_slice(maps.value(0)).map_err(|_| bad)?;
    if map["worktree_id"] != project.worktree_id || map["commit_sha"] != revision {
        return Err(bad);
    }
    match map.get("ref") {
        Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(name)) if name.starts_with("refs/heads/") => {
            Ok(Some(name.clone()))
        }
        _ => Err(bad),
    }
}

fn document(
    project: &Project,
    origin: Option<&str>,
    revision: &str,
    path: &str,
    blob: &str,
    data: &[u8],
) -> io::Result<DocumentChange> {
    let invalid = io::ErrorKind::InvalidData;
    // The local connector map is private to this worktree. Never store absolute paths.
    let repo = project
        .shared
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or(invalid)?;
    let mut map = Map::from_iter([
        ("repo".to_owned(), json!(repo)),
        ("ref".to_owned(), json!(origin)),
        ("worktree_id".to_owned(), json!(project.worktree_id)),
        ("blob_sha".to_owned(), json!(blob)),
    ]);
    let sections = crate::code::extract(path, revision, data, &mut map);
    // Syntax may fall back to text. Losing bytes or introducing a placeholder
    // instead of the committed file would be a partial scan.
    if sections.is_empty()
        || !sections
            .iter()
            .flat_map(|s| s.text.bytes())
            .eq(data.iter().copied())
    {
        return Err(invalid.into());
    }
    Ok(DocumentChange {
        op: ChangeOp::Upsert,
        root_id: path.to_owned(),
        source_revision: Some(super::git_revision(revision)),
        revision_order: None,
        expected_prior_revision: None,
        permission_revision: None,
        readers: vec!["usr:me".into()],
        containers: Vec::new(),
        metadata: Some(DocumentMetadata {
            source_uri: source_uri(&project.worktree_id, revision, path)?,
            source_type: "local-files".into(),
            title: Some(path.to_owned()),
            author: None,
            team: None,
            project: None,
            status: None,
            labels: Vec::new(),
            created_at: None,
            updated_at: None,
            connector_map: Some(map),
        }),
        attributes: Vec::new(),
        sections,
    })
}

struct FileProof {
    blob: String,
    unsupported_grammar: bool,
    // Writer record ID and exclusive end in the original UTF-8 bytes.
    sections: Vec<(String, usize)>,
}

pub(super) struct Snapshot {
    worktree: String,
    branch: Option<String>,
    revision: String,
    files: BTreeMap<String, FileProof>,
}

struct Stage {
    files: BTreeMap<String, FileProof>,
    changes: Vec<ContentChange>,
    bytes_left: u64,
    rows_left: u64,
}

impl Stage {
    fn push(
        &mut self,
        config: &Config,
        source: &SourceConfig,
        blob: &str,
        document: DocumentChange,
    ) -> io::Result<()> {
        let large = io::ErrorKind::FileTooLarge;
        let size = try_json_len(&document).map_err(|_| io::ErrorKind::InvalidData)? as u64;
        let comma = u64::from(!self.changes.is_empty());
        self.bytes_left = self.bytes_left.checked_sub(size + comma).ok_or(large)?;
        self.rows_left = self
            .rows_left
            .checked_sub(document.sections.len() as u64)
            .ok_or(large)?;
        let judged = Judged::new(config, source, document);
        if judged.verdict.is_some() {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let doc = &judged.change;
        let unsupported_grammar = doc
            .metadata
            .as_ref()
            .and_then(|meta| meta.connector_map.as_ref())
            .is_some_and(|map| {
                map.get("extraction_status")
                    .is_some_and(|s| s == "text_fallback")
                    && map
                        .get("reason")
                        .is_some_and(|r| r == "unsupported_grammar")
            });
        let mut sections = Vec::with_capacity(doc.sections.len());
        let mut end = 0;
        for section in &doc.sections {
            // The syntax extractor emits located sections of at most 4 KiB.
            // Match prepare/page.rs exactly, rejecting unexpected chunking.
            let location = section
                .location
                .as_ref()
                .ok_or(io::ErrorKind::InvalidData)?;
            if section.text.len() > crate::chunk::MAX_BYTES
                || section.readers.is_some()
                || section.vector.is_some()
            {
                return Err(io::ErrorKind::InvalidData.into());
            }
            end += section.text.len();
            let id = digest_json(&json!([doc.root_id, location]), Json::Compact);
            sections.push((format!("{id}:0"), end));
        }
        let proof = try_json_len(&(&doc.root_id, blob, &sections))
            .map_err(|_| io::ErrorKind::InvalidData)?;
        self.bytes_left = self.bytes_left.checked_sub(proof as u64).ok_or(large)?;
        if self
            .files
            .insert(
                doc.root_id.clone(),
                FileProof {
                    blob: blob.to_owned(),
                    unsupported_grammar,
                    sections,
                },
            )
            .is_some()
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        self.changes.push(ContentChange::Write(judged, None));
        Ok(())
    }
}

fn collect(
    project: &Project,
    config: &Config,
    origin: Option<&str>,
) -> Result<(Snapshot, Vec<DocumentChange>)> {
    let revision = project
        .revision
        .as_deref()
        .ok_or(WriterError::SourceInvalid)?;
    let source = source(config)?;
    let limits = crate::batch::Limits::for_source(config, source);
    let mut stage = Stage {
        files: BTreeMap::new(),
        changes: Vec::new(),
        // Count the full serialized list including metadata, brackets and commas.
        bytes_left: limits.max_bytes.saturating_sub(2),
        rows_left: fyrr_storage::group_max_rows().min(source.row_error.unwrap_or(u64::MAX)),
    };
    git::scan(
        project,
        revision,
        limits.document_max_bytes,
        |path, blob, data| {
            if data.len() as u64 > stage.bytes_left || stage.rows_left == 0 {
                return Err(io::ErrorKind::FileTooLarge.into());
            }
            // The Git tree supplies the bytes. A file without a current local
            // read grant must never participate in ranking.
            readable(project, path)?;
            stage.push(
                config,
                source,
                blob,
                document(project, origin, revision, path, blob, data)?,
            )
        },
    )
    .map_err(|err| match err.kind() {
        io::ErrorKind::FileTooLarge => WriterError::EnvelopeBoundsInvalid,
        _ => WriterError::BatchInvalid,
    })?;
    // The native snapshot is handed over as a unit. Check replicated maps,
    // chunked rows and column widths with the writer's actual estimator.
    prepare::check_atomic(config, source, &stage.changes, &[])?;
    let mut documents = Vec::with_capacity(stage.changes.len());
    for change in stage.changes {
        let ContentChange::Write(judged, None) = change else {
            return Err(WriterError::BatchInvalid);
        };
        documents.push(*judged.change);
    }
    documents.sort_unstable_by(|a, b| a.root_id.cmp(&b.root_id));
    Ok((
        Snapshot {
            worktree: project.worktree_id.clone(),
            branch: project.branch.clone(),
            revision: revision.to_owned(),
            files: stage.files,
        },
        documents,
    ))
}

// Descend only paths already accepted by the committed tree scan.
fn readable(project: &Project, path: &str) -> io::Result<File> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let mut dir = File::from(rustix::fs::open(
        &project.root,
        flags | OFlags::DIRECTORY,
        Mode::empty(),
    )?);
    let mut parts = path.split('/').peekable();
    while let Some(part) = parts.next() {
        if matches!(part, "" | "." | "..") {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let mode = if parts.peek().is_some() {
            flags | OFlags::DIRECTORY
        } else {
            flags
        };
        dir = File::from(openat(&dir, part, mode, Mode::empty())?);
    }
    if !dir.metadata()?.is_file() {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(dir)
}

impl FileProof {
    fn verify(
        &self,
        project: &Project,
        revision: &str,
        hit: &SearchHit,
    ) -> io::Result<Option<usize>> {
        let denied = io::ErrorKind::PermissionDenied;
        let path = hit.root_id.as_str();
        if hit.source_id != "folder"
            || hit.source_type != "local-files"
            || hit.source_uri != source_uri(&project.worktree_id, revision, path)?
            || hit.title.as_deref() != Some(path)
            || hit.record_uri.is_some()
            || hit.author.is_some()
            || hit.team.is_some()
            || hit.project.is_some()
            || hit.status.is_some()
            || !hit.labels.is_empty()
            || hit.created_at.is_some()
            || hit.updated_at.is_some()
            || hit.attributes.is_some()
            || hit.snippet.is_some()
        {
            return Err(denied.into());
        }
        let size = self.sections.last().ok_or(denied)?.1;
        let file = readable(project, path)?;
        if file.metadata()?.len() != size as u64 {
            return Err(denied.into());
        }
        let mut data = Vec::with_capacity(size);
        file.take(size as u64 + 1).read_to_end(&mut data)?;
        if data.len() != size || !git::matches_oid(&self.blob, "blob", &data) {
            return Err(denied.into());
        }
        let mut start = 0;
        for (id, end) in &self.sections {
            if *id == hit.record_id {
                let text = std::str::from_utf8(data.get(start..*end).ok_or(denied)?)
                    .map_err(|_| denied)?;
                if hit.revision != record_revision("folder", path, id, text)
                    || hit.content.as_deref().is_some_and(|s| s != text)
                {
                    return Err(denied.into());
                }
                if let Some(excerpt) = &hit.excerpt {
                    if excerpt.start >= excerpt.end
                        || excerpt.end as usize > text.chars().count()
                        || !text
                            .chars()
                            .skip(excerpt.start as usize)
                            .take((excerpt.end - excerpt.start) as usize)
                            .eq(excerpt.text.chars())
                    {
                        return Err(denied.into());
                    }
                    // Highlights count Unicode scalars from the record start.
                    // A passage alone cannot locate a match within a multiline file.
                    if let Some(&[from, to]) = excerpt.highlights.as_deref().and_then(|h| h.first())
                    {
                        if from < excerpt.start || from >= to || to > excerpt.end {
                            return Err(denied.into());
                        }
                        let prefix = data[..start].iter().filter(|&&b| b == b'\n').count();
                        let within = text
                            .chars()
                            .take(from as usize)
                            .filter(|&c| c == '\n')
                            .count();
                        return Ok(Some(1 + prefix + within));
                    }
                }
                return Ok(None);
            }
            start = *end;
        }
        Err(denied.into())
    }
}

impl Snapshot {
    pub(super) fn revision_and_file_count(&self) -> (&str, usize) {
        (&self.revision, self.files.len())
    }

    /// All hits must pass before any bytes or counts can be printed.
    pub(super) fn authorize(&self, project: &Project, hits: &mut [SearchHit]) -> Result<()> {
        let denied = WriterError::AuthorizationUnavailable;
        if project.worktree_id != self.worktree
            || project.branch != self.branch
            || project.revision.as_ref() != Some(&self.revision)
            || hits.len() > fyrr_core::limits::mcp::MAX_SEARCH_LIMIT as usize
        {
            return Err(denied);
        }
        reopen(project)?;
        for hit in hits {
            let proof = self.files.get(&hit.root_id).ok_or(denied)?;
            if let Some(line) = proof
                .verify(project, &self.revision, hit)
                .map_err(|_| denied)?
            {
                let suffix = if proof.unsupported_grammar {
                    " [text only, no grammar]"
                } else {
                    ""
                };
                hit.title = Some(format!("{}:{line}{suffix}", hit.root_id));
            }
        }
        reopen(project)?;
        Ok(())
    }
}

/// The caller holds the project lock and has created the private namespace.
pub(super) async fn refresh(project: &Project, loaded: &LoadedConfig) -> Result<Snapshot> {
    let current = reopen(project)?;
    check_config(&current, &loaded.config)?;
    let config = loaded.config.clone();
    let origin = origin(&current, &config).await?;
    let (snapshot, documents) =
        tokio::task::spawn_blocking(move || collect(&current, &config, origin.as_deref()))
            .await
            .map_err(|_| WriterError::RuntimeUnavailable)??;
    // A grant may have disappeared while another file was being parsed.
    // Reopen every eligible path under the worktree lock, then verify HEAD
    // again immediately before handing the complete tree to the writer.
    for path in snapshot.files.keys() {
        readable(project, path).map_err(|_| WriterError::AuthorizationUnavailable)?;
    }
    reopen(project)?;
    check_config(project, &loaded.config)?;
    // The sync owner binds this exact document set to the OID, finishes
    // reconciliation and confirms the commit before returning success.
    crate::python::sync_git_snapshot(loaded, &snapshot.revision, documents).await?;
    let (store, root) = fyrr_storage::namespace_store(&loaded.config)?;
    let head = fyrr_storage::head_in(store.as_ref(), &root)
        .await?
        .ok_or(WriterError::PublicationUnavailable)?;
    let unavailable = WriterError::PublicationUnavailable;
    let pointer = head.content.as_ref().ok_or(unavailable)?;
    let manifest = crate::commit::previous_manifest(store.as_ref(), &root, &head)
        .await?
        .ok_or(unavailable)?;
    let rows = snapshot
        .files
        .values()
        .map(|f| f.sections.len() as u64)
        .sum::<u64>();
    if head.namespace != loaded.config.namespace.name
        || head.recovering
        || manifest.namespace != head.namespace
        || manifest.incarnation != head.incarnation
        || manifest.publication_id != pointer.publication_id
        || manifest.sequence != pointer.sequence
        || manifest.lance_version != pointer.lance_version
        || !manifest.open_rejections.is_empty()
        || manifest.stats.rows < rows
        || !manifest
            .chains
            .get("folder")
            .is_some_and(|kinds| kinds.contains_key(&SyncKind::Content))
    {
        return Err(unavailable);
    }
    // PublicationStats includes document-state markers retained by Lance
    // after a delete. Only that source can account for any surplus. Require
    // exactly one live content row per scanned section at this revision.
    if manifest.stats.rows > rows {
        let dataset = fyrr_storage::pinned(&loaded.config, &head).await?;
        let markers = format!(
            "source_id = {}",
            fyrr_storage::sql(&crate::apply::state_source("folder"))
        );
        if dataset
            .count_rows(Some(content_rows(&snapshot.revision)))
            .await? as u64
            != rows
            || dataset.count_rows(Some(markers)).await? as u64 != manifest.stats.rows - rows
        {
            return Err(unavailable);
        }
    }
    reopen(project)?;
    Ok(snapshot)
}
