//! Prepare a whole authorized revision before the first publication call.
mod git;
#[cfg(test)]
mod tests;
use super::{Index, Project, RENDERERS, reclaim};
use crate::prepare::{self, ContentChange, Judged};
use crate::{Result, WriterError};
use fyrr_core::config::{Config, LoadedConfig, PermissionsMode, SourceConfig};
use fyrr_core::connector::{ChangeOp, DocumentChange, DocumentMetadata, Section, SyncKind};
use fyrr_core::limits::{Json, digest_json, record_revision, try_json_len};
use fyrr_core::mcp::SearchHit;
use fyrr_core::publication::ContentManifest;
use reqwest::Url;
use rustix::fs::{Mode, OFlags, openat};
use serde::{Deserialize, Serialize};
use serde_json::{Map, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, Read};
use std::ops::Range;
use std::os::unix::fs::MetadataExt;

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

/// Whether this can cite a file of the current commit in this worktree.
pub(super) fn is_current(project: &Project, uri: &str) -> bool {
    project.revision.as_deref().is_some_and(|revision| {
        uri.strip_prefix("fyrr-git://")
            .and_then(|rest| rest.strip_prefix(&project.worktree_id)?.strip_prefix('/'))
            .and_then(|rest| rest.strip_prefix(revision))
            .is_some_and(|path| path.starts_with('/'))
    })
}

/// The rows of this commit from any renderer that this build knows.
fn known_rows(revision: &str) -> String {
    let known: Vec<_> = RENDERERS
        .revisions(revision)
        .map(|known| format!("source_revision = {}", fyrr_storage::sql(&known)))
        .collect();
    format!("source_id = 'folder' AND ({})", known.join(" OR "))
}

fn content_rows(revision: &str) -> String {
    format!(
        "source_id = 'folder' AND source_revision = {}",
        fyrr_storage::sql(&RENDERERS.revision(revision))
    )
}

// A record's ref is where it was first published. Checking out the same
// commit under another name must not rewrite provenance or change the parser's
// metadata budget. The live branch stays on Snapshot and is always rechecked.
// The writer accepts a replay only if the entire reconstructed digest matches.
#[derive(Clone)]
struct Origin {
    branch: Option<String>,
    /// An older renderer published this commit.
    upgrade: bool,
    /// Paths that took too long to parse, so their text is published instead.
    /// A later attempt could finish in time and must not differ from that.
    slow: BTreeSet<String>,
    /// The length in bytes of each published section of a path, unless it has
    /// only one. A search uses these to find a hit again, because parsing
    /// could now run out of time.
    /// They can come from a receipt, so check what they select.
    sections: BTreeMap<String, Vec<usize>>,
}

/// The source revision and connector map of one published row.
async fn stored(
    dataset: &lance::Dataset,
    rows: &str,
) -> Result<Option<(String, serde_json::Value)>> {
    let bad = WriterError::PublicationUnavailable;
    let row = dataset
        .scan()
        .project(&["connector_map", "source_revision"])?
        .filter(rows)?
        .limit(Some(1), None)?
        .try_into_batch()
        .await?;
    if row.num_rows() == 0 {
        return Ok(None);
    }
    let revision = crate::apply::strings(&row, "source_revision")?.value(0);
    let maps = row
        .column_by_name("connector_map")
        .and_then(|column| {
            column
                .as_any()
                .downcast_ref::<arrow_array::LargeBinaryArray>()
        })
        .ok_or(bad)?;
    let map = serde_json::from_slice(maps.value(0)).map_err(|_| bad)?;
    Ok(Some((revision.to_owned(), map)))
}

async fn origin(project: &Project, config: &Config) -> Result<Origin> {
    let bad = WriterError::PublicationUnavailable;
    let revision = project.revision.as_deref().ok_or(bad)?;
    let head = fyrr_storage::optional_head(config).await?.ok_or(bad)?;
    let new = Origin {
        branch: project.branch.clone(),
        upgrade: false,
        slow: BTreeSet::new(),
        sections: BTreeMap::new(),
    };
    if head.content.is_none() {
        return Ok(new);
    }
    let dataset = fyrr_storage::pinned(config, &head).await?;
    let Some((rendered, map)) = stored(&dataset, &known_rows(revision)).await? else {
        return Ok(new);
    };
    let upgrade = rendered != RENDERERS.revision(revision);
    if map["worktree_id"] != project.worktree_id || map["commit_sha"] != revision {
        return Err(bad);
    }
    let branch = match map.get("ref") {
        Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::String(name)) if name.starts_with("refs/heads/") => {
            Some(name.clone())
        }
        _ => return Err(bad),
    };
    Ok(Origin {
        branch,
        upgrade,
        ..new
    })
}

/// A slow machine is no reason to replace published syntax. An older renderer's
/// text has none to lose, so only such a file may become text in an upgrade.
async fn keeps_syntax(config: &Config, origin: &Origin, revision: &str) -> Result<()> {
    if !origin.upgrade || origin.slow.is_empty() {
        return Ok(());
    }
    let head = fyrr_storage::optional_head(config)
        .await?
        .ok_or(WriterError::PublicationUnavailable)?;
    let dataset = fyrr_storage::pinned(config, &head).await?;
    for path in &origin.slow {
        let id = fyrr_storage::sql(path);
        let rows = format!("{} AND root_id = {id}", known_rows(revision));
        let prior = stored(&dataset, &rows).await?;
        if prior.is_none_or(|(_, map)| map["extraction_status"] != "text_fallback") {
            return Err(WriterError::BatchInvalid);
        }
    }
    Ok(())
}

/// The section with this record ID, and the byte where it starts.
fn find(path: &str, sections: Vec<Section>, record: &str) -> Option<(usize, Section)> {
    let mut start = 0;
    for section in sections {
        if digest_json(&json!([path, section.location]), Json::Compact) + ":0" == record {
            return Some((start, section));
        }
        start += section.text.len();
    }
    None
}

/// Also returns whether parsing ran out of time. See [`crate::code::extract`].
fn document(
    project: &Project,
    origin: &Origin,
    revision: &str,
    path: &str,
    blob: &str,
    data: &[u8],
) -> io::Result<(DocumentChange, bool)> {
    let invalid = io::ErrorKind::InvalidData;
    // The local connector map is private to this worktree. Never store absolute paths.
    let repo = project
        .shared
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or(invalid)?;
    let mut map = Map::from_iter([
        ("repo".to_owned(), json!(repo)),
        ("ref".to_owned(), json!(origin.branch)),
        ("worktree_id".to_owned(), json!(project.worktree_id)),
        ("blob_sha".to_owned(), json!(blob)),
    ]);
    let slow = origin.slow.contains(path);
    let (sections, timeout) = crate::code::extract(path, revision, data, &mut map, slow);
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
    let document = DocumentChange {
        op: ChangeOp::Upsert,
        root_id: path.to_owned(),
        source_revision: Some(RENDERERS.revision(revision)),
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
    };
    Ok((document, timeout))
}

/// One complete scan of the commit. Every blob was verified and every file was
/// readable or absent.
pub(super) struct Snapshot {
    worktree: String,
    branch: Option<String>,
    origin: Origin,
    revision: String,
    /// The blob ID and size of each eligible path.
    files: BTreeMap<String, (String, usize)>,
    /// Eligible paths whose file is edited or deleted. Never search these.
    skipped: BTreeSet<String>,
    /// No commit indexed here had an eligible file yet, so nothing is published.
    unpublished: bool,
}

/// Left after this executable has rendered, published and checked a commit.
/// The next search repeats every check except rendering the same bytes.
#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Receipt {
    inputs: String,
    cursor: String,
    publication_id: String,
    rows: u64,
    slow: BTreeSet<String>,
    sections: BTreeMap<String, Vec<usize>>,
}

/// Everything besides the Git objects that decides how a commit is rendered.
fn inputs(project: &Project, config: &Config, origin: &Origin) -> Option<String> {
    // Linux keeps this link on the running file, even after an upgrade
    // replaces its path. Any change to that file moves ctime, so a different
    // parser can never match. Without the link, every search renders again.
    let exe = fs::metadata("/proc/self/exe").ok()?;
    Some(digest_json(
        &json!([
            [exe.dev(), exe.ino(), exe.size()],
            [exe.mtime(), exe.mtime_nsec(), exe.ctime(), exe.ctime_nsec()],
            [
                project.root.to_str()?,
                project.state.to_str()?,
                project.shared.to_str()?
            ],
            project.worktree_id,
            project.revision,
            origin.branch,
            config,
        ]),
        Json::Compact,
    ))
}

struct Stage {
    changes: Vec<ContentChange>,
    bytes_left: u64,
    rows_left: u64,
}

impl Stage {
    fn push(
        &mut self,
        config: &Config,
        source: &SourceConfig,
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
        // The syntax extractor emits located sections of at most 4 KiB.
        // Match prepare/page.rs exactly, rejecting unexpected chunking.
        if judged.change.sections.iter().any(|section| {
            section.location.is_none()
                || section.text.len() > crate::chunk::MAX_BYTES
                || section.readers.is_some()
                || section.vector.is_some()
        }) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        self.changes.push(ContentChange::Write(judged, None));
        Ok(())
    }
}

/// Without `render`, only verify the objects and the files. No documents return.
fn collect(
    project: &Project,
    config: &Config,
    mut origin: Origin,
    render: bool,
) -> Result<(Snapshot, Vec<DocumentChange>)> {
    let revision = project
        .revision
        .as_deref()
        .ok_or(WriterError::SourceInvalid)?;
    let source = source(config)?;
    let limits = crate::batch::Limits::for_source(config, source);
    let mut files = BTreeMap::new();
    let mut skipped = BTreeSet::new();
    let mut stage = Stage {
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
            // The Git tree supplies the indexed bytes. A file that no longer
            // has them must never participate in ranking. Failing to inspect
            // a file is not an edit, so it still fails the whole scan.
            if current(project, path, data.len())?.as_deref() != Some(data) {
                skipped.insert(path.to_owned());
            }
            let proof = (blob.to_owned(), data.len());
            if files.insert(path.to_owned(), proof).is_some() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            if !render {
                return Ok(());
            }
            let (document, timeout) = document(project, &origin, revision, path, blob, data)?;
            if timeout {
                origin.slow.insert(path.to_owned());
            }
            stage.push(config, source, document)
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
            origin,
            revision: revision.to_owned(),
            files,
            skipped,
            unpublished: false,
        },
        documents,
    ))
}

// Descend only paths already accepted by the committed tree scan.
fn readable(project: &Project, path: &str) -> io::Result<File> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK;
    let mut dir = File::from(
        rustix::fs::open(&project.root, flags | OFlags::DIRECTORY, Mode::empty())
            // A missing worktree does not mean that its files were deleted.
            .map_err(|_| io::ErrorKind::PermissionDenied)?,
    );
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

/// The file's bytes if it still has the committed size, or None if it was
/// edited or deleted. A denied file, a link or another replacement is an error.
fn current(project: &Project, path: &str, size: usize) -> io::Result<Option<Vec<u8>>> {
    let file = match readable(project, path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        file => file?,
    };
    if file.metadata()?.len() != size as u64 {
        return Ok(None);
    }
    let mut data = Vec::with_capacity(size);
    file.take(size as u64 + 1).read_to_end(&mut data)?;
    Ok((data.len() == size).then_some(data))
}

/// The file's text, only while it is the committed blob.
fn committed(project: &Project, path: &str, blob: &str, size: usize) -> io::Result<String> {
    let denied = io::ErrorKind::PermissionDenied;
    let data = current(project, path, size)?
        .filter(|data| git::matches_oid(blob, "blob", data))
        .ok_or(denied)?;
    String::from_utf8(data).map_err(|_| denied.into())
}

/// Where the passage shows the whole query as written. The characters around a
/// match come from the file, so neither a longer name nor one that the passage
/// cuts counts.
fn whole(file: &str, passage: Range<usize>, query: &str) -> Option<usize> {
    let query = query.trim();
    if query.is_empty() {
        return None;
    }
    // A combining accent belongs to the letter before it.
    let word = |c: char| c.is_alphanumeric() || matches!(c, '_' | '\u{300}'..='\u{36f}');
    file[passage.clone()]
        .match_indices(query)
        .map(|(at, _)| passage.start + at)
        .find(|&at| {
            let (before, after) = (&file[..at], &file[at + query.len()..]);
            !(query.starts_with(word) && before.ends_with(word)
                || query.ends_with(word) && after.starts_with(word))
        })
}

impl Snapshot {
    pub(super) fn revision_and_file_count(&self) -> (&str, usize) {
        (&self.revision, self.files.len())
    }

    pub(super) fn skipped(&self) -> &BTreeSet<String> {
        &self.skipped
    }

    pub(super) fn unpublished(&self) -> bool {
        self.unpublished
    }

    /// Check one hit against the committed bytes and its section. Returns its
    /// title with a line number when the search located a match: the line of the
    /// whole query if the passage shows it, else of the first matching token. The
    /// range of that match counts characters of the record, as highlights do.
    fn verify(
        &self,
        project: &Project,
        hit: &SearchHit,
        query: &str,
    ) -> io::Result<Option<(String, [u32; 2])>> {
        let revision = self.revision.as_str();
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
        let (blob, size) = self.files.get(path).ok_or(denied)?;
        let text = committed(project, path, blob, *size)?;
        let (file, data) = (text.as_str(), text.as_bytes());
        // The hit's record ID confirms the lengths. Without a match, render again.
        let single = [file.len()];
        let lengths = self.origin.sections.get(path);
        let known = crate::code::cut(file, lengths.map_or(&single[..], Vec::as_slice))
            .and_then(|sections| find(path, sections, &hit.record_id));
        let (start, section) = if let Some(known) = known {
            known
        } else {
            let (doc, _) = document(project, &self.origin, revision, path, blob, data)?;
            find(path, doc.sections, &hit.record_id).ok_or(denied)?
        };
        let text = section.text.as_str();
        if hit.revision != record_revision("folder", path, &hit.record_id, text)
            || hit.content.as_deref().is_some_and(|s| s != text)
        {
            return Err(denied.into());
        }
        let Some(excerpt) = &hit.excerpt else {
            return Ok(None);
        };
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
        let Some(&[from, to]) = excerpt.highlights.as_deref().and_then(|h| h.first()) else {
            return Ok(None);
        };
        if from < excerpt.start || from >= to || to > excerpt.end {
            return Err(denied.into());
        }
        let offset = |chars: u32| {
            let at = text.char_indices().nth(chars as usize);
            start + at.map_or(text.len(), |(at, _)| at)
        };
        let passage = offset(excerpt.start)..offset(excerpt.end);
        let chars = |text: &str| u32::try_from(text.chars().count()).map_err(|_| denied);
        let cited = match whole(file, passage.clone(), query) {
            Some(at) => {
                let from = excerpt.start + chars(&file[passage.start..at])?;
                [from, from + chars(query.trim())?]
            }
            None => [from, to],
        };
        let at = offset(cited[0]);
        let line = 1 + data[..at].iter().filter(|&&b| b == b'\n').count();
        let suffix = if crate::code::text_only(path, data) {
            " [text only, no grammar]"
        } else {
            ""
        };
        Ok(Some((format!("{path}:{line}{suffix}"), cited)))
    }

    /// The path and committed text of the indexed file behind a citation. None for
    /// any other URI and for a file that is edited or deleted.
    pub(super) fn cited(&self, project: &Project, uri: &str) -> Result<Option<(String, String)>> {
        self.check(project)?;
        let file = self.files.iter().find(|(path, _)| {
            source_uri(&self.worktree, &self.revision, path).is_ok_and(|known| known == uri)
        });
        let Some((path, (blob, size))) = file.filter(|(path, _)| !self.skipped.contains(*path))
        else {
            return Ok(None);
        };
        let text = committed(project, path, blob, *size)
            .map_err(|_| WriterError::AuthorizationUnavailable)?;
        Ok(Some((path.clone(), text)))
    }

    /// Whether this scan is of the project's commit, and that is still HEAD.
    fn check(&self, project: &Project) -> Result<()> {
        if project.worktree_id != self.worktree
            || project.branch != self.branch
            || project.revision.as_ref() != Some(&self.revision)
        {
            return Err(WriterError::AuthorizationUnavailable);
        }
        reopen(project).map(drop)
    }

    /// All hits must pass before any bytes or counts can be printed.
    pub(super) fn authorize(
        &self,
        project: &Project,
        hits: &mut [SearchHit],
        query: &str,
    ) -> Result<()> {
        let denied = WriterError::AuthorizationUnavailable;
        if hits.len() > fyrr_core::limits::mcp::MAX_SEARCH_LIMIT as usize {
            return Err(denied);
        }
        self.check(project)?;
        for hit in hits {
            if let Some((title, cited)) = self.verify(project, hit, query).map_err(|_| denied)? {
                hit.title = Some(title);
                // The terminal shows the part of the passage around this match.
                if let Some(excerpt) = &mut hit.excerpt {
                    excerpt.highlights = Some(vec![cited]);
                }
            }
        }
        reopen(project)?;
        Ok(())
    }
}

/// The caller holds the project lock. To `update`, it has also created the private
/// namespace. Otherwise this writes nothing, and a commit that is not published
/// as this build renders it is an error.
pub(super) async fn refresh(index: &Index, update: bool) -> Result<Snapshot> {
    let (project, loaded) = (&index.project, &index.loaded);
    let current = reopen(project)?;
    check_config(&current, &loaded.config)?;
    let config = loaded.config.clone();
    let mut origin = origin(&current, &config).await?;
    let inputs = inputs(&current, &config, &origin);
    let path = project.state.join("snapshot.json");
    let receipt = fs::read(&path)
        .ok()
        .and_then(|data| serde_json::from_slice::<Receipt>(&data).ok());
    // Render a commit the same way again, also in another build of this renderer.
    if let Some(receipt) = &receipt
        && let Some(oid) = &current.revision
        && RENDERERS.cursor_revision(&receipt.cursor).ok() == Some(&RENDERERS.revision(oid))
    {
        origin.slow.clone_from(&receipt.slow);
        origin.sections.clone_from(&receipt.sections);
    }
    // A receipt can only confirm. Anything else is decided by a full scan.
    if let Some(receipt) = &receipt
        && inputs.as_ref() == Some(&receipt.inputs)
        && let Ok((snapshot, _)) =
            Box::pin(publish(index, origin.clone(), Some(receipt), update)).await
    {
        return Ok(snapshot);
    }
    let (snapshot, next) = Box::pin(publish(index, origin, None, update)).await?;
    if update && let (Some(inputs), Some(mut next)) = (inputs, next) {
        next.inputs = inputs;
        if receipt.as_ref() != Some(&next) {
            // Losing the receipt only costs the next search a full scan.
            let _ = crate::folder::publish(&path, &json!(next).to_string());
        }
    }
    Ok(snapshot)
}

/// Scan the whole commit and confirm that exactly this tree is served. With a
/// receipt, confirm its publication instead of rendering and publishing. Without
/// `update`, render only to confirm. An index that never had a file to publish
/// leaves no receipt.
#[allow(clippy::print_stderr)]
async fn publish(
    index: &Index,
    origin: Origin,
    receipt: Option<&Receipt>,
    update: bool,
) -> Result<(Snapshot, Option<Receipt>)> {
    let (project, loaded) = (&index.project, &index.loaded);
    let (current, config) = (reopen(project)?, loaded.config.clone());
    let render = receipt.is_none();
    let (mut snapshot, documents) =
        tokio::task::spawn_blocking(move || collect(&current, &config, origin, render))
            .await
            .map_err(|_| WriterError::RuntimeUnavailable)??;
    // A grant may have disappeared while another file was being parsed.
    // Reopen every eligible path under the worktree lock, then verify HEAD
    // again immediately before handing the complete tree to the writer.
    for path in snapshot.files.keys() {
        match readable(project, path) {
            Err(error)
                if error.kind() == io::ErrorKind::NotFound && snapshot.skipped.contains(path) => {}
            Err(_) => return Err(WriterError::AuthorizationUnavailable),
            Ok(_) => {}
        }
    }
    reopen(project)?;
    check_config(project, &loaded.config)?;
    keeps_syntax(&loaded.config, &snapshot.origin, &snapshot.revision).await?;
    if render {
        snapshot.origin.sections = documents
            .iter()
            .filter(|d| d.sections.len() > 1)
            .map(|d| {
                let lengths = d.sections.iter().map(|s| s.text.len()).collect();
                (d.root_id.clone(), lengths)
            })
            .collect();
    }
    // The sync owner binds this exact document set to the OID, finishes
    // reconciliation and confirms the commit before returning success.
    let scanned = documents.iter().map(|d| d.sections.len() as u64).sum();
    let (cursor, rows, published) = if let Some(receipt) = receipt {
        crate::python::check_git_snapshot(loaded, RENDERERS, &snapshot.revision, &receipt.cursor)
            .await?;
        (receipt.cursor.clone(), receipt.rows, false)
    } else if !update {
        let end = crate::python::tree_cursor(RENDERERS, &snapshot.revision, &documents);
        crate::python::check_git_snapshot(loaded, RENDERERS, &snapshot.revision, &end).await?;
        (end, scanned, false)
    } else {
        let (end, published) =
            crate::python::sync_git_snapshot(loaded, RENDERERS, &snapshot.revision, documents)
                .await?;
        (end, scanned, published)
    };
    if render && snapshot.files.is_empty() && unpublished(index, &cursor).await? {
        reopen(project)?;
        snapshot.unpublished = true;
        return Ok((snapshot, None));
    }
    let confirmed = receipt.map(|receipt| receipt.publication_id.as_str());
    let mut manifest = served(loaded, &snapshot.revision, rows, confirmed).await?;
    // Only a new publication replaces a copy. A scan of an unchanged commit,
    // such as after losing the receipt, must not write to storage.
    if published && reclaim::due(&loaded.config, &manifest) {
        if let Err(error) = reclaim::run(index, manifest.publication_id).await {
            eprintln!(
                "warning: cleanup of old copies of this worktree's index did not finish: {error}"
            );
        }
        // Maintenance can publish the same rows again. Check what it left,
        // also after a failure, before anything is read from it.
        crate::python::check_git_snapshot(loaded, RENDERERS, &snapshot.revision, &cursor).await?;
        manifest = served(loaded, &snapshot.revision, rows, None).await?;
    }
    reopen(project)?;
    let receipt = Receipt {
        inputs: String::new(),
        cursor,
        publication_id: manifest.publication_id,
        rows,
        slow: snapshot.origin.slow.clone(),
        sections: snapshot.origin.sections.clone(),
    };
    Ok((snapshot, Some(receipt)))
}

/// Whether nothing was ever published here, after an empty tree was confirmed
/// at `cursor`. Any sign of a lost publication is an error, never an empty index.
async fn unpublished(index: &Index, cursor: &str) -> Result<bool> {
    let (project, loaded) = (&index.project, &index.loaded);
    let unavailable = WriterError::PublicationUnavailable;
    let head = fyrr_storage::optional_head(&loaded.config)
        .await?
        .ok_or(unavailable)?;
    if head.content.is_some() {
        return Ok(false);
    }
    // Only a verified publication leaves a receipt.
    let receipt = project.state.join("snapshot.json").symlink_metadata();
    if !receipt.is_err_and(|error| error.kind() == io::ErrorKind::NotFound)
        || head.namespace != loaded.config.namespace.name
        || head.recovering
        || !head.rejected_envelope_ids.is_empty()
    {
        return Err(unavailable);
    }
    // Without content, this also requires a cursor that names no envelope.
    let revision = project.revision.as_deref().ok_or(unavailable)?;
    crate::python::check_git_snapshot(loaded, RENDERERS, revision, cursor).await?;
    Ok(true)
}

/// The served manifest, if it holds exactly the `rows` of this commit. With
/// `confirmed`, it must also be that publication.
async fn served(
    loaded: &LoadedConfig,
    revision: &str,
    rows: u64,
    confirmed: Option<&str>,
) -> Result<ContentManifest> {
    let (store, root) = fyrr_storage::namespace_store(&loaded.config)?;
    let head = fyrr_storage::head_in(store.as_ref(), &root)
        .await?
        .ok_or(WriterError::PublicationUnavailable)?;
    let unavailable = WriterError::PublicationUnavailable;
    let pointer = head.content.as_ref().ok_or(unavailable)?;
    let manifest = crate::commit::previous_manifest(store.as_ref(), &root, &head)
        .await?
        .ok_or(unavailable)?;
    if confirmed.is_some_and(|id| id != pointer.publication_id)
        || head.namespace != loaded.config.namespace.name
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
        if dataset.count_rows(Some(content_rows(revision))).await? as u64 != rows
            || dataset.count_rows(Some(markers)).await? as u64 != manifest.stats.rows - rows
        {
            return Err(unavailable);
        }
    }
    Ok(manifest)
}
