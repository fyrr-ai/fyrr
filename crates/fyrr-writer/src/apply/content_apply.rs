use super::steps::STEP_BYTES;
use super::verify::{PAGE_MIN_ROOTS, PAGE_ROOTS, PAGE_ROWS};
use super::*;
use std::collections::HashSet;

/// The stored state of the documents that a run of the envelopes of a step
/// name, read once for the run: the dataset does not change until the step is
/// staged, and no two envelopes of a step name one document. By source: the
/// state of each document, and the readers of each stored row of the documents
/// the run writes again. An envelope alone in its run or in its source, or with
/// filters, reads its own, and so does each envelope of a source whose read
/// failed or held more than a run holds, after its own checks, as one read
/// alone.
#[derive(Debug, Default)]
pub(crate) struct StepState(BTreeMap<String, (BTreeMap<String, DocumentState>, RecordReaders)>);

impl StepState {
    /// The runs of `step` whose state one read holds: no more roots than one
    /// page of a scan reads ([`PAGE_ROOTS`]) and no more stored rows than
    /// [`PAGE_ROWS`], or one envelope that is over them alone, which
    /// reads as it would without the run. A run ends only between envelopes.
    /// The rows are those the envelopes declare; what the stored rows hold is
    /// bounded as they are read ([`StepState::read`]).
    pub(crate) fn runs<'a, 'b>(
        step: &'b [&'a PreparedEnvelope],
    ) -> impl Iterator<Item = &'b [&'a PreparedEnvelope]> {
        let size = |envelope: &PreparedEnvelope| match &envelope.payload {
            EnvelopePayload::Content(payload) => payload
                .documents
                .iter()
                .fold((0, 0), |(roots, rows): (usize, u64), d| {
                    (roots + 1, rows + stored_rows(d))
                }),
            _ => (0, 0),
        };
        let (mut start, mut roots, mut rows) = (0, 0, 0);
        let mut runs = Vec::new();
        for (at, envelope) in step.iter().enumerate() {
            let (more, more_rows) = size(envelope);
            if at > start && (roots + more > PAGE_ROOTS || rows + more_rows > PAGE_ROWS) {
                runs.push(&step[start..at]);
                (start, roots, rows) = (at, 0, 0);
            }
            (roots, rows) = (roots + more, rows + more_rows);
        }
        if start < step.len() {
            runs.push(&step[start..]);
        }
        runs.into_iter()
    }

    /// The state of what `run` names, by source. An envelope the commit refuses
    /// for its profile is left out, and one with filters, or alone in its run
    /// or in its source, reads its own: a source is read once for two
    /// envelopes or more, in at most two scans a page, so never more often
    /// than its envelopes would alone. The readers of stored rows are read only
    /// for the documents written again, and a source whose stored rows hold
    /// more readers than the run has left, [`PAGE_ROWS`] rows and
    /// [`STEP_BYTES`] of tokens, is left to its envelopes.
    pub(crate) async fn read(
        config: &Config,
        dataset: &Dataset,
        run: &[&PreparedEnvelope],
    ) -> Result<Self> {
        if run.len() < 2 {
            return Ok(Self::default());
        }
        let mut named: BTreeMap<&str, (usize, Vec<String>, BTreeSet<&str>)> = BTreeMap::new();
        for envelope in run {
            let EnvelopePayload::Content(payload) = &envelope.payload else {
                continue;
            };
            if payload.filter_writes.is_some() || !same_profile(config, payload) {
                continue;
            }
            let (envelopes, roots, rewritten) = named.entry(&envelope.source_id).or_default();
            *envelopes += 1;
            roots.extend(payload.documents.iter().map(|d| d.root_id.clone()));
            rewritten.append(&mut written_again(&payload.documents));
        }
        let mut state = Self::default();
        let mut left = (PAGE_ROWS, STEP_BYTES);
        let shared = named
            .into_iter()
            .filter(|(_, (envelopes, ..))| *envelopes > 1);
        for (source, (_, roots, rewritten)) in shared {
            let (again, others): (Vec<String>, Vec<String>) = roots
                .into_iter()
                .partition(|root| rewritten.contains(root.as_str()));
            let mut held = left;
            let read = async {
                let none = BTreeSet::new();
                let mut read = state_within(dataset, source, &others, &none, &mut held).await?;
                let (states, readers) =
                    state_within(dataset, source, &again, &rewritten, &mut held).await?;
                read.0.extend(states);
                read.1.extend(readers);
                Ok::<_, WriterError>(read)
            };
            // A scan that fails, what a stored document holds or more readers
            // than the run has left fail the read: each envelope then reads
            // alone, once its own checks passed, so that a failure is that of
            // an envelope the commit applies, as without the run.
            if let Ok(read) = read.await {
                state.0.insert(source.to_owned(), read);
                left = held;
            }
        }
        Ok(state)
    }
}

/// The stored rows a run holds the readers of for `document`, by what it says:
/// a replacement writes its records again, a delete holds none, and a patch
/// holds what is stored, as many as a page of `verify_publication` counts.
fn stored_rows(document: &EnvelopeDocument) -> u64 {
    match document.intent {
        DocumentIntent::Replace => u64::from(document.records),
        DocumentIntent::Delete => 0,
        DocumentIntent::Patch => PAGE_ROWS / PAGE_MIN_ROOTS as u64,
    }
}

/// Whether `payload` was prepared with the namespace's embedding and chunk
/// profile; the commit refuses one that was not.
fn same_profile(config: &Config, payload: &ContentPayload) -> bool {
    payload.embedding == config.embedding.identity()
        && payload.chunk_profile == crate::prepare::chunk_identity()
}

/// The documents of a change whose rows it writes again, which are compared
/// with what they held: a delete narrows anyway, and a replacement without
/// records writes nothing.
fn written_again(documents: &[EnvelopeDocument]) -> BTreeSet<&str> {
    documents
        .iter()
        .filter(|d| {
            d.intent != DocumentIntent::Delete
                && (d.intent != DocumentIntent::Replace || d.records > 0)
        })
        .map(|d| d.root_id.as_str())
        .collect()
}

/// Envelopes excluded by deferred `verify_files` on a warm commit, matching
/// what `accept_envelopes` excludes before grouping on a first publication.
#[derive(Debug, Default)]
pub(crate) struct DeferredFiles {
    /// API writes whose staged file was transiently unreadable.
    pub(crate) unread: Vec<String>,
    /// Envelopes refused by `verify_files` (missing, tampered, invalid
    /// fragment metadata, or connector unread).
    pub(crate) refused: Vec<String>,
}

/// Verifies the staged files of one content `envelope` through `dataset`'s
/// `ObjectStore` on a warm commit whose `accept::refusal` skipped
/// `verify_files`. Runs before conflict grouping, `check_table`, and
/// `same_profile` (matching `refusal` -> `content` ordering on a first
/// publication) and captures each file's `(e_tag, version, size)` pin so
/// [`content`] binds its Lance scan to the exact verified object version.
///
/// An API write's transient `StorageUnavailable` is recorded in
/// `deferred.unread`, and any other refusal is recorded in both `rejected` and
/// `deferred.refused`.
pub(crate) async fn verify_deferred(
    config: &Config,
    dataset: &Dataset,
    envelope: &PreparedEnvelope,
    scratch: &mut super::StagedScratch,
    rejected: &mut Vec<String>,
    deferred: &mut DeferredFiles,
) -> Result<Option<super::VerifiedFragments>> {
    let EnvelopePayload::Content(payload) = &envelope.payload else {
        return Err(WriterError::EnvelopeInvalid);
    };
    match super::verify_files_in(config, dataset, envelope, payload, false, scratch).await {
        Ok(verified) => Ok(Some(verified)),
        // Local scratch exhaustion or I/O failure must abort and retry the
        // commit tick rather than permanently rejecting a valid envelope.
        Err(error) if error == crate::scratch::ERROR => Err(crate::scratch::UNAVAILABLE),
        Err(error)
            if error.is_storage_unavailable()
                && envelope.source_id == fyrr_core::connector::API_SOURCE_ID =>
        {
            deferred.unread.push(envelope.envelope_id.clone());
            Ok(None)
        }
        Err(reason) => {
            reject(config, envelope, reason.as_str(), rejected).await?;
            deferred.refused.push(envelope.envelope_id.clone());
            Ok(None)
        }
    }
}

enum Revision {
    Apply,
    // Connectors may replay a revision. The API requires a new one.
    Replay,
    Conflict,
}

/// Decide from the version seen by the producer and the current document.
/// A delete wins over a replacement that saw neither the delete nor a later head.
fn revision(
    envelope: &PreparedEnvelope,
    document: &EnvelopeDocument,
    old: Option<&DocumentState>,
) -> Revision {
    let Some(old) = old else {
        return if document.expected_prior_revision.is_some() {
            Revision::Conflict
        } else {
            Revision::Apply
        };
    };
    let replace = document.intent == DocumentIntent::Replace;
    if replace
        && old.deleted
        && !old
            .delete_sequence
            .is_some_and(|deleted| envelope.sequence > deleted)
        && envelope
            .base_head
            .as_ref()
            .is_none_or(|b| b.content_sequence < old.publication_sequence)
    {
        return Revision::Conflict;
    }
    let live = !old.deleted && !old.content_purged;
    let orders = document.revision_order.zip(old.revision_order);
    let prior = if live { old.revision.as_ref() } else { None };
    // A policy change can replace the same source revision. Never override
    // a newer order, an unrelated revision, or a stale expected predecessor.
    let refresh = (document.pre_index.is_some() || (replace && old.deleted))
        && document.pre_index != old.pre_index
        && (live || old.pre_index.is_some())
        && document.source_revision == old.revision
        && document.expected_prior_revision.as_ref() == prior
        && (document.records > 0 || document.intent == DocumentIntent::Delete);
    if (replace && live && document.source_revision == old.revision && !refresh)
        || orders.is_some_and(|(incoming, applied)| {
            incoming < applied || (incoming == applied && !old.content_purged && !refresh)
        })
    {
        return Revision::Replay;
    }
    // A rowless replacement can only confirm the revision already served.
    if (replace && document.records == 0)
        || (orders.is_none() && document.expected_prior_revision.as_ref() != prior)
    {
        return Revision::Conflict;
    }
    Revision::Apply
}

pub(crate) enum PreparedRows {
    Memory(RecordBatch),
    Files(super::VerifiedFragments),
}

/// A schema change can append scalar attributes while the request waits for
/// publication. Match the null columns a scan of the old fragment would return.
fn queued_rows(config: &Config, dataset: &Dataset, batch: RecordBatch) -> Result<RecordBatch> {
    let table = &dataset.schema().fields;
    if table.len() == batch.num_columns() {
        return Ok(batch);
    }
    let (schema, mut columns, rows) = batch.into_parts();
    let mut fields = schema.fields().to_vec();
    let added = table
        .get(fields.len()..)
        .ok_or(WriterError::ChangedRowsInvalid)?;
    for field in added {
        let kind = config
            .namespace
            .settings
            .attributes
            .get(&field.name)
            .ok_or(WriterError::ChangedRowsInvalid)?;
        let ty = kind.arrow_type();
        columns.push(arrow_array::new_null_array(&ty, rows));
        fields.push(Arc::new(arrow_schema::Field::new(&field.name, ty, true)));
    }
    RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns)
        .map_err(|_| WriterError::ChangedRowsInvalid)
}

/// Stage one bounded envelope of a step against the actual currently
/// published/locally rebased pin, whose stored state `step` holds. Old fragments
/// stay untouched. The committer writes the accepted rows of this envelope.
/// Prepared rows come from the API queue or from fragments already bound
/// by [`verify_deferred`] on a warm commit. When `verified_fragments` is
/// `None` (a first publication or direct call), this call runs
/// [`verified_staged`] and propagates `StorageUnavailable` to retry.
/// A refusal of the envelope adds its ID to
/// `rejected` and gives no rows; the documents it replaces and those its
/// filters may write in place of a change are added to `written`. Returns the
/// roots it changes that have stored rows, which the step deletes, their new
/// rows and whether it narrows who reads them.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn content(
    config: &Config,
    dataset: &Dataset,
    envelope: &PreparedEnvelope,
    verified_fragments: Option<PreparedRows>,
    step: &mut StepState,
    sequence: u64,
    rejected: &mut Vec<String>,
    written: &mut Written,
) -> Result<(Vec<String>, Vec<RecordBatch>, bool)> {
    let EnvelopePayload::Content(payload) = &envelope.payload else {
        return Err(WriterError::EnvelopeInvalid);
    };
    super::check_table(payload, Some(dataset))?;
    let mut refuse = async |reason: &str| {
        reject(config, envelope, reason, rejected).await?;
        Ok((Vec::new(), Vec::new(), false))
    };
    if !same_profile(config, payload) {
        return refuse("envelope_profile_mismatch").await;
    }
    let staged_res = match verified_fragments {
        Some(PreparedRows::Memory(batch)) => queued_rows(config, dataset, batch)
            .and_then(|rows| super::staged::check_rows(config, envelope, payload, rows)),
        Some(PreparedRows::Files(verified)) => {
            super::staged::verified_staged_fragments(
                config, dataset, envelope, payload, verified, false,
            )
            .await
        }
        None => verified_staged(config, dataset, envelope, false).await,
    };
    let staged = match staged_res {
        Ok(rows) => rows,
        Err(error) if error.is_storage_unavailable() => return Err(error),
        Err(reason) => return refuse(reason.as_str()).await,
    };
    // Evaluate filters once against the state left by earlier envelopes.
    // Judge expiry and record retries at one instant for the whole request.
    let now = fyrr_core::clock::now().timestamp_millis();
    let documents =
        match with_filter_writes(config, dataset, envelope, payload, written, now).await? {
            Ok(documents) => documents,
            Err(reason) => return refuse(reason.as_str()).await,
        };
    // The staged rows of each root, in their order: a replacement takes its
    // own rows without looking at the others'.
    let mut staged_rows: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    let staged_roots = strings(&staged, "root_id")?;
    for row in 0..staged.num_rows() {
        staged_rows
            .entry(staged_roots.value(row))
            .or_default()
            .push(row);
    }
    let mut own;
    let read = step.0.get_mut(&envelope.source_id);
    let (previous, readers) = match read.filter(|_| payload.filter_writes.is_none()) {
        Some((previous, readers)) => (&*previous, readers),
        None => {
            let roots: Vec<_> = documents.iter().map(|d| d.root_id.clone()).collect();
            let rewritten = written_again(&documents);
            own = content_state(dataset, &envelope.source_id, &roots, &rewritten).await?;
            let (previous, readers) = &mut own;
            (&*previous, readers)
        }
    };
    // Check the whole request before any conditional skips or mutations.
    // The state includes delete markers and earlier steps of this group.
    if let Some(&issued) = written.issued.get(&envelope.envelope_id)
        && documents.iter().any(|d| {
            previous
                .get(&d.root_id)
                .is_some_and(|s| s.publication_sequence > issued)
        })
    {
        written.stale.insert(envelope.envelope_id.clone());
        return Ok((Vec::new(), Vec::new(), false));
    }
    // A request with filters has already tested each condition before merging changes.
    let met = if payload.filter_writes.is_none() {
        conditions_met(
            config,
            dataset,
            &envelope.source_id,
            &documents,
            previous,
            now,
        )
        .await?
    } else {
        BTreeMap::new()
    };
    let fixed_readers = config
        .sources
        .iter()
        .find(|s| s.id == envelope.source_id)
        .filter(|s| s.permissions == fyrr_core::config::PermissionsMode::Fixed)
        .map(|s| {
            let hasher = fyrr_storage::Hasher::new(config);
            SourceTokens::new(config, &hasher, &s.id).readers(&s.readers, &[])
        })
        .transpose()?;
    // An API envelope is one request: it is applied whole or refused whole,
    // and a change that would not advance a document is a refusal, not a skip.
    let api = envelope.source_id == fyrr_core::connector::API_SOURCE_ID;

    let marker = |root: &str, state: &DocumentState| {
        marker_row(
            config.embedding.vector_dimensions(),
            config.namespace.settings.dense_element,
            &envelope.source_id,
            root,
            state,
        )
    };
    let mut acl_changed = false;
    let mut changed = Vec::new();
    let mut output = Vec::new();
    let mut rows = super::row_state::ApiRows::default();
    let mut replaced = BTreeMap::new();
    let mut deleted = BTreeSet::new();
    // The rows and bytes of the stored rows a patch loads, held until they are
    // written.
    let mut held = (0u64, 0u64);
    let mut patched = Patched {
        dataset,
        source: &envelope.source_id,
        roots: documents
            .iter()
            .filter(|d| d.patch.is_some() && d.intent != DocumentIntent::Delete)
            .map(|d| d.root_id.clone())
            .collect(),
        // Only look further ahead for a request of unconditional API
        // patches. A mixed request can skip most of its patches.
        page_size: if api
            && documents.len() > PATCH_PAGE
            && documents
                .iter()
                .all(|d| d.intent == DocumentIntent::Patch && d.condition.is_none())
        {
            API_PATCH_PAGE
        } else {
            PATCH_PAGE
        },
        next: 0,
        page: BTreeMap::new(),
    };
    for (at, document) in documents.iter().enumerate() {
        let old = previous.get(&document.root_id);
        // A patch never creates a document: one that is not there is skipped.
        if document.intent == DocumentIntent::Patch
            && old.is_none_or(|old| old.deleted || old.content_purged)
        {
            continue;
        }
        if document.condition.is_some() && payload.filter_writes.is_none() {
            match met[&at] {
                None => return refuse("document_invalid").await,
                Some(false) => continue,
                Some(true) => {}
            }
        }
        match revision(envelope, document, old) {
            Revision::Apply => {}
            Revision::Replay if !api => continue,
            Revision::Replay | Revision::Conflict => {
                let refused = refuse("revision_conflict").await?;
                if api {
                    return Ok(refused);
                }
                continue;
            }
        }
        // `previous` holds every root that has a row of the same keys filter in
        // `dataset`, which is what the step deletes from: a root without one
        // has nothing to delete, and its scan is skipped.
        if old.is_some() {
            changed.push(document.root_id.clone());
        }
        let mut next = old.cloned().unwrap_or_default();
        next.publication_sequence = sequence;
        next.revision_order = document.revision_order.or(next.revision_order);
        if document.intent == DocumentIntent::Delete {
            acl_changed = true;
            next.delete(Some(envelope.sequence), sequence);
            next.pre_index.clone_from(&document.pre_index);
            if api {
                next.delete_version = recorded_delete(config, document, old, now);
            }
            next.revision = document.source_revision.clone().or(next.revision);
            let key = (envelope.source_id.clone(), document.root_id.clone());
            replaced.remove(&key);
            deleted.insert(key);
            output.push(marker(&document.root_id, &next)?);
            continue;
        }
        next.pre_index.clone_from(&document.pre_index);
        next.revision.clone_from(&document.source_revision);
        if let Some(patch) = &document.patch {
            // The stored records are rewritten with the patch's values; their
            // vectors, and every column it does not name, are copied as stored.
            if let Some(stated) = &patch.readers {
                next.permission = Some(PermissionState {
                    revision: None,
                    readers: stated.clone(),
                    containers: Vec::new(),
                });
            }
            let stored = patched.rows(config, held, &document.root_id).await?;
            // One replacement text and vector cannot describe several records.
            if patch.text.is_some() && stored.num_rows() != 1 {
                return refuse("document_invalid").await;
            }
            match hold_rows(config, &mut held, &stored) {
                Ok(()) => {}
                // A patch holds whole rows of what is stored, a size its request
                // could not know: the envelope is refused.
                Err(WriterError::EnvelopeBoundsInvalid) => {
                    return refuse("envelope_bounds_exceeded").await;
                }
                Err(error) => return Err(error),
            }
            let revision = document
                .source_revision
                .as_deref()
                .ok_or(WriterError::DocumentRevisionMissing)?;
            for row in 0..stored.num_rows() {
                let kept = match &next.permission {
                    Some(permission) => effective_readers(
                        own_readers(&stored, row)?.as_deref(),
                        permission.readers_for(next.revision.as_deref()),
                    ),
                    None => tokens(&stored, row)?,
                };
                if let Some(before) = readers.remove(&(
                    document.root_id.clone(),
                    strings(&stored, "record_id")?.value(row).to_owned(),
                )) {
                    acl_changed |= any_dropped(&before, &kept);
                }
                output.push(with_patch(
                    &with_state(&stored.slice(row, 1), &next, &kept)?,
                    patch,
                    revision,
                    &config.namespace.settings.attributes,
                    config.namespace.settings.dense_element,
                )?);
            }
            continue;
        }
        next.deleted = false;
        next.content_purged = false;
        next.delete_sequence = None;
        next.delete_version = None;
        if old.is_some_and(|s| s.content_purged)
            && fixed_readers.as_ref().is_none_or(|r| r.is_empty())
            && next
                .permission
                .as_ref()
                .is_none_or(|p| p.readers_for(next.revision.as_deref()).is_empty())
        {
            // No rows reach the usual reader intersection below. Discard
            // a mismatched grant here too, even if its revision later returns.
            if let Some(permission) = &mut next.permission
                && !permission.readers.is_empty()
            {
                *permission = PermissionState::default();
            }
            next.content_purged = true;
            output.push(marker(&document.root_id, &next)?);
            continue;
        }
        if api {
            // The request states the document's readers whole; it narrows nothing.
            next.permission = None;
        }
        let key = (envelope.source_id.clone(), document.root_id.clone());
        deleted.remove(&key);
        replaced.insert(key, document.records);
        for &row in staged_rows
            .get(document.root_id.as_str())
            .into_iter()
            .flatten()
        {
            let mut metadata: serde_json::Value =
                serde_json::from_str(strings(&staged, "metadata_json")?.value(row))
                    .map_err(|_| WriterError::ChangedRowsInvalid)?;
            let (permissions, narrowed) = row_permissions(
                &metadata,
                &staged,
                fixed_readers.as_deref(),
                document,
                &mut next,
                row,
                readers,
            )?;
            acl_changed |= narrowed;
            metadata["_fyrr"] =
                serde_json::to_value(&next).map_err(|_| WriterError::DocumentStateInvalid)?;
            let metadata = metadata.to_string();
            if api {
                rows.metadata.push(metadata);
                rows.permissions.push(permissions);
                rows.taken.push(crate::narrow_u32(row as u64));
            } else {
                output.push(super::row_state::with_metadata(
                    &staged.slice(row, 1),
                    metadata,
                    &permissions,
                )?);
            }
        }
    }
    if !rows.taken.is_empty() {
        output.push(rows.finish(config, &staged)?);
    }
    // A stored row of a changed document that no new row took is dropped.
    acl_changed |= changed.iter().any(|root| {
        (readers.range((root.clone(), String::new())..))
            .take_while(|((of, _), _)| of == root)
            .any(|(_, readers)| !readers.is_empty())
    });
    for key in &deleted {
        written.rows.remove(key);
    }
    for key in replaced.keys() {
        written.deleted.remove(key);
    }
    written.rows.append(&mut replaced);
    written.deleted.extend(deleted);
    Ok((changed, output, acl_changed))
}

/// The bound value of a strict version comparison. Keep integer precision,
/// including unsigned values, and compare dates at the table's resolution.
fn version_bound<'a>(
    config: &Config,
    condition: &'a fyrr_core::mcp::Filter,
) -> Option<(&'a str, i128)> {
    use fyrr_core::attributes::{AttributeValue, check_value};
    use fyrr_core::mcp::{Filter, Op};
    let Filter::Compare(test) = condition else {
        return None;
    };
    if test.op != Op::Lt {
        return None;
    }
    let kind = config.namespace.settings.attributes.get(&test.field)?;
    let value = match check_value(*kind, &test.value).ok()? {
        AttributeValue::Int(n) | AttributeValue::Datetime(n) => i128::from(n),
        AttributeValue::Uint(n) => i128::from(n),
        _ => return None,
    };
    Some((&test.field, value))
}

pub(crate) fn records_delete(config: &Config, condition: &fyrr_core::mcp::Filter) -> bool {
    config
        .writer
        .delete_version_retention
        .is_some_and(|ttl| ttl.as_millis() > 0)
        && version_bound(config, condition).is_some()
}

fn recorded_delete(
    config: &Config,
    document: &EnvelopeDocument,
    old: Option<&DocumentState>,
    now: i64,
) -> Option<Box<DeleteVersion>> {
    let (field, value) = version_bound(config, document.condition.as_ref()?)?;
    if let Some(record) = old.and_then(|state| state.delete_version.as_ref())
        && record.expires_ms > now
        && record.field == field
        && record.value == value
    {
        // Retrying a delete does not restart its retention period.
        return Some(record.clone());
    }
    let retention = config.writer.delete_version_retention?.as_millis();
    if retention == 0 {
        return None;
    }
    Some(Box::new(DeleteVersion {
        field: field.to_owned(),
        value,
        expires_ms: now.saturating_add_unsigned(retention),
    }))
}

/// Whether each stored document meets the condition of its change, by the
/// position of the change in `documents`, tested against the documents as the
/// envelopes before this one left them (`previous`), including retained deletes.
/// `None` when the condition does not hold for the namespace's schema.
/// One scan tests a page of conditions.
async fn conditions_met(
    config: &Config,
    dataset: &Dataset,
    source: &str,
    documents: &[EnvelopeDocument],
    previous: &BTreeMap<String, DocumentState>,
    now: i64,
) -> Result<BTreeMap<usize, Option<bool>>> {
    let mut met = BTreeMap::new();
    let mut tests = Vec::new();
    for (at, document) in documents.iter().enumerate() {
        let Some(condition) = &document.condition else {
            continue;
        };
        let old = previous.get(&document.root_id);
        if old.is_none_or(|old| old.deleted || old.content_purged) {
            let delete = document.intent == DocumentIntent::Delete;
            let record = old
                .and_then(|state| state.delete_version.as_deref())
                .filter(|record| record.expires_ms > now);
            let applies = match record {
                Some(record) => version_bound(config, condition).is_some_and(|(field, value)| {
                    field == record.field
                        && match document.intent {
                            DocumentIntent::Replace => value > record.value,
                            DocumentIntent::Delete => value >= record.value,
                            DocumentIntent::Patch => false,
                        }
                }),
                None => {
                    document.intent == DocumentIntent::Replace
                        || (delete && records_delete(config, condition))
                }
            };
            met.insert(at, Some(applies));
            continue;
        }
        let Ok(test) = fyrr_reader::filter_sql(condition, &config.namespace.settings.attributes)
        else {
            met.insert(at, None);
            continue;
        };
        tests.push((document.root_id.as_str(), at, test));
    }
    for (page, conditions) in condition_pages(&tests) {
        let roots: Vec<String> = page.keys().map(|root| (*root).to_owned()).collect();
        let mut scan = dataset.scan();
        scan.project(&["root_id"])
            .map_err(|_| WriterError::ChangedRowsInvalid)?
            .filter(&format!(
                "{} AND ({conditions})",
                rows_filter(source, &roots)
            ))?;
        let mut stream = scan.try_into_stream().await?;
        let mut found = BTreeSet::new();
        while let Some(batch) = stream.try_next().await? {
            let matched = strings(&batch, "root_id")?;
            found.extend(matched.iter().flatten().map(str::to_owned));
        }
        for (root, (at, _)) in page {
            met.insert(at, Some(found.contains(root)));
        }
    }
    Ok(met)
}

/// Keep the disjunction of distinct conditions short. A shared predicate
/// needs just the root list that a stored-state scan already accepts.
const CONDITION_PAGE: usize = 256;

fn condition_pages<'a>(
    tests: &'a [(&'a str, usize, String)],
) -> impl Iterator<Item = (BTreeMap<&'a str, (usize, &'a str)>, String)> {
    let common = tests
        .first()
        .map(|(_, _, test)| test)
        .filter(|first| tests.len() > 1 && tests.iter().all(|(_, _, test)| test == *first));
    let limit = if common.is_some() {
        PAGE_ROOTS
    } else {
        CONDITION_PAGE
    };
    let mut pending = tests.iter().peekable();
    std::iter::from_fn(move || {
        pending.peek()?;
        let mut page = BTreeMap::new();
        // One answer per root per scan, even if a later change names it again.
        while page.len() < limit {
            let Some((root, at, test)) = pending.next_if(|(root, _, _)| !page.contains_key(root))
            else {
                break;
            };
            page.insert(*root, (*at, test.as_str()));
        }
        let conditions = common.cloned().unwrap_or_else(|| {
            page.iter()
                .map(|(root, (_, test))| format!("(root_id = {} AND ({test}))", sql(root)))
                .collect::<Vec<_>>()
                .join(" OR ")
        });
        Some((page, conditions))
    })
}

/// Expand filters against the current dataset. As in [`matching`], the outer
/// error aborts the commit and the inner error refuses only this envelope.
/// Filters exceeding `MAX_FILTER_WRITE_DOCUMENTS` change nothing. Only the documents of
/// the API's source are matched, whatever their readers. The deletes come
/// first: a patch by id of a document they delete finds it deleted. A document
/// the envelope names is written as it says, a patch by id over the patch by
/// filter.
async fn with_filter_writes<'a>(
    config: &Config,
    dataset: &Dataset,
    envelope: &PreparedEnvelope,
    payload: &'a ContentPayload,
    written: &mut Written,
    now: i64,
) -> Result<Result<std::borrow::Cow<'a, [EnvelopeDocument]>>> {
    let Some(writes) = &payload.filter_writes else {
        return Ok(Ok(std::borrow::Cow::Borrowed(&payload.documents)));
    };
    if envelope.source_id != fyrr_core::connector::API_SOURCE_ID {
        return Ok(Err(WriterError::EnvelopeInvalid));
    }
    // A change of the envelope whose condition is not met writes nothing, and
    // leaves the filters to write on their own. One that is met needs no test
    // again.
    let roots: Vec<String> = payload
        .documents
        .iter()
        .filter(|d| d.condition.is_some())
        .map(|d| d.root_id.clone())
        .collect();
    let (previous, _) =
        content_state(dataset, &envelope.source_id, &roots, &BTreeSet::new()).await?;
    let met = conditions_met(
        config,
        dataset,
        &envelope.source_id,
        &payload.documents,
        &previous,
        now,
    )
    .await?;
    let mut documents = Vec::with_capacity(payload.documents.len());
    for (at, document) in payload.documents.iter().cloned().enumerate() {
        if document.condition.is_some() {
            match met[&at] {
                None => return Ok(Err(WriterError::DocumentInvalid)),
                Some(false) => {
                    let change = (envelope.envelope_id.clone(), document.root_id);
                    written.skipped.insert(change);
                    continue;
                }
                Some(true) => {}
            }
        }
        documents.push(document);
    }
    let named: BTreeMap<String, usize> = documents
        .iter()
        .enumerate()
        .map(|(position, d)| (d.root_id.clone(), position))
        .collect();
    let document = |root_id: &String, intent, patch| EnvelopeDocument {
        pre_index: None,
        root_id: root_id.clone(),
        intent,
        source_revision: Some(writes.source_revision.clone()),
        revision_order: Some(writes.revision_order),
        expected_prior_revision: None,
        permission_revision: None,
        records: 0,
        patch,
        condition: None,
    };
    let mut deleted = BTreeSet::new();
    if let Some(filter) = &writes.delete {
        deleted = match matching(config, dataset, filter).await? {
            Ok(roots) => roots,
            Err(reason) => return Ok(Err(reason)),
        };
        for root in &deleted {
            match named.get(root) {
                None => documents.push(document(root, DocumentIntent::Delete, None)),
                Some(&at) if documents[at].intent == DocumentIntent::Patch => {
                    documents[at].intent = DocumentIntent::Delete;
                    documents[at].condition = None;
                    documents[at].patch = None;
                }
                Some(_) => {}
            }
        }
    }
    let mut patched = 0;
    if let Some(patch) = &writes.patch {
        let matched = match matching(config, dataset, &patch.filter).await? {
            Ok(roots) => roots,
            Err(reason) => return Ok(Err(reason)),
        };
        for root in matched.difference(&deleted) {
            patched += 1;
            match named.get(root) {
                None => documents.push(document(
                    root,
                    DocumentIntent::Patch,
                    Some(patch.values.clone()),
                )),
                Some(&at) => {
                    if let Some(explicit) = documents[at].patch.as_mut() {
                        let mut values = (*patch.values).clone();
                        values.readers = explicit.readers.take().or(values.readers);
                        values.attributes.append(&mut explicit.attributes);
                        values.text = explicit.text.take();
                        values.vector = explicit.vector.take();
                        **explicit = values;
                    }
                }
            }
        }
    }
    written.matches.insert(
        envelope.envelope_id.clone(),
        FilterMatches {
            delete: deleted.len() as u64,
            patch: patched,
        },
    );
    Ok(Ok(std::borrow::Cow::Owned(documents)))
}

fn scan_error(error: lance::Error) -> WriterError {
    if crate::commit::is_not_found(&error) {
        WriterError::Storage(crate::StorageCause::NotFound)
    } else {
        WriterError::ChangedRowScanFailed
    }
}

/// The roots of the documents of the API's source that pass `filter`, or why
/// the filter is refused.
async fn matching(
    config: &Config,
    dataset: &Dataset,
    filter: &fyrr_core::mcp::Filter,
) -> Result<std::result::Result<BTreeSet<String>, WriterError>> {
    use fyrr_core::limits::write::MAX_FILTER_WRITE_DOCUMENTS;
    let Ok(filter) = fyrr_reader::filter_sql(filter, &config.namespace.settings.attributes) else {
        return Ok(Err(WriterError::FilterInvalid));
    };
    // The limit counts documents, even when many records match one root.
    let mut stream = dataset
        .scan()
        .project(&["root_id"])
        .map_err(|_| WriterError::ChangedRowsInvalid)?
        .filter(&format!(
            "source_id = {} AND ({filter})",
            sql(fyrr_core::connector::API_SOURCE_ID)
        ))
        .map_err(|_| WriterError::ChangedRowsInvalid)?
        .try_into_stream()
        .await
        .map_err(scan_error)?;
    let mut roots = BTreeSet::new();
    while let Some(batch) = stream.try_next().await.map_err(scan_error)? {
        for root in strings(&batch, "root_id")?.iter().flatten() {
            roots.insert(root.to_owned());
            if roots.len() > MAX_FILTER_WRITE_DOCUMENTS {
                return Ok(Err(WriterError::FilterMatchesTooMany));
            }
        }
    }
    Ok(Ok(roots))
}

/// The roots that patches read, in the order of the documents, whose stored rows
/// are read a page of roots at a time.
const PATCH_PAGE: usize = 32;
/// Leave 32 KiB per root on average in a 64 MiB step, enough for a full
/// API text and a 3072-dimensional f32 vector with room for metadata.
const API_PATCH_PAGE: usize = 2048;

/// The stored rows of a root of the page held.
enum Held {
    /// Read with the page, in one batch.
    Read(RecordBatch),
    /// The page had more rows than the envelope can still hold: each of its roots
    /// is read alone.
    Alone,
}

/// One scan reads a page of roots in steps. A page that does not fit
/// falls back to smaller pages, then to reading each root separately.
struct Patched<'a> {
    dataset: &'a Dataset,
    source: &'a str,
    roots: Vec<String>,
    page_size: usize,
    /// Where the page after the one held starts.
    next: usize,
    /// The roots of the page held that were not taken yet.
    page: BTreeMap<String, Held>,
}

impl Patched<'_> {
    /// The stored rows of `root`, the content rows without its tombstone, while
    /// `held` is held.
    async fn rows(&mut self, config: &Config, held: (u64, u64), root: &str) -> Result<RecordBatch> {
        if !self.page.contains_key(root) {
            let at = (self.roots[self.next..].iter().position(|r| r == root))
                .map(|at| at + self.next)
                .or_else(|| self.roots.iter().position(|r| r == root))
                .ok_or(WriterError::ChangedRowsInvalid)?;
            let mut end = (at + self.page_size).min(self.roots.len());
            // What the page held of roots that were not taken is let go first.
            self.page.clear();
            self.page = self.read(config, held, &self.roots[at..end]).await?;
            if end - at > PATCH_PAGE && matches!(self.page.get(root), Some(Held::Alone)) {
                // A large page did not fit. Keep the small pages for the rest
                // of this envelope so one miss cannot force thousands of scans.
                self.page.clear();
                self.page_size = PATCH_PAGE;
                end = at + PATCH_PAGE;
                self.page = self.read(config, held, &self.roots[at..end]).await?;
            }
            self.next = end;
        }
        match self.page.remove(root) {
            Some(Held::Read(rows)) => Ok(rows),
            Some(Held::Alone) => self
                .dataset
                .scan()
                .filter(&rows_filter(self.source, &[root.to_owned()]))
                .map_err(|_| WriterError::ChangedRowsInvalid)?
                .try_into_batch()
                .await
                .map_err(scan_error),
            None => Err(WriterError::ChangedRowsInvalid),
        }
    }

    /// The rows of `roots`, split by root as they are read, or each root to be
    /// read alone once they are more than what the envelope can hold beside `held`.
    async fn read(
        &self,
        config: &Config,
        held: (u64, u64),
        roots: &[String],
    ) -> Result<BTreeMap<String, Held>> {
        debug_assert!(self.page.is_empty(), "a page is read while another is held");
        let mut scan = self.dataset.scan();
        scan.filter(&rows_filter(self.source, roots))
            .map_err(|_| WriterError::ChangedRowsInvalid)?;
        let schema = scan
            .schema()
            .await
            .map_err(|_| WriterError::ChangedRowsInvalid)?;
        let mut stream = in_steps(&mut scan)
            .try_into_stream()
            .await
            .map_err(scan_error)?;
        let room = (
            fyrr_storage::group_max_rows().saturating_sub(held.0),
            config
                .writer
                .commit
                .group_max_bytes
                .as_u64()
                .saturating_sub(held.1),
        );
        // Limit speculative reads to one step's bytes. A small page
        // still has the full remaining envelope budget.
        let room = if roots.len() > PATCH_PAGE {
            (room.0, room.1.min(STEP_BYTES))
        } else {
            room
        };
        // The rows and bytes read, as `hold_rows` counts them: the overhead of
        // rows once.
        let mut read = (0u64, crate::apply::ROW_OVERHEAD_BYTES);
        let mut page: BTreeMap<String, Vec<RecordBatch>> = roots
            .iter()
            .map(|root| (root.clone(), Vec::new()))
            .collect();
        while let Some(batch) = stream.try_next().await.map_err(scan_error)? {
            let mut of_root: BTreeMap<&str, Vec<u32>> = BTreeMap::new();
            let ids = strings(&batch, "root_id")?;
            for row in 0..batch.num_rows() {
                of_root
                    .entry(ids.value(row))
                    .or_default()
                    .push(u32::try_from(row).map_err(|_| WriterError::ChangedRowsInvalid)?);
            }
            for (root, rows) in of_root {
                let rows = arrow_select::take::take_record_batch(
                    &batch,
                    &arrow_array::UInt32Array::from(rows),
                )
                .map_err(|_| WriterError::ChangedRowsInvalid)?;
                // What the page holds is charged: the rows split by root,
                // whose offsets and validity the scan's batch did not have.
                let (count, bytes) = row_size(std::slice::from_ref(&rows))?;
                read = (
                    read.0.saturating_add(count),
                    read.1
                        .saturating_add(bytes.saturating_sub(crate::apply::ROW_OVERHEAD_BYTES)),
                );
                if read.0 > room.0 || read.1 > room.1 {
                    return Ok(roots
                        .iter()
                        .map(|root| (root.clone(), Held::Alone))
                        .collect());
                }
                page.get_mut(root)
                    .ok_or(WriterError::ChangedRowsInvalid)?
                    .push(rows);
            }
        }
        // The page holds each root's rows in one batch, charged again as such:
        // joining pieces can add validity that none of them had, such as when
        // one has nulls in a column and the others none.
        let mut held_page = BTreeMap::new();
        let mut joined = 0u64;
        for (root, pieces) in page {
            let rows = arrow_select::concat::concat_batches(&schema, &pieces)
                .map_err(|_| WriterError::ChangedRowsInvalid)?;
            // A root without stored rows, a patch of a missing document, is
            // skipped before its rows are taken: it holds nothing.
            if !pieces.is_empty() {
                let (_, bytes) = row_size(std::slice::from_ref(&rows))?;
                joined =
                    joined.saturating_add(bytes.saturating_sub(crate::apply::ROW_OVERHEAD_BYTES));
                if joined.saturating_add(crate::apply::ROW_OVERHEAD_BYTES) > room.1 {
                    return Ok(roots
                        .iter()
                        .map(|root| (root.clone(), Held::Alone))
                        .collect());
                }
            }
            held_page.insert(root, Held::Read(rows));
        }
        Ok(held_page)
    }
}

type RecordReaders = BTreeMap<(String, String), Vec<String>>;
/// The state of each document of `roots`, and the readers of each stored row
/// of the documents `readers_of`.
pub(crate) async fn content_state(
    dataset: &Dataset,
    source: &str,
    roots: &[String],
    readers_of: &BTreeSet<&str>,
) -> Result<(BTreeMap<String, DocumentState>, RecordReaders)> {
    let mut unbounded = (u64::MAX, u64::MAX);
    state_within(dataset, source, roots, readers_of, &mut unbounded).await
}

/// [`content_state`], holding the readers of no more stored rows than `left`
/// has, and no more bytes of their tokens: what it holds is taken from `left`,
/// and a read that would go over fails.
pub(super) async fn state_within(
    dataset: &Dataset,
    source: &str,
    roots: &[String],
    readers_of: &BTreeSet<&str>,
    left: &mut (u64, u64),
) -> Result<(BTreeMap<String, DocumentState>, RecordReaders)> {
    let mut previous = BTreeMap::new();
    let mut previous_readers = BTreeMap::new();
    let columns: &[&str] = if readers_of.is_empty() {
        &["root_id", "metadata_json"]
    } else {
        &["root_id", "record_id", "readers", "metadata_json"]
    };
    // A page bounds only its filter here: what each scan reads is kept for all
    // of `roots`, so a root counts as one row.
    for page in crate::apply::pages(roots, |_| 1) {
        let mut scan = dataset.scan();
        scan.project(columns)
            .map_err(|_| WriterError::ChangedRowsInvalid)?
            .filter(&keys_filter(source, page))
            .map_err(|_| WriterError::ChangedRowsInvalid)?;
        // The rows of a page are read in batches: the readers of all of them may be
        // more than one batch can hold.
        let mut stream = in_steps(&mut scan)
            .try_into_stream()
            .await
            .map_err(scan_error)?;
        while let Some(batch) = stream.try_next().await.map_err(scan_error)? {
            for row in 0..batch.num_rows() {
                let root = strings(&batch, "root_id")?.value(row);
                let value = state(&batch, row)?;
                if previous.get(root).is_some_and(|old| old != &value) {
                    return Err(WriterError::DocumentStateInvalid);
                }
                if readers_of.contains(root) {
                    let tokens = tokens(&batch, row)?;
                    let bytes = tokens.iter().map(|token| token.len() as u64).sum();
                    *left = match (left.0.checked_sub(1), left.1.checked_sub(bytes)) {
                        (Some(rows), Some(bytes)) => (rows, bytes),
                        _ => return Err(WriterError::ChangedRowScanFailed),
                    };
                    previous_readers.insert(
                        (
                            root.to_owned(),
                            strings(&batch, "record_id")?.value(row).to_owned(),
                        ),
                        tokens,
                    );
                }
                previous.insert(root.to_owned(), value);
            }
        }
    }

    Ok((previous, previous_readers))
}
fn row_permissions(
    metadata: &serde_json::Value,
    staged: &RecordBatch,
    fixed_readers: Option<&[String]>,
    document: &EnvelopeDocument,
    next: &mut DocumentState,
    row: usize,
    previous_readers: &mut RecordReaders,
) -> Result<(Vec<String>, bool)> {
    let incoming = super::row_state::metadata_state(metadata)?;
    if let Some(readers) = fixed_readers {
        next.permission = Some(PermissionState {
            revision: None,
            readers: readers.to_vec(),
            containers: Vec::new(),
        });
        previous_readers.remove(&(
            document.root_id.clone(),
            strings(staged, "record_id")?.value(row).to_owned(),
        ));
        return Ok((readers.to_vec(), false));
    }
    // A change staged without a permission statement narrows nothing.
    // Any other narrows the applied state to its readers, and
    // an empty set means nobody.
    let mut acl_changed = false;
    let statement = incoming.permission.as_ref();
    let current = next.permission.get_or_insert_with(|| {
        incoming.permission.clone().unwrap_or(PermissionState {
            revision: None,
            readers: Vec::new(),
            containers: Vec::new(),
        })
    });
    // A scan without its own grants can retain only the permission
    // stream's proof of this exact replacement, in either publication order.
    if let Some(statement) = statement
        && !(statement.revision.as_deref() == Some(REQUIRE_PROOF)
            && statement.readers.is_empty()
            && current.proves(next.revision.as_deref()))
    {
        let stated: HashSet<&str> = statement.readers.iter().map(String::as_str).collect();
        let prior = current.readers.len();
        current
            .readers
            .retain(|token| stated.contains(token.as_str()));
        if current.readers.len() != prior {
            acl_changed = true;
            // The narrowed state is no longer what its permission
            // revision described: the next authoritative envelope
            // applies even at that same revision.
            current.revision = None;
        }
    }
    let tokens = effective_readers(
        super::row_state::section_readers(metadata)?.as_deref(),
        current.readers_for(next.revision.as_deref()),
    );
    if let Some(old_readers) = previous_readers.remove(&(
        document.root_id.clone(),
        strings(staged, "record_id")?.value(row).to_owned(),
    )) {
        acl_changed |= any_dropped(&old_readers, &tokens);
    }
    Ok((tokens, acl_changed))
}

/// Whether a reader of `before` is not among `after`.
fn any_dropped(before: &[String], after: &[String]) -> bool {
    let after: HashSet<&str> = after.iter().map(String::as_str).collect();
    before.iter().any(|token| !after.contains(token.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{RecordBatchIterator, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    /// A step is cut into runs between envelopes, at a page of roots or of
    /// rows, whatever few roots hold the rows, and an envelope over a page
    /// alone is a run of its own.
    #[test]
    fn a_run_holds_a_page_of_roots_or_rows() {
        let (config, _) = crate::lease::tests::local_config("step-runs");
        let envelope = |roots: usize, intent, records| {
            let mut envelope = crate::commit::direct::tests::envelope(&config);
            let EnvelopePayload::Content(payload) = &mut envelope.payload else {
                unreachable!()
            };
            let document = payload.documents.pop().unwrap();
            payload.documents = (0..roots)
                .map(|root| EnvelopeDocument {
                    pre_index: None,
                    root_id: format!("r{root}"),
                    intent,
                    records,
                    ..document.clone()
                })
                .collect();
            envelope
        };
        let sizes = |step: &[PreparedEnvelope]| {
            let step: Vec<_> = step.iter().collect();
            StepState::runs(&step).map(<[_]>::len).collect::<Vec<_>>()
        };
        // Roots: 4,000 deletes each, 10,000 to a page.
        let deletes = || envelope(4_000, DocumentIntent::Delete, 0);
        assert_eq!(sizes(&[deletes(), deletes(), deletes()]), [2, 1]);
        // Rows: ten replacements of 2,000 records each, 50,000 to a page.
        let large = || envelope(10, DocumentIntent::Replace, 2_000);
        assert_eq!(sizes(&[large(), large(), large()]), [2, 1]);
        // One envelope over a page alone.
        let small = || envelope(1, DocumentIntent::Replace, 1);
        let over = envelope(30, DocumentIntent::Replace, 2_000);
        assert_eq!(sizes(&[small(), over, small(), small()]), [1, 1, 2]);
    }

    /// The conditions of more changes than one scan tests, one root named twice
    /// with two conditions, and a root that is not there: each change has the
    /// answer of its own condition.
    #[tokio::test]
    async fn each_change_has_the_answer_of_its_own_condition_across_pages() {
        let (mut config, storage) = crate::lease::tests::local_config("condition-pages");
        config
            .namespace
            .settings
            .attributes
            .insert("version".into(), fyrr_core::attributes::AttributeType::Int);
        let schema = Arc::new(Schema::new(vec![
            Field::new("source_id", DataType::Utf8, false),
            Field::new("root_id", DataType::Utf8, false),
            Field::new("version", DataType::Int64, true),
        ]));
        let stored = 2 * CONDITION_PAGE + 1;
        let roots: Vec<String> = (0..stored).map(|r| format!("r{r:03}")).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["s"; stored])),
                Arc::new(StringArray::from(roots.clone())),
                Arc::new(arrow_array::Int64Array::from_iter_values(0..stored as i64)),
            ],
        )
        .unwrap();
        std::fs::create_dir_all(&storage).unwrap();
        let dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            storage.join("rows.lance").to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        let condition = |op: &str, value: i64| {
            serde_json::from_value(
                serde_json::json!({"field": "version", "op": op, "value": value}),
            )
            .unwrap()
        };
        let change = |root: &str, intent, condition| EnvelopeDocument {
            pre_index: None,
            root_id: root.into(),
            intent,
            source_revision: Some("r".into()),
            revision_order: None,
            expected_prior_revision: None,
            permission_revision: None,
            records: 1,
            patch: None,
            condition: Some(condition),
        };
        let mut documents: Vec<EnvelopeDocument> = roots
            .iter()
            .map(|root| change(root, DocumentIntent::Replace, condition("lt", 300)))
            .collect();
        let repeated: Vec<_> = roots
            .iter()
            .enumerate()
            .map(|(at, root)| (root.as_str(), at, "version < 300".to_owned()))
            .collect();
        let mut pages = condition_pages(&repeated);
        let (page, predicate) = pages.next().unwrap();
        assert_eq!(page.len(), stored);
        assert_eq!(predicate, "version < 300");
        assert!(pages.next().is_none());
        let previous = roots
            .iter()
            .map(|root| (root.clone(), DocumentState::default()))
            .collect();
        let shared = conditions_met(&config, &dataset, "s", &documents, &previous, 0)
            .await
            .unwrap();
        // Named again: `r001` is not 2, `r002` is.
        documents.push(change("r001", DocumentIntent::Replace, condition("eq", 2)));
        documents.push(change("r002", DocumentIntent::Replace, condition("eq", 2)));
        // Not stored: a replacement meets any condition, a patch none.
        documents.push(change("gone", DocumentIntent::Replace, condition("eq", 9)));
        documents.push(change("gone", DocumentIntent::Patch, condition("eq", 9)));
        // Not of the schema: no answer.
        let mut unknown = change("r003", DocumentIntent::Replace, condition("eq", 3));
        unknown.condition = Some(
            serde_json::from_value(serde_json::json!({"field": "colour", "op": "eq", "value": 1}))
                .unwrap(),
        );
        documents.push(unknown);
        let met = conditions_met(&config, &dataset, "s", &documents, &previous, 0)
            .await
            .unwrap();
        for (at, root) in roots.iter().enumerate() {
            assert_eq!(met[&at], Some(at < 300), "{root}");
            assert_eq!(shared[&at], met[&at], "{root}");
        }
        assert_eq!(
            (stored..documents.len())
                .map(|at| met[&at])
                .collect::<Vec<_>>(),
            [Some(false), Some(true), Some(true), Some(false), None]
        );
        std::fs::remove_dir_all(storage).ok();
    }

    /// A condition on a stored document whose time has a year in UTC outside
    /// 0000-9999 has no answer, as one that is not of the schema, so the
    /// committer refuses its envelope (`document_invalid`): Lance cannot plan
    /// such a time, and a scan of it would fail the commit at every retry.
    /// A time inside the range is answered.
    #[tokio::test]
    async fn a_condition_of_a_year_lance_cannot_plan_has_no_answer() {
        let (mut config, storage) = crate::lease::tests::local_config("condition-years");
        config.namespace.settings.attributes.insert(
            "modified".into(),
            fyrr_core::attributes::AttributeType::Datetime,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("source_id", DataType::Utf8, false),
            Field::new("root_id", DataType::Utf8, false),
            Field::new(
                "modified",
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["s"])),
                Arc::new(StringArray::from(vec!["first"])),
                Arc::new(
                    arrow_array::TimestampMicrosecondArray::from(vec![1_767_225_600_000_000])
                        .with_timezone("UTC"),
                ),
            ],
        )
        .unwrap();
        std::fs::create_dir_all(&storage).unwrap();
        let dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            storage.join("rows.lance").to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        let change = |op: &str, value: &str| EnvelopeDocument {
            pre_index: None,
            root_id: "first".into(),
            intent: DocumentIntent::Replace,
            source_revision: Some("r".into()),
            revision_order: None,
            expected_prior_revision: None,
            permission_revision: None,
            records: 1,
            patch: None,
            condition: Some(
                serde_json::from_value(
                    serde_json::json!({"field": "modified", "op": op, "value": value}),
                )
                .unwrap(),
            ),
        };
        let previous = BTreeMap::from([("first".to_owned(), DocumentState::default())]);
        for (condition, answer) in [
            (change("gte", "0000-01-01T00:00:00+01:00"), None),
            (change("lt", "9999-12-31T23:59:59-01:00"), None),
            (change("gte", "0000-01-01T00:00:00Z"), Some(true)),
            (change("gt", "9999-12-31T23:59:59Z"), Some(false)),
        ] {
            let met = conditions_met(&config, &dataset, "s", &[condition], &previous, 0)
                .await
                .unwrap();
            assert_eq!(met[&0], answer);
        }
        std::fs::remove_dir_all(storage).ok();
    }

    /// What a page held of roots that were skipped is let go before the next page
    /// is read: one page of stored rows at a time. Each root taken has its own rows.
    #[tokio::test]
    async fn a_page_of_patched_roots_is_let_go_before_the_next_is_read() {
        let (mut config, storage) = crate::lease::tests::local_config("patch-pages");
        let schema = Arc::new(Schema::new(vec![
            Field::new("source_id", DataType::Utf8, false),
            Field::new("root_id", DataType::Utf8, false),
            Field::new("text", DataType::Utf8, false),
        ]));
        let roots: Vec<String> = (0..2 * PATCH_PAGE).map(|r| format!("r{r:03}")).collect();
        // Two rows a root.
        let ids: Vec<&str> = roots.iter().flat_map(|r| [r.as_str(); 2]).collect();
        let texts: Vec<String> = ids.iter().map(|id| format!("text of {id}")).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["s"; ids.len()])),
                Arc::new(StringArray::from(ids)),
                Arc::new(StringArray::from(texts)),
            ],
        )
        .unwrap();
        std::fs::create_dir_all(&storage).unwrap();
        let dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            storage.join("rows.lance").to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        let mut patched = Patched {
            dataset: &dataset,
            source: "s",
            roots: roots.clone(),
            page_size: PATCH_PAGE,
            next: 0,
            page: BTreeMap::new(),
        };
        // The first root of each page is taken; the others are skipped.
        for root in [&roots[0], &roots[PATCH_PAGE]] {
            let rows = patched.rows(&config, (0, 0), root).await.unwrap();
            assert_eq!(rows.num_rows(), 2);
            let taken = strings(&rows, "root_id").unwrap();
            assert!(taken.iter().all(|id| id == Some(root.as_str())), "{root}");
        }
        assert_eq!(patched.page.len(), PATCH_PAGE - 1);
        // The large read cannot fit, but each small page can. Leave
        // exactly enough room for the first page's two rows per root.
        patched.next = 0;
        patched.page.clear();
        patched.page_size = API_PATCH_PAGE;
        let held = (fyrr_storage::group_max_rows() - 2 * PATCH_PAGE as u64, 0);
        let rows = patched.rows(&config, held, &roots[0]).await.unwrap();
        assert_eq!(rows.num_rows(), 2);
        assert_eq!(patched.page_size, PATCH_PAGE);
        assert!(patched.page.values().all(|h| matches!(h, Held::Read(_))));
        config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(1);
        let rows = patched
            .rows(&config, held, &roots[PATCH_PAGE])
            .await
            .unwrap();
        assert_eq!(rows.num_rows(), 2);
        assert!(patched.page.values().all(|h| matches!(h, Held::Alone)));
        std::fs::remove_dir_all(storage).unwrap();
    }

    /// A page is charged what it holds: the rows split by root, whose offsets
    /// and validity the scan's batch did not have. With 128 columns and two
    /// fragments of 16 rows, the split rows of a page take more than the scan
    /// read; at a bound one byte under them each root is read alone.
    #[tokio::test]
    async fn a_page_of_patched_roots_is_charged_the_rows_it_holds() {
        let (mut config, storage) = crate::lease::tests::local_config("patch-page-bytes");
        let mut fields = vec![
            Field::new("source_id", DataType::Utf8, false),
            Field::new("root_id", DataType::Utf8, false),
        ];
        fields.extend((0..128).map(|c| Field::new(format!("a{c:03}"), DataType::Utf8, true)));
        let schema = Arc::new(Schema::new(fields));
        let roots: Vec<String> = (0..PATCH_PAGE).map(|r| format!("r{r:03}")).collect();
        // Two fragments of 16 rows; each row its own root, every other value null.
        let fragment = |part: usize| {
            let ids: Vec<&str> = roots[part * 16..part * 16 + 16]
                .iter()
                .map(String::as_str)
                .collect();
            let mut columns: Vec<arrow_array::ArrayRef> = vec![
                Arc::new(StringArray::from(vec!["s"; 16])),
                Arc::new(StringArray::from(ids)),
            ];
            columns.extend((0..128).map(|c| {
                Arc::new(StringArray::from(
                    (0..16)
                        .map(|r| ((r + c) % 2 == 0).then(|| format!("value {c} {r}")))
                        .collect::<Vec<_>>(),
                )) as arrow_array::ArrayRef
            }));
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        };
        std::fs::create_dir_all(&storage).unwrap();
        let uri = storage.join("rows.lance");
        let mut dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(fragment(0))], schema.clone()),
            uri.to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        dataset
            .append(
                RecordBatchIterator::new(vec![Ok(fragment(1))], schema.clone()),
                None,
            )
            .await
            .unwrap();
        let held_bytes = |page: &BTreeMap<String, Held>| {
            let batches: Vec<RecordBatch> = page
                .values()
                .flat_map(|held| match held {
                    Held::Read(rows) => vec![rows.clone()],
                    Held::Alone => Vec::new(),
                })
                .collect();
            crate::apply::row_size(&batches).unwrap().1
        };
        let patched = Patched {
            dataset: &dataset,
            source: "s",
            roots: roots.clone(),
            page_size: PATCH_PAGE,
            next: 0,
            page: BTreeMap::new(),
        };
        let page = patched.read(&config, (0, 0), &roots).await.unwrap();
        assert!(page.values().all(|held| matches!(held, Held::Read(_))));
        let held = held_bytes(&page);
        config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(held - 1);
        let page = patched.read(&config, (0, 0), &roots).await.unwrap();
        let alone = page.values().all(|held| matches!(held, Held::Alone));
        assert!(
            alone || held_bytes(&page) < held,
            "a page held {held} bytes over its bound"
        );
        std::fs::remove_dir_all(storage).unwrap();
    }

    /// A page is charged each root's rows as it holds them, joined in one batch:
    /// a piece without nulls has no validity, which joining it to a piece with
    /// nulls adds. With 256 rows without nulls in one fragment and one row of
    /// nulls in another, in 128 nullable columns, the joined rows take about
    /// 4 KB more than the pieces. A root without stored rows, a patch of a
    /// missing document, is charged nothing. At a bound of exactly the joined
    /// rows the page is read; one byte under them its roots are read alone.
    #[tokio::test]
    async fn a_page_of_patched_roots_is_charged_its_joined_rows() {
        let (mut config, storage) = crate::lease::tests::local_config("patch-page-validity");
        let mut fields = vec![
            Field::new("source_id", DataType::Utf8, false),
            Field::new("root_id", DataType::Utf8, false),
        ];
        fields.extend((0..128).map(|c| Field::new(format!("a{c:03}"), DataType::Int64, true)));
        let schema = Arc::new(Schema::new(fields));
        let fragment = |rows: usize, value: Option<i64>| {
            let mut columns: Vec<arrow_array::ArrayRef> = vec![
                Arc::new(StringArray::from(vec!["s"; rows])),
                Arc::new(StringArray::from(vec!["r"; rows])),
            ];
            columns.extend((0..128).map(|_| {
                Arc::new(arrow_array::Int64Array::from(vec![value; rows])) as arrow_array::ArrayRef
            }));
            RecordBatch::try_new(schema.clone(), columns).unwrap()
        };
        std::fs::create_dir_all(&storage).unwrap();
        let uri = storage.join("rows.lance");
        let mut dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(fragment(256, Some(1)))], schema.clone()),
            uri.to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        dataset
            .append(
                RecordBatchIterator::new(vec![Ok(fragment(1, None))], schema.clone()),
                None,
            )
            .await
            .unwrap();
        let roots = vec!["r".to_owned(), "missing".to_owned()];
        let patched = || Patched {
            dataset: &dataset,
            source: "s",
            roots: roots.clone(),
            page_size: PATCH_PAGE,
            next: 0,
            page: BTreeMap::new(),
        };
        let rows = patched().rows(&config, (0, 0), "r").await.unwrap();
        assert_eq!(rows.num_rows(), 257);
        let held = crate::apply::row_size(std::slice::from_ref(&rows))
            .unwrap()
            .1;
        config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(held);
        let page = patched().read(&config, (0, 0), &roots).await.unwrap();
        assert!(
            page.values().all(|held| matches!(held, Held::Read(_))),
            "a page of {held} bytes was not read at a bound of {held}"
        );
        config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(held - 1);
        let page = patched().read(&config, (0, 0), &roots).await.unwrap();
        assert!(
            page.values().all(|held| matches!(held, Held::Alone)),
            "a page held {held} bytes over a bound of {}",
            held - 1
        );
        std::fs::remove_dir_all(storage).unwrap();
    }

    /// A filter that matches more documents than one write may change changes
    /// none: the write is refused by its own code, and one that matches exactly
    /// as many is not.
    #[tokio::test]
    async fn a_filter_matching_more_documents_than_a_write_may_change_is_refused() {
        use fyrr_core::limits::write::MAX_FILTER_WRITE_DOCUMENTS as BOUND;
        let (mut config, storage) = crate::lease::tests::local_config("filter-bound");
        config
            .namespace
            .settings
            .attributes
            .insert("version".into(), fyrr_core::attributes::AttributeType::Int);
        let schema = Arc::new(Schema::new(vec![
            Field::new("source_id", DataType::Utf8, false),
            Field::new("root_id", DataType::Utf8, false),
            Field::new("version", DataType::Int64, true),
        ]));
        let rows = BOUND + 2;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![
                    fyrr_core::connector::API_SOURCE_ID;
                    rows
                ])),
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|r| format!("r{}", r.saturating_sub(1))),
                )),
                Arc::new(arrow_array::Int64Array::from_iter_values(0..rows as i64)),
            ],
        )
        .unwrap();
        std::fs::create_dir_all(&storage).unwrap();
        let dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            storage.join("rows.lance").to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        let below = |bound: usize| {
            serde_json::from_value(
                serde_json::json!({"field": "version", "op": "lt", "value": bound}),
            )
            .unwrap()
        };
        assert_eq!(
            matching(&config, &dataset, &below(rows)).await.unwrap(),
            Err(WriterError::FilterMatchesTooMany)
        );
        let allowed = matching(&config, &dataset, &below(BOUND + 1))
            .await
            .unwrap();
        assert_eq!(allowed.unwrap().len(), BOUND);

        // A connector cannot use an API filter to select its roots.
        let mut envelope = crate::commit::direct::tests::envelope(&config);
        envelope.source_id = "docs".into();
        let EnvelopePayload::Content(payload) = &mut envelope.payload else {
            unreachable!()
        };
        payload.documents.clear();
        payload.filter_writes = Some(Box::new(FilterWrites {
            source_revision: "rev".into(),
            revision_order: 1,
            delete: Some(below(1)),
            patch: None,
        }));
        let EnvelopePayload::Content(payload) = &envelope.payload else {
            unreachable!()
        };
        let expanded = with_filter_writes(
            &config,
            &dataset,
            &envelope,
            payload,
            &mut Written::default(),
            0,
        )
        .await
        .unwrap();
        assert_eq!(expanded, Err(WriterError::EnvelopeInvalid));
        std::fs::remove_dir_all(storage).ok();
    }

    /// Scans in `matching`, `Patched::rows` and `content_state` preserve
    /// `StorageCause::NotFound` when the dataset is deleted mid-commit, while
    /// keeping `ChangedRowScanFailed` for non-not-found scan errors.
    #[tokio::test]
    async fn deleted_dataset_scans_report_not_found_storage_cause() {
        let (mut config, storage) = crate::lease::tests::local_config("scan-not-found");
        config
            .namespace
            .settings
            .attributes
            .insert("version".into(), fyrr_core::attributes::AttributeType::Int);
        let schema = Arc::new(Schema::new(vec![
            Field::new("source_id", DataType::Utf8, false),
            Field::new("root_id", DataType::Utf8, false),
            Field::new("metadata_json", DataType::Utf8, false),
            Field::new("version", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![fyrr_core::connector::API_SOURCE_ID])),
                Arc::new(StringArray::from(vec!["r0"])),
                Arc::new(StringArray::from(vec!["{}"])),
                Arc::new(arrow_array::Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        std::fs::create_dir_all(&storage).unwrap();
        let uri = storage.join("rows.lance");
        let dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            uri.to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        std::fs::remove_dir_all(&uri).unwrap();
        let filter: fyrr_core::mcp::Filter =
            serde_json::from_value(serde_json::json!({"field": "version", "op": "eq", "value": 1}))
                .unwrap();
        let expected = WriterError::Storage(crate::StorageCause::NotFound);
        assert_eq!(
            matching(&config, &dataset, &filter).await.unwrap_err(),
            expected
        );
        assert_eq!(
            content_state(
                &dataset,
                fyrr_core::connector::API_SOURCE_ID,
                &["r0".into()],
                &BTreeSet::new(),
            )
            .await
            .unwrap_err(),
            expected
        );
        let mut patched = Patched {
            dataset: &dataset,
            source: fyrr_core::connector::API_SOURCE_ID,
            roots: vec!["r0".into()],
            page_size: PATCH_PAGE,
            next: 0,
            page: BTreeMap::new(),
        };
        assert_eq!(
            patched.rows(&config, (0, 0), "r0").await.unwrap_err(),
            expected
        );
        let mut alone = Patched {
            dataset: &dataset,
            source: fyrr_core::connector::API_SOURCE_ID,
            roots: vec!["r0".into()],
            page_size: PATCH_PAGE,
            next: 1,
            page: BTreeMap::from([("r0".into(), Held::Alone)]),
        };
        assert_eq!(
            alone.rows(&config, (0, 0), "r0").await.unwrap_err(),
            expected
        );
        let transient = lance::Error::External {
            source: Box::new(object_store::Error::Generic {
                store: "test",
                source: "transient".into(),
            }),
        };
        assert_eq!(scan_error(transient), WriterError::ChangedRowScanFailed);
        std::fs::remove_dir_all(storage).ok();
    }
}
