//! Bounded published revisions, pending overlays and row counts for one source.
use super::*;
use arrow_array::{Array, StringArray};

pub(super) type RevisionStream = futures::stream::BoxStream<'static, Result<Vec<(String, String)>>>;

pub(super) struct RevisionView<'a> {
    pub(super) dataset: &'a Option<Arc<lance::Dataset>>,
    pub(super) pending: Arc<PendingRevisions>,
    pub(super) revisions: RevisionStream,
}

use crate::scratch::index::{Evidence, Index};

/// What the pending envelopes give one root: the sequence and revision of the
/// newest envelope that names it (no revision for a delete), and the sequence
/// and records of the newest that does more than keep a published document
/// present. Unsigned sequences are stored as JSON, never narrowed to a signed
/// SQL integer.
type Summary = (
    u64,
    Option<String>,
    Option<(String, String)>,
    Option<(u64, u64)>,
);

/// Whether `doc` is a same-revision zero-record intent: only presence, as the
/// committer preserves its published records.
pub(super) fn presence_only(doc: &fyrr_core::envelope::EnvelopeDocument) -> bool {
    doc.intent == DocumentIntent::Replace
        && doc.records == 0
        && doc.source_revision.is_some()
        && doc.source_revision == doc.expected_prior_revision
}

/// The pending envelopes of one source, read once into a summary, with the
/// store they are read from and the configuration the summary is built under.
pub(super) struct PendingRevisions {
    /// The pending envelopes, each with the size of its object.
    paths: Arc<Vec<(Path, u64)>>,
    source: String,
    store: Arc<dyn ObjectStore>,
    /// The command's index of envelope bodies.
    bodies: Arc<Index>,
    /// The envelopes whose bodies this kind's scan listed and checked.
    listed: Arc<std::collections::BTreeSet<String>>,
    config: fyrr_core::config::Config,
    /// The summary the revisions are read from, built when they are first
    /// asked for, from the envelopes as storage shows them then.
    summary: tokio::sync::OnceCell<Index>,
    /// The summary the row budget reads, built from the envelopes as storage
    /// shows them before the provider starts.
    budget: tokio::sync::OnceCell<Index>,
}
impl PendingRevisions {
    pub(super) fn new(
        paths: Arc<Vec<(Path, u64)>>,
        source: String,
        store: Arc<dyn ObjectStore>,
        bodies: Arc<Index>,
        listed: Arc<std::collections::BTreeSet<String>>,
        config: fyrr_core::config::Config,
    ) -> Self {
        Self {
            paths,
            source,
            store,
            bodies,
            listed,
            config,
            summary: tokio::sync::OnceCell::new(),
            budget: tokio::sync::OnceCell::new(),
        }
    }

    /// The envelope at `path`, read where it was read before, in one GET. For
    /// an envelope this kind's scan listed and kept, the GET asks for it only
    /// if its e-tag is no longer the one of the response the kept body came
    /// in: unchanged, the kept body is taken; changed, the body storage returns
    /// is. One that is gone fails as its read did. Any other envelope, and one
    /// whose read gave no e-tag, is read whole.
    async fn body(&self, path: &Path) -> Result<PreparedEnvelope> {
        let kept = if self.listed.contains(path.as_ref()) {
            self.bodies
                .get::<super::state::Kept>(Evidence::Preparation, path.as_ref())
                .ok()
                .flatten()
        } else {
            None
        };
        let Some((_, mut held)) = kept else {
            return Ok(fyrr_storage::read_contract(self.store.as_ref(), path).await?);
        };
        held.again(self.store.as_ref(), path).await?;
        Ok(held.value)
    }

    async fn summary(&self) -> Result<&Index> {
        self.summary.get_or_try_init(|| self.summarized()).await
    }

    /// A summary of the pending envelopes, each asked of storage now: one
    /// whose e-tag changed since it was read is read again, so a summary never
    /// mixes versions of an object read at different moments. A run of them is
    /// asked at once, as the committer reads envelopes; each is then taken in
    /// their order.
    async fn summarized(&self) -> Result<Index> {
        let index = Index::command(&self.config)?;
        let mut rest = self.paths.as_slice();
        while !rest.is_empty() {
            let (run, after) =
                rest.split_at(crate::commit::run_of(rest.iter().map(|(_, size)| *size)));
            rest = after;
            let bodies =
                futures::future::join_all(run.iter().map(|(path, _)| self.body(path))).await;
            index.batch(|batch| {
                for envelope in bodies {
                    let envelope = envelope?;
                    if envelope.source_id != self.source {
                        continue;
                    }
                    let EnvelopePayload::Content(payload) = envelope.payload else {
                        continue;
                    };
                    let sequence = envelope.sequence;
                    for doc in &payload.documents {
                        let old: Option<Summary> =
                            batch.get(Evidence::PendingRevision, &doc.root_id)?;
                        let mut new = old.clone();
                        if !old.as_ref().is_some_and(|(newest, ..)| *newest >= sequence) {
                            let revision = if doc.intent == DocumentIntent::Delete {
                                None
                            } else {
                                doc.source_revision.clone()
                            };
                            let rows = old.as_ref().and_then(|(.., rows)| *rows);
                            let processed = doc.pre_index.as_ref().and_then(|step| {
                                doc.source_revision
                                    .as_ref()
                                    .map(|revision| (step.clone(), revision.clone()))
                            });
                            new = Some((sequence, revision, processed, rows));
                        }
                        if !presence_only(doc)
                            && let Some((.., rows)) = &mut new
                        {
                            let item = rows.get_or_insert((0, 0));
                            if sequence > item.0 {
                                *item = (sequence, doc.records as u64);
                            }
                        }
                        if new != old
                            && let Some(new) = &new
                        {
                            batch.replace(Evidence::PendingRevision, &doc.root_id, new)?;
                        }
                    }
                }
                Ok(())
            })?;
        }
        Ok(index)
    }

    /// Include decisions that left only a tombstone. They are never exposed
    /// as live revisions to the connector or to permission scans.
    pub(super) async fn processed(
        &self,
        dataset: Option<&lance::Dataset>,
        roots: &[String],
        step: &str,
    ) -> Result<BTreeMap<String, String>> {
        let mut result = BTreeMap::new();
        if let Some(dataset) = dataset {
            let (states, _) =
                crate::apply::content_state(dataset, &self.source, roots, &Default::default())
                    .await?;
            for (root, state) in states {
                if !state.content_purged
                    && state.pre_index.as_deref() == Some(step)
                    && let Some(revision) = state.revision
                {
                    result.insert(root, revision);
                }
            }
        }
        if !self.paths.is_empty() {
            self.summary().await?.read_batch(|batch| {
                for root in roots {
                    if let Some((_, _, processed, _)) =
                        batch.get::<Summary>(Evidence::PendingRevision, root)?
                    {
                        result.remove(root);
                        if let Some((policy, revision)) = processed
                            && policy == step
                        {
                            result.insert(root.clone(), revision);
                        }
                    }
                }
                Ok(())
            })?;
        }
        Ok(result)
    }

    /// The rows the pending envelopes give each root, in root order: those of
    /// the newest envelope that does more than keep it present. A root that
    /// only such envelopes name is not in it.
    pub(super) async fn pending_rows(&self) -> Result<Vec<(String, u64)>> {
        if self.paths.is_empty() {
            return Ok(Vec::new());
        }
        Ok(self
            .budget
            .get_or_try_init(|| self.summarized())
            .await?
            .scan::<Summary>(Evidence::PendingRevision)?
            .into_iter()
            .filter_map(|(root, (.., rows))| rows.map(|(_, rows)| (root, rows)))
            .collect())
    }
}

enum RootSelection<'a> {
    PublishedFirst { access: bool },
    Keys(&'a [String]),
}

fn root_scan(
    dataset: &lance::Dataset,
    source: &str,
    columns: &[&str],
    selection: RootSelection<'_>,
) -> Result<lance::dataset::scanner::Scanner> {
    let mut scan = dataset.scan();
    scan.project(columns)
        .map_err(|_| WriterError::PublicationInvalid)?;
    let predicate = match selection {
        RootSelection::PublishedFirst { access } => {
            let first = format!(
                "source_id = {} AND {}",
                fyrr_storage::sql(source),
                crate::apply::FIRST_RECORD
            );
            if access {
                // A permission scan can reauthorize a purged revision. Content
                // must still miss it and fetch the actual document again.
                format!(
                    "({first}) OR (source_id = {} AND record_order = 0)",
                    fyrr_storage::sql(&crate::apply::state_source(source))
                )
            } else {
                first
            }
        }
        RootSelection::Keys(roots) => crate::apply::rows_filter(source, roots),
    };
    scan.filter(&predicate)
        .map_err(|_| WriterError::PublicationInvalid)?;
    Ok(scan)
}

fn strings<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    batch
        .column_by_name(name)
        .and_then(|a| a.as_any().downcast_ref::<StringArray>())
        .ok_or(WriterError::PublicationInvalid)
}

/// Read only published revisions for the requested source and keys.
pub(super) async fn published_revisions(
    dataset: Option<&lance::Dataset>,
    source: &str,
    roots: &[String],
) -> Result<std::collections::BTreeMap<String, (String, u64)>> {
    Ok(published_rows(dataset, source, roots).await?.revisions)
}

/// What one scan of the published rows of `roots` finds.
struct PublishedRows {
    /// The revision of each root, of its last row that has one.
    revisions: BTreeMap<String, (String, u64)>,
    /// The record rows of each root, as [`source_counts`] counts them.
    counts: BTreeMap<String, u64>,
}

async fn published_rows(
    dataset: Option<&lance::Dataset>,
    source: &str,
    roots: &[String],
) -> Result<PublishedRows> {
    let mut revisions = BTreeMap::new();
    let mut counts = BTreeMap::<String, u64>::new();
    if let Some(dataset) = dataset
        && !roots.is_empty()
    {
        let scan = root_scan(
            dataset,
            source,
            &["root_id", "source_revision"],
            RootSelection::Keys(roots),
        )?;
        let batch = scan.try_into_batch().await?;
        let root = strings(&batch, "root_id")?;
        let rev = strings(&batch, "source_revision")?;
        for i in 0..batch.num_rows() {
            if root.is_null(i) || rev.is_null(i) {
                return Err(WriterError::PublicationInvalid);
            }
            // A root and its revision are copied once, not for each of its rows.
            let id = root.value(i);
            match counts.get_mut(id) {
                Some(count) => *count += 1,
                None => {
                    counts.insert(id.to_owned(), 1);
                }
            }
            let revision = rev.value(i);
            if !revision.is_empty() {
                match revisions.get_mut(id) {
                    Some((held, _)) if held == revision => {}
                    Some((held, _)) => revision.clone_into(held),
                    None => {
                        revisions.insert(id.to_owned(), (revision.to_owned(), 0));
                    }
                }
            }
        }
    }
    Ok(PublishedRows { revisions, counts })
}

/// Effective revisions from one published lookup and an exact disposable overlay.
pub(super) async fn lookup_revisions(
    dataset: Option<&lance::Dataset>,
    pending: &PendingRevisions,
    roots: &[String],
) -> Result<BTreeMap<String, (String, u64)>> {
    let published = published_revisions(dataset, &pending.source, roots).await?;
    overlay_revisions(pending, roots, published).await
}

pub(super) async fn revision_views(
    dataset: Option<&lance::Dataset>,
    pending: &PendingRevisions,
    roots: &[String],
) -> Result<(
    BTreeMap<String, (String, u64)>,
    BTreeMap<String, (String, u64)>,
)> {
    let (published, effective, _) = revision_views_and_counts(dataset, pending, roots).await?;
    Ok((published, effective))
}

/// [`revision_views`], and the record rows of each root that [`source_counts`] would
/// count in the same pinned version: from the one scan.
pub(super) async fn revision_views_and_counts(
    dataset: Option<&lance::Dataset>,
    pending: &PendingRevisions,
    roots: &[String],
) -> Result<(
    BTreeMap<String, (String, u64)>,
    BTreeMap<String, (String, u64)>,
    BTreeMap<String, u64>,
)> {
    let PublishedRows { revisions, counts } =
        published_rows(dataset, &pending.source, roots).await?;
    let effective = overlay_revisions(pending, roots, revisions.clone()).await?;
    Ok((revisions, effective, counts))
}

async fn overlay_revisions(
    pending: &PendingRevisions,
    roots: &[String],
    mut result: BTreeMap<String, (String, u64)>,
) -> Result<BTreeMap<String, (String, u64)>> {
    if pending.paths.is_empty() {
        return Ok(result);
    }
    let index = pending.summary().await?;
    if !roots.is_empty() {
        index.read_batch(|batch| {
            for root in roots {
                if let Some((sequence, revision, ..)) =
                    batch.get::<Summary>(Evidence::PendingRevision, root)?
                {
                    if let Some(revision) = revision {
                        result.insert(root.clone(), (revision, sequence));
                    } else {
                        result.remove(root);
                    }
                }
            }
            Ok(())
        })?;
    }
    Ok(result)
}

/// Counts only requested logical keys, projecting no document text or vectors.
pub(super) async fn source_counts(
    dataset: Option<&lance::Dataset>,
    source: &str,
    roots: &[String],
) -> Result<std::collections::BTreeMap<String, u64>> {
    let mut counts = std::collections::BTreeMap::new();
    let Some(dataset) = dataset else {
        return Ok(counts);
    };
    for page in roots.chunks(256) {
        let batch = root_scan(dataset, source, &["root_id"], RootSelection::Keys(page))?
            .try_into_batch()
            .await?;
        let roots = strings(&batch, "root_id")?;
        for root in roots.iter() {
            *counts
                .entry(root.ok_or(WriterError::PublicationInvalid)?.to_owned())
                .or_default() += 1;
        }
    }
    Ok(counts)
}

/// The published revisions of `source`, 256 roots a page. The scan is planned
/// here, before the provider starts: a plan that fails ends the kind before
/// anything of it is read or written.
async fn published_pages(
    dataset: &lance::Dataset,
    source: &str,
    access: bool,
    early: bool,
    evidence: Option<Arc<Index>>,
    eager: bool,
) -> Result<RevisionStream> {
    let mut scan = root_scan(
        dataset,
        source,
        if evidence.is_some() {
            &["root_id", "source_revision", "metadata_json"]
        } else {
            &["root_id", "source_revision"]
        },
        RootSelection::PublishedFirst { access },
    )?;
    // Every reply shares the post's revision. Read it with the first-record
    // filter so a thread costs no extra fetch on an unchanged scan.
    // A partial group listing also reads the first record of every root.
    if early || evidence.is_some() {
        scan.materialization_style(lance::dataset::scanner::MaterializationStyle::AllEarly);
    }
    scan.batch_size(256);
    let saved = evidence.clone();
    let mut pages: RevisionStream = scan
        .try_into_stream()
        .await?
        .map(move |batch| {
            let batch = batch?;
            let roots = strings(&batch, "root_id")?;
            let rev = strings(&batch, "source_revision")?;
            if let Some(index) = &saved {
                index.batch(|tx| {
                    for row in 0..batch.num_rows() {
                        tx.put(
                            Evidence::PublishedState,
                            roots.value(row),
                            &crate::apply::state(&batch, row)?,
                        )?;
                    }
                    Ok(())
                })?;
            }
            (0..batch.num_rows())
                .map(|i| {
                    if roots.is_null(i) || rev.is_null(i) {
                        return Err(WriterError::PublicationInvalid);
                    }
                    Ok((roots.value(i).into(), rev.value(i).into()))
                })
                .collect()
        })
        .boxed();
    // A waiting whole read needs the published proofs before provider I/O.
    // Read them with the revisions and replay the same bounded pages in order.
    let Some(index) = evidence.filter(|_| eager) else {
        return Ok(pages);
    };
    let mut count = 0usize;
    while let Some(page) = pages.next().await {
        index.put(Evidence::RevisionPage, &count.to_string(), &page?)?;
        count += 1;
    }
    Ok(futures::stream::iter(0..count)
        .map(move |i| {
            index
                .get(Evidence::RevisionPage, &i.to_string())?
                .ok_or(WriterError::PublicationInvalid)
        })
        .boxed())
}

impl Preparation<'_> {
    pub(super) async fn revision_stream(
        &self,
        dataset: &Option<Arc<lance::Dataset>>,
        pending: &Arc<PendingRevisions>,
        evidence: Option<Arc<Index>>,
        eager: bool,
    ) -> Result<RevisionStream> {
        let revision_paths = &pending.paths;
        let mut revision_batches: RevisionStream = if let Some(dataset) = dataset.clone() {
            let access = matches!(self.kind, SyncKind::Permissions | SyncKind::Members);
            published_pages(
                &dataset,
                &self.source.id,
                access,
                self.source.provider == "teams"
                    || (self.kind == SyncKind::Reconcile && gitlab_group(self.source)),
                evidence.clone(),
                eager,
            )
            .await?
        } else {
            futures::stream::empty().boxed()
        };
        let source_pending = self.source.id.clone();
        let dataset_pending = dataset.clone();
        let overlay_pending = pending.clone();
        revision_batches = revision_batches
            .then(move |page| {
                let pending = overlay_pending.clone();
                async move {
                    let page = page?;
                    if pending.paths.is_empty() {
                        return Ok(page);
                    }
                    let roots: Vec<_> = page.iter().map(|(root, _)| root.clone()).collect();
                    let published = page
                        .into_iter()
                        .filter(|(_, revision)| !revision.is_empty())
                        .map(|(root, revision)| (root, (revision, 0)))
                        .collect();
                    Ok(overlay_revisions(&pending, &roots, published)
                        .await?
                        .into_iter()
                        .map(|(root, (revision, _))| (root, revision))
                        .collect())
                }
            })
            .boxed();
        let effective_pending = pending.clone();
        let pending_stream = futures::stream::iter(
            revision_paths
                .iter()
                .map(|(path, _)| path.clone())
                .collect::<Vec<_>>(),
        )
        .then(move |path| {
            let source = source_pending.clone();
            let dataset = dataset_pending.clone();
            let pending = effective_pending.clone();
            let evidence = evidence.clone();
            async move {
                let envelope = pending.body(&path).await?;
                if envelope.source_id != source {
                    return Ok(Vec::new());
                }
                let EnvelopePayload::Content(payload) = envelope.payload else {
                    return Ok(Vec::new());
                };
                // The published stream is exhausted before this one starts.
                // Live roots already received the overlay. An insert missing
                // from that complete scan needs only its pending sequence.
                let mut lookup = evidence.is_none();
                let mut roots = Vec::new();
                if let Some(index) = evidence {
                    index.read_batch(|batch| {
                        for doc in &payload.documents {
                            match batch.get::<crate::apply::DocumentState>(
                                Evidence::PublishedState,
                                &doc.root_id,
                            )? {
                                Some(s)
                                    if !s.deleted
                                        && !s.content_purged
                                        && s.revision.as_ref().is_some_and(|r| !r.is_empty()) =>
                                {
                                    continue;
                                }
                                None if doc.expected_prior_revision.is_none() => {}
                                // Confirm tombstones, purged rows and unknown
                                // predecessors against the pinned content.
                                _ => lookup = true,
                            }
                            roots.push(doc.root_id.clone());
                        }
                        Ok(())
                    })?;
                } else {
                    roots.extend(payload.documents.iter().map(|d| d.root_id.clone()));
                }
                if roots.is_empty() {
                    return Ok(Vec::new());
                }
                let dataset = dataset.as_deref().filter(|_| lookup);
                let (published, effective) = revision_views(dataset, &pending, &roots).await?;
                Ok(payload
                    .documents
                    .into_iter()
                    .filter(|d| {
                        d.intent == DocumentIntent::Replace
                            && !published.contains_key(&d.root_id)
                            && effective
                                .get(&d.root_id)
                                .is_some_and(|(_, sequence)| *sequence == envelope.sequence)
                    })
                    .filter_map(|d| d.source_revision.map(|rev| (d.root_id, rev)))
                    .collect())
            }
        });
        Ok(revision_batches.chain(pending_stream).boxed())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_core::Contract;
    use object_store::ObjectStoreExt;

    /// A published scan whose plan fails fails before it is returned: before
    /// the provider starts and anything of the kind is written.
    #[tokio::test]
    async fn a_published_scan_that_cannot_be_planned_fails_before_the_provider() {
        use arrow_array::RecordBatchIterator;
        use arrow_schema::{DataType, Field, Schema};
        let directory = std::env::temp_dir().join(format!("fyrr-plan-{}", std::process::id()));
        // Rows without `record_order` and `record_id`, which the scan's filter
        // names: Lance refuses the filter when it plans the scan.
        let schema = Arc::new(Schema::new(vec![
            Field::new("source_id", DataType::Utf8, false),
            Field::new("root_id", DataType::Utf8, false),
            Field::new("source_revision", DataType::Utf8, false),
        ]));
        let column = |v: &str| Arc::new(StringArray::from(vec![v])) as arrow_array::ArrayRef;
        let rows =
            RecordBatch::try_new(schema.clone(), vec![column("s"), column("a"), column("r")])
                .unwrap();
        let dataset = lance::Dataset::write(
            RecordBatchIterator::new([Ok(rows)], schema),
            directory.join("rows").to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        assert!(
            published_pages(&dataset, "s", false, false, None, false)
                .await
                .is_err()
        );
        drop(dataset);
        let _ = std::fs::remove_dir_all(directory);
    }

    /// The rows of each root as the row budget overlaid them before the
    /// summary held them: one pass over the envelopes, in root order.
    fn rows_oracle(envelopes: &[PreparedEnvelope]) -> Vec<(String, u64)> {
        let mut overlay = std::collections::BTreeMap::new();
        for envelope in envelopes {
            if let EnvelopePayload::Content(payload) = &envelope.payload {
                for doc in &payload.documents {
                    if doc.intent == DocumentIntent::Replace
                        && doc.records == 0
                        && doc.source_revision.is_some()
                        && doc.source_revision == doc.expected_prior_revision
                    {
                        continue;
                    }
                    let item = overlay.entry(doc.root_id.clone()).or_insert((0, 0));
                    if envelope.sequence > item.0 {
                        *item = (envelope.sequence, doc.records as u64);
                    }
                }
            }
        }
        overlay
            .into_iter()
            .map(|(root, (_, rows))| (root, rows))
            .collect()
    }

    /// The revisions the summary gave before it held rows too.
    fn revisions_oracle(envelopes: &[PreparedEnvelope]) -> BTreeMap<String, (u64, Option<String>)> {
        let mut summary: BTreeMap<String, (u64, Option<String>)> = BTreeMap::new();
        for envelope in envelopes {
            let EnvelopePayload::Content(payload) = &envelope.payload else {
                continue;
            };
            for doc in &payload.documents {
                if summary
                    .get(&doc.root_id)
                    .is_some_and(|(sequence, _)| *sequence >= envelope.sequence)
                {
                    continue;
                }
                let revision = if doc.intent == DocumentIntent::Delete {
                    None
                } else {
                    doc.source_revision.clone()
                };
                summary.insert(doc.root_id.clone(), (envelope.sequence, revision));
            }
        }
        summary
    }

    /// The row budget's overlay and the revision overlay, from the summary, equal
    /// what each built on its own pass, on random envelopes: replacements,
    /// deletes and presence alone, of one root more than once in an envelope,
    /// in any sequence order. Envelopes the scan kept, whose stamp storage
    /// still shows, are not read again.
    #[tokio::test]
    async fn one_summary_gives_the_rows_and_revisions_of_two_passes() {
        let (config, root) = crate::lease::tests::local_config("summary-oracle");
        let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
        let template: PreparedEnvelope = serde_json::from_str(include_str!(
            "../../../../../fixtures/contracts/prepared-envelope/content.json"
        ))
        .unwrap();
        let EnvelopePayload::Content(payload) = &template.payload else {
            unreachable!()
        };
        let document = payload.documents[0].clone();
        let roots = ["é", "b", "B", "a", "a0", "root"];
        let revisions = [None, Some("r1"), Some("r2")];
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let check = async |round: usize, envelopes: &[PreparedEnvelope]| {
            // Kept by the scan, as listed bodies are; none is in storage, so a
            // read of one would fail.
            let bodies = Arc::new(Index::command(&config).unwrap());
            let paths: Vec<_> = (0..envelopes.len())
                .map(|n| {
                    namespace
                        .clone()
                        .join("envelopes")
                        .join(format!("{round}-{n}.json"))
                })
                .collect();
            let listed = paths.iter().map(|p| p.as_ref().to_owned()).collect();
            for (path, envelope) in paths.iter().zip(envelopes) {
                // Storage holds bytes that are no envelope under the e-tag the
                // body was read with: a body read from it, not from the index,
                // would fail.
                store
                    .put(
                        path,
                        object_store::PutPayload::from_static(b"not an envelope"),
                    )
                    .await
                    .unwrap();
                let meta = store.head(path).await.unwrap();
                let listed = super::super::state::stamp(&meta).unwrap();
                let held = fyrr_storage::Held {
                    value: envelope,
                    e_tag: meta.e_tag,
                };
                bodies
                    .put(Evidence::Preparation, path.as_ref(), &(listed, held))
                    .unwrap();
            }
            let pending = PendingRevisions::new(
                Arc::new(paths.into_iter().map(|path| (path, 0)).collect()),
                template.source_id.clone(),
                store.clone(),
                bodies,
                Arc::new(listed),
                config.clone(),
            );
            assert_eq!(
                pending.pending_rows().await.unwrap(),
                rows_oracle(envelopes),
                "round {round}"
            );
            let all: Vec<String> = roots.iter().map(|r| (*r).to_owned()).collect();
            let expected: BTreeMap<_, _> = revisions_oracle(envelopes)
                .into_iter()
                .filter_map(|(root, (sequence, revision))| {
                    revision.map(|revision| (root, (revision, sequence)))
                })
                .collect();
            assert_eq!(
                lookup_revisions(None, &pending, &all).await.unwrap(),
                expected,
                "round {round}"
            );
            assert!(
                pending.summary().await.unwrap().page_count_queries() <= 1,
                "round {round}: expected at most one page_count query for this small run"
            );
        };
        // A replacement of ten rows, then presence alone of the same revision:
        // the ten rows count, not none.
        let r4 = |sequence, records, expected: Option<&str>| {
            let mut envelope = template.clone();
            envelope.sequence = sequence;
            let EnvelopePayload::Content(payload) = &mut envelope.payload else {
                unreachable!()
            };
            let mut doc = document.clone();
            doc.root_id = "a".into();
            doc.records = records;
            doc.source_revision = Some("A".into());
            doc.expected_prior_revision = expected.map(Into::into);
            payload.documents = vec![doc];
            envelope
        };
        let presence = [r4(5, 10, None), r4(6, 0, Some("A"))];
        assert_eq!(rows_oracle(&presence), [("a".to_owned(), 10)]);
        check(usize::MAX, &presence[..]).await;
        // Duplicate roots within an envelope and across a run: delete clears
        // revision while an older sequence does not overwrite newer rows, and
        // same-revision presence skips row updates.
        let mut multi_a = template.clone();
        multi_a.sequence = 10;
        let EnvelopePayload::Content(payload) = &mut multi_a.payload else {
            unreachable!()
        };
        let doc = |root_id: &str,
                   intent: DocumentIntent,
                   records: u32,
                   rev: Option<&str>,
                   expected: Option<&str>| {
            let mut d = document.clone();
            d.root_id = root_id.into();
            d.intent = intent;
            d.records = records;
            d.source_revision = rev.map(Into::into);
            d.expected_prior_revision = expected.map(Into::into);
            d
        };
        payload.documents = vec![
            doc("a", DocumentIntent::Replace, 7, Some("r1"), None),
            doc("a", DocumentIntent::Replace, 7, Some("r1"), None),
            doc("b", DocumentIntent::Replace, 4, Some("r1"), None),
            doc("é", DocumentIntent::Replace, 3, Some("r1"), None),
        ];
        let mut multi_b = template.clone();
        multi_b.sequence = 12;
        let EnvelopePayload::Content(payload) = &mut multi_b.payload else {
            unreachable!()
        };
        payload.documents = vec![
            doc("a", DocumentIntent::Replace, 0, Some("r1"), Some("r1")),
            doc("b", DocumentIntent::Delete, 0, Some("r2"), None),
        ];
        let mut multi_old = template.clone();
        multi_old.sequence = 8;
        let EnvelopePayload::Content(payload) = &mut multi_old.payload else {
            unreachable!()
        };
        payload.documents = vec![
            doc("é", DocumentIntent::Delete, 0, None, None),
            doc("b", DocumentIntent::Replace, 9, Some("old"), None),
        ];
        check(usize::MAX - 1, &[multi_a, multi_b, multi_old]).await;
        for round in 0..200 {
            let mut envelopes = Vec::new();
            for _ in 0..1 + next(8) {
                let mut envelope = template.clone();
                envelope.sequence = match next(10) {
                    0 => 0,
                    1 => u64::MAX,
                    n => n,
                };
                let EnvelopePayload::Content(payload) = &mut envelope.payload else {
                    unreachable!()
                };
                payload.documents = (0..1 + next(6))
                    .map(|_| {
                        let mut doc = document.clone();
                        doc.root_id = roots[next(roots.len() as u64) as usize].into();
                        doc.intent = if next(4) == 0 {
                            DocumentIntent::Delete
                        } else {
                            DocumentIntent::Replace
                        };
                        doc.records = [0, 0, 3, 10][next(4) as usize];
                        doc.source_revision = revisions[next(3) as usize].map(Into::into);
                        doc.expected_prior_revision = revisions[next(3) as usize].map(Into::into);
                        doc
                    })
                    .collect();
                envelopes.push(envelope);
            }
            check(round, &envelopes[..]).await;
        }
        drop(store);
        let _ = std::fs::remove_dir_all(root);
    }

    /// The summary asks storage for its envelopes in runs as the committer
    /// reads them: up to 8 at once, but one whose size is not known (a link
    /// read by ID, counted as `MAX_ENVELOPE_BYTES`) alone.
    #[tokio::test]
    async fn a_summary_asks_an_envelope_of_unknown_size_alone() {
        let (config, _root) = crate::lease::tests::local_config("summary-runs");
        let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
        let template: PreparedEnvelope = serde_json::from_str(include_str!(
            "../../../../../fixtures/contracts/prepared-envelope/content.json"
        ))
        .unwrap();
        let mut paths = Vec::new();
        let mut seed = Vec::new();
        for sequence in 1..=3 {
            let mut envelope = template.clone();
            envelope.namespace.clone_from(&config.namespace.name);
            envelope.sequence = sequence;
            envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
                &envelope.namespace,
                &envelope.source_id,
                envelope.kind,
                envelope.sequence,
                envelope.rejection_generation,
                envelope.cursor.start.as_deref(),
                0,
            );
            envelope.validate().unwrap();
            let path = namespace
                .clone()
                .join("envelopes")
                .join(format!("{}.json", envelope.envelope_id));
            seed.push((path.clone(), fyrr_core::write_contract(&envelope)));
            paths.push(path);
        }
        fyrr_storage::test_store::seed_local_fixture(&config, seed).unwrap();
        // The reads waiting at once now, and at most; each waits 20 ms.
        let counts: Arc<[std::sync::atomic::AtomicUsize; 2]> = Arc::default();
        let counted = counts.clone();
        let hooked: Arc<dyn ObjectStore> = Arc::new(
            fyrr_storage::hooked::Hooked::new(store).on_get(move |inner, path, options| {
                let counted = counted.clone();
                async move {
                    use std::sync::atomic::Ordering::SeqCst;
                    let now = counted[0].fetch_add(1, SeqCst) + 1;
                    counted[1].fetch_max(now, SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                    let got = inner.get_opts(&path, options).await;
                    counted[0].fetch_sub(1, SeqCst);
                    got
                }
            }),
        );
        let most = |sizes: [u64; 3]| {
            let pending = PendingRevisions::new(
                Arc::new(paths.iter().cloned().zip(sizes).collect()),
                template.source_id.clone(),
                hooked.clone(),
                Arc::new(Index::command(&config).unwrap()),
                Arc::default(),
                config.clone(),
            );
            let counts = counts.clone();
            async move {
                counts[1].store(0, std::sync::atomic::Ordering::SeqCst);
                pending.pending_rows().await.unwrap();
                counts[1].load(std::sync::atomic::Ordering::SeqCst)
            }
        };
        assert_eq!(most([1, 1, 1]).await, 3, "known sizes are read together");
        let unknown = fyrr_core::limits::MAX_ENVELOPE_BYTES;
        assert_eq!(most([1, unknown, 1]).await, 1, "one of unknown size alone");
    }

    #[tokio::test]
    async fn pending_revision_overflow_keeps_exact_unsigned_overlays_without_rescans() {
        let (config, root) = crate::lease::tests::local_config("revision-overflow");
        let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
        let template: PreparedEnvelope = serde_json::from_str(include_str!(
            "../../../../../fixtures/contracts/prepared-envelope/content.json"
        ))
        .unwrap();
        let mut paths = Vec::new();
        let mut seed = Vec::new();
        // Cross both the old 8,192-key and 1 MiB string limits.
        for page in 0..40 {
            let mut envelope = template.clone();
            envelope.namespace.clone_from(&config.namespace.name);
            envelope.sequence = page + 1;
            envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
                &envelope.namespace,
                &envelope.source_id,
                envelope.kind,
                envelope.sequence,
                envelope.rejection_generation,
                envelope.cursor.start.as_deref(),
                0,
            );
            let EnvelopePayload::Content(payload) = &mut envelope.payload else {
                unreachable!()
            };
            let mut document = payload.documents[0].clone();
            document.records = 0;
            payload.fragments.clear();
            payload.documents = (0..256)
                .map(|row| {
                    let mut doc = document.clone();
                    doc.root_id = format!("root-{:05}", page * 256 + row);
                    doc.source_revision = Some("r".repeat(160));
                    doc
                })
                .collect();
            envelope.validate().unwrap();
            let path = namespace
                .clone()
                .join("envelopes")
                .join(format!("{}.json", envelope.envelope_id));
            seed.push((path.clone(), fyrr_core::write_contract(&envelope)));
            paths.push(path);
        }
        let mut tail = template;
        tail.namespace.clone_from(&config.namespace.name);
        tail.sequence = u64::MAX;
        tail.envelope_id = fyrr_core::envelope::leased_envelope_id(
            &tail.namespace,
            &tail.source_id,
            tail.kind,
            tail.sequence,
            tail.rejection_generation,
            tail.cursor.start.as_deref(),
            0,
        );
        let EnvelopePayload::Content(payload) = &mut tail.payload else {
            unreachable!()
        };
        payload.fragments.clear();
        payload.documents[0].root_id = "root-00001".into();
        payload.documents[0].source_revision = Some("newest".into());
        payload.documents[0].records = 0;
        payload.documents[1].root_id = "root-00000".into();
        tail.validate().unwrap();
        let path = namespace
            .clone()
            .join("envelopes")
            .join(format!("{}.json", tail.envelope_id));
        seed.push((path.clone(), fyrr_core::write_contract(&tail)));
        paths.push(path);
        fyrr_storage::test_store::seed_local_fixture(&config, seed).unwrap();
        let bodies = Arc::new(Index::command(&config).unwrap());
        let pending = PendingRevisions::new(
            Arc::new(paths.iter().map(|path| (path.clone(), 0)).collect()),
            tail.source_id,
            store.clone(),
            bodies,
            Arc::default(),
            config,
        );
        let roots: Vec<_> = (0..256).map(|row| format!("root-{row:05}")).collect();
        for _ in 0..20 {
            let view = lookup_revisions(None, &pending, &roots).await.unwrap();
            assert!(!view.contains_key("root-00000"));
            assert_eq!(view["root-00001"], ("newest".into(), u64::MAX));
            assert_eq!(view["root-00002"].0, "r".repeat(160));
        }
        // The immutable command snapshot is exact even after its source objects
        // are retired; another lookup must not perform another envelope scan.
        for path in paths {
            store.delete(&path).await.unwrap();
        }
        let view = lookup_revisions(None, &pending, &roots).await.unwrap();
        assert!(!view.contains_key("root-00000"));
        assert_eq!(view["root-00001"], ("newest".into(), u64::MAX));
        drop(pending);
        drop(store);
        let _ = std::fs::remove_dir_all(root);
    }

    /// Null `root_id` or `source_revision` values in a published Lance dataset
    /// fail cleanly as `publication_invalid` in both `published_rows` and
    /// `published_pages` instead of returning empty strings or panicking.
    #[tokio::test]
    async fn published_rows_and_pages_reject_null_root_id_and_revision() {
        use arrow_array::{RecordBatchIterator, UInt64Array};
        use arrow_schema::{DataType, Field, Schema};
        let directory =
            std::env::temp_dir().join(format!("fyrr-revisions-null-{}", std::process::id()));
        let schema = Arc::new(Schema::new(vec![
            Field::new("source_id", DataType::Utf8, false),
            Field::new("root_id", DataType::Utf8, true),
            Field::new("source_revision", DataType::Utf8, true),
            Field::new("record_order", DataType::UInt64, true),
            Field::new("record_id", DataType::Utf8, false),
        ]));
        for (label, root_val, rev_val) in [
            ("null-rev", Some("a"), None),
            ("null-root", None, Some("r1")),
        ] {
            let dir = directory.join(label);
            let _ = std::fs::remove_dir_all(&dir);
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec!["s"])),
                    Arc::new(StringArray::from(vec![root_val])),
                    Arc::new(StringArray::from(vec![rev_val])),
                    Arc::new(UInt64Array::from(vec![Some(0u64)])),
                    Arc::new(StringArray::from(vec!["a:0"])),
                ],
            )
            .unwrap();
            let dataset = lance::Dataset::write(
                RecordBatchIterator::new([Ok(batch)], schema.clone()),
                dir.to_str().unwrap(),
                None,
            )
            .await
            .unwrap();
            let mut stream = published_pages(&dataset, "s", false, false, None, false)
                .await
                .unwrap();
            let page = stream.next().await.unwrap();
            assert_eq!(
                page.err(),
                Some(WriterError::PublicationInvalid),
                "published_pages {label}"
            );
            if root_val.is_some() {
                let rows = published_rows(Some(&dataset), "s", &["a".into()]).await;
                assert_eq!(
                    rows.err(),
                    Some(WriterError::PublicationInvalid),
                    "published_rows {label}"
                );
            }
            drop(dataset);
        }
        let _ = std::fs::remove_dir_all(&directory);
    }
}
