//! Bounded published revisions, pending overlays and row counts for one source.
use super::*;
use arrow_array::StringArray;
use object_store::ObjectStoreExt;

pub(super) type RevisionStream = futures::stream::BoxStream<'static, Result<Vec<(String, String)>>>;

pub(super) type RevisionFailure = Arc<Mutex<Option<WriterError>>>;

pub(super) struct RevisionView<'a> {
    pub(super) dataset: &'a Option<Arc<lance::Dataset>>,
    pub(super) pending: Arc<PendingRevisions>,
    pub(super) revisions: RevisionStream,
    pub(super) failure: &'a RevisionFailure,
}

use crate::scratch::index::{Evidence, Index};

/// What the pending envelopes give one root: the sequence and revision of the
/// newest envelope that names it (no revision for a delete), and the sequence
/// and records of the newest that does more than keep a published document
/// present. Unsigned sequences are stored as JSON, never narrowed to a signed
/// SQL integer.
type Summary = (u64, Option<String>, Option<(u64, u64)>);

/// Whether `doc` is a same-revision zero-record intent: only presence, as the
/// committer preserves its published records.
fn presence_only(doc: &fyrr_core::envelope::EnvelopeDocument) -> bool {
    doc.intent == DocumentIntent::Replace
        && doc.records == 0
        && doc.source_revision.is_some()
        && doc.source_revision == doc.expected_prior_revision
}

/// The pending envelopes of one source, read once into a summary, with the
/// store they are read from and the configuration the summary is built under.
pub(super) struct PendingRevisions {
    paths: Arc<Vec<Path>>,
    source: String,
    store: Arc<dyn ObjectStore>,
    /// The command's index of envelope bodies.
    bodies: Arc<Index>,
    /// The envelopes whose bodies this kind's scan listed and checked.
    listed: Arc<std::collections::BTreeSet<String>>,
    config: fyrr_core::config::Config,
    summary: tokio::sync::OnceCell<Index>,
    /// Done once the revisions were first asked for: when the row budget had
    /// built the summary before, each envelope was asked of storage again then.
    asked: tokio::sync::OnceCell<()>,
}
impl PendingRevisions {
    pub(super) fn new(
        paths: Arc<Vec<Path>>,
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
            asked: tokio::sync::OnceCell::new(),
        }
    }

    /// The envelope at `path`, asked of storage where it was read before: an
    /// envelope this kind's scan listed and kept is taken from the index when
    /// storage still shows it with the stamp of that listing, and one that is
    /// gone fails as its read would. Any other envelope is read: a chain link
    /// no listing showed, one only an earlier kind listed, one whose stamp
    /// changed.
    async fn body(&self, path: &Path) -> Result<PreparedEnvelope> {
        match self.kept(path).await? {
            Some(envelope) => Ok(envelope),
            None => Ok(fyrr_reader::storage::read_contract(self.store.as_ref(), path).await?),
        }
    }

    /// The kept body of `path` when this kind's scan listed it and storage
    /// shows it now with that listing's stamp. A HEAD stands where the read
    /// was: an envelope that is gone fails as the read does.
    async fn kept(&self, path: &Path) -> Result<Option<PreparedEnvelope>> {
        if !self.listed.contains(path.as_ref()) {
            return Ok(None);
        }
        let Ok(Some((listed, envelope))) = self
            .bodies
            .get::<(String, PreparedEnvelope)>(Evidence::Preparation, path.as_ref())
        else {
            return Ok(None);
        };
        let meta = self
            .store
            .head(path)
            .await
            .map_err(|_| fyrr_reader::storage::StorageError::StorageUnavailable)?;
        Ok((super::state::stamp(&meta)? == listed).then_some(envelope))
    }

    /// The summary, when the provider asks for revisions. The first time, if
    /// the row budget built it before, each envelope is asked of storage again,
    /// where the summary would have read it.
    async fn revisions(&self) -> Result<&Index> {
        self.asked
            .get_or_try_init(|| async {
                if self.summary.initialized() {
                    for path in self.paths.iter() {
                        self.body(path).await?;
                    }
                }
                Ok::<_, WriterError>(())
            })
            .await?;
        self.summary().await
    }

    async fn summary(&self) -> Result<&Index> {
        self.summary
            .get_or_try_init(|| async {
                let index = Index::command(&self.config)?;
                for path in self.paths.iter() {
                    let envelope = self.body(path).await?;
                    if envelope.source_id != self.source {
                        continue;
                    }
                    let EnvelopePayload::Content(payload) = envelope.payload else {
                        continue;
                    };
                    let sequence = envelope.sequence;
                    for doc in &payload.documents {
                        let old: Option<Summary> =
                            index.get(Evidence::PendingRevision, &doc.root_id)?;
                        let mut new = old.clone();
                        if !old.as_ref().is_some_and(|(newest, ..)| *newest >= sequence) {
                            let revision = if doc.intent == DocumentIntent::Delete {
                                None
                            } else {
                                doc.source_revision.clone()
                            };
                            let rows = old.as_ref().and_then(|(.., rows)| *rows);
                            new = Some((sequence, revision, rows));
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
                            index.replace(Evidence::PendingRevision, &doc.root_id, new)?;
                        }
                    }
                }
                Ok(index)
            })
            .await
    }

    /// The rows the pending envelopes give each root, in root order: those of
    /// the newest envelope that does more than keep it present. A root that
    /// only such envelopes name is not in it.
    pub(super) async fn pending_rows(&self) -> Result<Vec<(String, u64)>> {
        if self.paths.is_empty() {
            return Ok(Vec::new());
        }
        Ok(self
            .summary()
            .await?
            .scan::<Summary>(Evidence::PendingRevision)?
            .into_iter()
            .filter_map(|(root, (.., rows))| rows.map(|(_, rows)| (root, rows)))
            .collect())
    }
}

enum RootSelection<'a> {
    PublishedFirst,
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
        RootSelection::PublishedFirst => format!(
            concat!(
                "source_id = {} AND (record_order = 0 OR ",
                "(record_order IS NULL AND record_id = concat(root_id, ':0')))"
            ),
            fyrr_reader::storage::sql(source)
        ),
        RootSelection::Keys(roots) => fyrr_reader::storage::roots_filter(source, roots),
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
    let mut result = std::collections::BTreeMap::new();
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
            if !rev.value(i).is_empty() {
                result.insert(root.value(i).into(), (rev.value(i).into(), 0));
            }
        }
    }
    Ok(result)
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
    let published = published_revisions(dataset, &pending.source, roots).await?;
    let effective = overlay_revisions(pending, roots, published.clone()).await?;
    Ok((published, effective))
}

async fn overlay_revisions(
    pending: &PendingRevisions,
    roots: &[String],
    mut result: BTreeMap<String, (String, u64)>,
) -> Result<BTreeMap<String, (String, u64)>> {
    if pending.paths.is_empty() {
        return Ok(result);
    }
    let index = pending.revisions().await?;
    for root in roots {
        if let Some((sequence, revision, _)) =
            index.get::<Summary>(Evidence::PendingRevision, root)?
        {
            if let Some(revision) = revision {
                result.insert(root.clone(), (revision, sequence));
            } else {
                result.remove(root);
            }
        }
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
fn published_pages(
    rt: &tokio::runtime::Runtime,
    dataset: &lance::Dataset,
    source: &str,
) -> Result<RevisionStream> {
    let mut scan = root_scan(
        dataset,
        source,
        &["root_id", "source_revision"],
        RootSelection::PublishedFirst,
    )?;
    scan.batch_size(256);
    Ok(rt
        .block_on(scan.try_into_stream())?
        .map(|batch| {
            let batch = batch?;
            let roots = strings(&batch, "root_id")?;
            let rev = strings(&batch, "source_revision")?;
            Ok((0..batch.num_rows())
                .map(|i| (roots.value(i).into(), rev.value(i).into()))
                .collect())
        })
        .boxed())
}

impl Preparation<'_> {
    pub(super) fn revision_stream(
        &self,
        dataset: &Option<Arc<lance::Dataset>>,
        pending: &Arc<PendingRevisions>,
    ) -> Result<RevisionStream> {
        let revision_paths = &pending.paths;
        let mut revision_batches: RevisionStream = if let Some(dataset) = dataset.clone() {
            published_pages(self.rt, &dataset, &self.source.id)?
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
            revision_paths.iter().cloned().collect::<Vec<_>>(),
        )
        .then(move |path| {
            let source = source_pending.clone();
            let dataset = dataset_pending.clone();
            let pending = effective_pending.clone();
            async move {
                let envelope = pending.body(&path).await?;
                if envelope.source_id != source {
                    return Ok(Vec::new());
                }
                let EnvelopePayload::Content(payload) = envelope.payload else {
                    return Ok(Vec::new());
                };
                let roots: Vec<_> = payload
                    .documents
                    .iter()
                    .map(|d| d.root_id.clone())
                    .collect();
                let (published, effective) =
                    revision_views(dataset.as_deref(), &pending, &roots).await?;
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
    #[test]
    fn a_published_scan_that_cannot_be_planned_fails_before_the_provider() {
        use arrow_array::RecordBatchIterator;
        use arrow_schema::{DataType, Field, Schema};
        let rt = tokio::runtime::Runtime::new().unwrap();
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
        let dataset = rt
            .block_on(lance::Dataset::write(
                RecordBatchIterator::new([Ok(rows)], schema),
                directory.join("rows").to_str().unwrap(),
                None,
            ))
            .unwrap();
        assert!(published_pages(&rt, &dataset, "s").is_err());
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

    /// The row budget's overlay and the revision overlay, from one summary, equal
    /// what each built on its own pass, on random envelopes: replacements,
    /// deletes and presence alone, of one root more than once in an envelope,
    /// in any sequence order. Envelopes the scan kept, whose stamp storage
    /// still shows, are not read again.
    #[tokio::test]
    async fn one_summary_gives_the_rows_and_revisions_of_two_passes() {
        let (config, root) = crate::lease::tests::local_config("summary-oracle");
        let (store, namespace) = fyrr_reader::storage::namespace_store(&config).unwrap();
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
                // Storage holds bytes that are no envelope under the listed
                // stamp: a body read from it, not from the index, would fail.
                store
                    .put(
                        path,
                        object_store::PutPayload::from_static(b"not an envelope"),
                    )
                    .await
                    .unwrap();
                let listed = super::super::state::stamp(&store.head(path).await.unwrap()).unwrap();
                bodies
                    .put(Evidence::Preparation, path.as_ref(), &(listed, envelope))
                    .unwrap();
            }
            let pending = PendingRevisions::new(
                Arc::new(paths),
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

    #[tokio::test]
    async fn pending_revision_overflow_keeps_exact_unsigned_overlays_without_rescans() {
        let (config, root) = crate::lease::tests::local_config("revision-overflow");
        let (store, namespace) = fyrr_reader::storage::namespace_store(&config).unwrap();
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
            envelope.envelope_id = fyrr_core::envelope::envelope_id(
                &envelope.namespace,
                &envelope.source_id,
                envelope.kind,
                envelope.sequence,
                envelope.rejection_generation,
                envelope.cursor.start.as_deref(),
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
        tail.envelope_id = fyrr_core::envelope::envelope_id(
            &tail.namespace,
            &tail.source_id,
            tail.kind,
            tail.sequence,
            tail.rejection_generation,
            tail.cursor.start.as_deref(),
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
        fyrr_reader::storage::test_store::seed_local_fixture(&config, seed).unwrap();
        let bodies = Arc::new(Index::command(&config).unwrap());
        let pending = PendingRevisions::new(
            Arc::new(paths.clone()),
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
}
