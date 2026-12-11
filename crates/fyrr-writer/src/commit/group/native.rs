use super::*;

#[derive(Debug)]
pub(super) struct ContentWork<'a> {
    pub(super) config: &'a Config,
    pub(super) lease: &'a LeaseGuard,
    pub(super) dataset: Option<Dataset>,
    pub(super) lineage: CommitLineage,
    pub(super) acl_changed: bool,
    pub(super) written: crate::apply::Written,
    /// The sources whose final complete listing applied every delete it
    /// derives in this commit.
    pub(super) listed: std::collections::BTreeSet<String>,
}

/// The published version of the dataset and the latest version of any
/// commit, published or not. None before the first publication.
pub(super) async fn published(
    config: &Config,
    head: &ServingHead,
) -> Result<Option<(Dataset, u64)>> {
    if head.content.is_none() {
        return Ok(None);
    }
    let pinned = fyrr_reader::storage::pinned(config, head).await?;
    let latest = pinned.latest_version_id().await?;
    Ok(Some((pinned, latest)))
}

/// Whether a commit was interrupted after it wrote versions the head never
/// published, asked of the version after the published one alone: one HEAD of
/// its manifest, under the dataset's own naming scheme. A commit writes that
/// version first; cleanup removes only versions before the oldest kept
/// publication, and a restore publishes a new version, so the version after
/// the published one exists exactly when any later version does. None before
/// the first publication.
pub(super) async fn interrupted_after(
    config: &Config,
    head: &ServingHead,
    pins: Option<&crate::commit::Pins>,
) -> Result<Option<bool>> {
    if head.content.is_none() {
        return Ok(None);
    }
    let dataset = match pins {
        Some(pins) => pins.pinned(config, head).await?,
        None => std::sync::Arc::new(fyrr_reader::storage::pinned(config, head).await?),
    };
    Ok(Some(dataset.has_successor_version().await?))
}

/// A commit was interrupted after it wrote versions the head never published.
pub(super) fn interrupted(head: &ServingHead, latest: u64) -> bool {
    head.content
        .as_ref()
        .is_some_and(|pointer| pointer.lance_version != latest)
}

impl<'a> ContentWork<'a> {
    pub(super) async fn open(
        config: &'a Config,
        lease: &'a LeaseGuard,
        head: &ServingHead,
        acl_changed: bool,
    ) -> Result<Self> {
        let mut lineage = crate::maintenance::lineage(lease, head);
        let dataset = if let Some((mut pinned, latest)) = published(config, head).await? {
            // Discard unpublished intermediate versions from an interrupted commit.
            if interrupted(head, latest) {
                native_step(lease, pinned.restore(), WriterError::StorageUnavailable).await?;
                record_transaction(&pinned, &mut lineage, latest).await?;
                lineage.recovery_version = Some(pinned.version().version);
            }
            Some(pinned)
        } else {
            None
        };
        Ok(Self {
            config,
            lease,
            dataset,
            lineage,
            acl_changed,
            written: Default::default(),
            listed: Default::default(),
        })
    }
    pub(super) async fn apply_groups(
        &mut self,
        non_content: &[&PreparedEnvelope],
        content_envelopes: &[&PreparedEnvelope],
        sequence: u64,
        rejected: &mut Vec<String>,
        deferred: Option<&mut crate::apply::DeferredFiles>,
    ) -> Result<()> {
        let config = self.config;
        let lease = self.lease;
        // Permissions before content whenever a serving version already exists.
        if let Some(ds) = &mut self.dataset {
            for envelope in non_content {
                if matches!(envelope.payload, EnvelopePayload::Permissions(_)) {
                    let (keys, fragments) =
                        crate::apply::permissions(config, ds, envelope, sequence).await?;
                    apply_staged(config, ds, lease, &mut self.lineage, keys, fragments).await?;
                }
            }
        }
        // On a warm commit (`deferred` is `Some` and `dataset` is `Some`),
        // form and verify one `apply_staged` step at a time so no later step's
        // staged file is verified before an earlier step commits, while keeping
        // row scanning per-envelope inside `StepState::runs`.
        if self.dataset.is_some()
            && let Some(deferred) = deferred
        {
            let api = config.namespace.settings.write_api.is_some();
            let mut cursor = 0;
            while cursor < content_envelopes.len() {
                let (step, verified_fragments) = next_warm_step(
                    config,
                    lease,
                    content_envelopes,
                    &mut cursor,
                    api,
                    rejected,
                    deferred,
                )
                .await?;
                if step.is_empty() {
                    continue;
                }
                self.apply_step(&step, verified_fragments, sequence, rejected)
                    .await?;
            }
            return Ok(());
        }
        let groups = super::accept::content_groups(content_envelopes);
        let mut created = false;
        for group in groups {
            if group.is_empty() {
                continue;
            }
            if self.dataset.is_none() && config.namespace.settings.write_api.is_some() {
                // Rows of the API reach their typed columns through the commit
                // path of any later publication: start from the empty table.
                self.overwrite(Vec::new()).await?;
                created = true;
            }
            if self.dataset.is_some() {
                let api = config.namespace.settings.write_api.is_some();
                for step in api_steps(&group, api) {
                    self.apply_step(step, BTreeMap::new(), sequence, rejected)
                        .await?;
                }
                continue;
            }

            let mut fragments = Vec::new();
            for envelope in group {
                let EnvelopePayload::Content(payload) = &envelope.payload else {
                    unreachable!()
                };
                crate::apply::check_table(payload, None)?;
                for document in &payload.documents {
                    let key = (envelope.source_id.clone(), document.root_id.clone());
                    match document.intent {
                        DocumentIntent::Replace => {
                            self.written.deleted.remove(&key);
                            self.written.rows.insert(key, document.records);
                        }
                        DocumentIntent::Delete => {
                            self.written.rows.remove(&key);
                            self.written.deleted.insert(key);
                        }
                        DocumentIntent::Patch => {}
                    }
                }
                fragments.extend(crate::apply::initial_deletes(config, envelope, sequence).await?);
                for fragment in &payload.fragments {
                    fragments.push(
                        serde_json::from_value(fragment.lance_fragment.clone())
                            .map_err(|_| WriterError::PreparedFragmentInvalid)?,
                    );
                }
            }
            if !fragments.is_empty() {
                self.overwrite(fragments).await?;
            }
        }
        // Every request of a first publication was refused: nothing exists to
        // publish, as when a first bulk is rejected.
        if created
            && let Some(ds) = &self.dataset
            && ds.count_rows(None).await? == 0
        {
            self.dataset = None;
        }
        Ok(())
    }

    pub(super) async fn apply_step(
        &mut self,
        step: &[&PreparedEnvelope],
        mut verified_fragments: BTreeMap<&str, Vec<lance::table::format::Fragment>>,
        sequence: u64,
        rejected: &mut Vec<String>,
    ) -> Result<()> {
        let config = self.config;
        let lease = self.lease;
        let Some(ds) = &mut self.dataset else {
            return Ok(());
        };
        // A step reads the stored state once for each run of a page of
        // roots (#1096), and each envelope writes its own rows, as before.
        let mut roots = BTreeMap::<&str, Vec<String>>::new();
        let mut fragments = Vec::new();
        for run in crate::apply::StepState::runs(step) {
            lease.head().await?;
            let mut state = crate::apply::StepState::read(config, ds, run).await?;
            for envelope in run {
                lease.head().await?;
                let verified = verified_fragments.remove(envelope.envelope_id.as_str());
                let (changed, rows, narrowed) = crate::apply::content(
                    config,
                    ds,
                    envelope,
                    verified,
                    &mut state,
                    sequence,
                    rejected,
                    &mut self.written,
                )
                .await?;
                self.acl_changed |= narrowed;
                roots
                    .entry(&envelope.source_id)
                    .or_default()
                    .extend(changed);
                fragments.extend(rows);
            }
        }
        debug_assert!(verified_fragments.is_empty());
        roots.retain(|_, roots| !roots.is_empty());
        let keys = roots
            .iter()
            .map(|(source, roots)| crate::apply::keys_filter(source, roots))
            .collect();
        apply_staged(config, ds, lease, &mut self.lineage, keys, fragments).await
    }

    /// The table as a first publication creates it: `fragments` over the
    /// built-in columns and the namespace's attribute columns.
    async fn overwrite(&mut self, fragments: Vec<lance::table::format::Fragment>) -> Result<()> {
        let config = self.config;
        let lease = self.lease;
        let uri = dataset_uri(config);
        let head = lease.head().await?;
        // A failed first bulk has no serving version to Restore. Overwrite
        // from its latest version explicitly discards all unpublished rows.
        let before = {
            match lance::dataset::builder::DatasetBuilder::from_uri(&uri)
                .with_storage_options(
                    config
                        .storage
                        .object_store_options(&ProcessEnvironment)
                        .map_err(|_| WriterError::StorageConfigurationInvalid)?
                        .into_map()
                        .into_iter()
                        .collect(),
                )
                .load()
                .await
            {
                Ok(orphan) => orphan.latest_version_id().await?,
                Err(lance::Error::DatasetNotFound { .. }) => 0,
                Err(_) => return Err(WriterError::StorageUnavailable),
            }
        };
        self.lineage.base_version = before;
        let operation = {
            Operation::Overwrite {
                fragments,
                schema: lance::datatypes::Schema::try_from(
                    crate::prepare::schema_with(
                        config.embedding.dimensions,
                        config.namespace.settings.dense_element,
                        config
                            .namespace
                            .settings
                            .attributes
                            .iter()
                            .map(|(name, kind)| {
                                arrow_schema::Field::new(name, kind.arrow_type(), true)
                            })
                            // The vector attributes come after the typed ones, in
                            // name order, and are fixed with the table.
                            .chain(config.namespace.settings.vectors.iter().map(
                                |(name, vector)| {
                                    arrow_schema::Field::new(
                                        name,
                                        crate::prepare::named_vector_type(
                                            config.namespace.settings.dense_element,
                                            vector,
                                        ),
                                        true,
                                    )
                                },
                            ))
                            .collect(),
                    )
                    .as_ref(),
                )
                .map_err(|_| WriterError::PreparedSchemaInvalid)?,
                config_upsert_values: Some(HashMap::new()),
                initial_bases: None,
            }
        };
        let dataset = self.dataset.insert(
            native_step(
                lease,
                Dataset::commit(
                    uri.as_str(),
                    operation,
                    Some(before),
                    Some(store_params(config)?),
                    None,
                    fyrr_reader::storage::session(&uri, &head.incarnation)?,
                    false,
                ),
                WriterError::StorageUnavailable,
            )
            .await?,
        );
        record_transaction(dataset, &mut self.lineage, before).await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn apply_non_content(
        &mut self,
        head: &mut ServingHead,
        current_policy: &PolicyArtifact,
        markers: &RejectionFences,
        non_content: Vec<&PreparedEnvelope>,
        applied: &mut Vec<&PreparedEnvelope>,
        rejected: &mut Vec<String>,
        sequence: u64,
    ) -> Result<()> {
        let config = self.config;
        let lease = self.lease;
        for envelope in non_content {
            match &envelope.payload {
                EnvelopePayload::Permissions(_) => {
                    if head.content.is_none()
                        && let Some(ds) = &mut self.dataset
                    {
                        let (keys, fragments) =
                            crate::apply::permissions(config, ds, envelope, sequence).await?;
                        apply_staged(config, ds, lease, &mut self.lineage, keys, fragments).await?;
                    }
                }
                EnvelopePayload::Reconcile(listing) if listing.complete => {
                    if let Some(ds) = &mut self.dataset {
                        let waiting = crate::commit::pending(config, head).await?;
                        // The newest listing deletes what is gone: an older one
                        // is resolved, also when some of its deletes are left.
                        if superseded(config, head, current_policy, markers, envelope, &waiting)
                            .await?
                        {
                            continue;
                        }
                        let Some((keys, fragments, finished)) =
                            crate::apply::reconcile(config, head, ds, envelope, sequence, waiting)
                                .await?
                        else {
                            // It is rejected whole: so are its parts of this pass.
                            let mut refused = Some(envelope);
                            while let Some(part) = refused {
                                let reason = "listing_rewind_required";
                                crate::apply::reject(config, part, reason, rejected).await?;
                                applied.retain(|e| e.envelope_id != part.envelope_id);
                                let before = part_before(part);
                                refused = applied.iter().copied().find(|e| {
                                    Some(&e.envelope_id) == before
                                        && matches!(&e.payload,
                                            EnvelopePayload::Reconcile(p) if !p.last)
                                });
                            }
                            continue;
                        };
                        self.acl_changed |= !keys.is_empty();
                        apply_staged(config, ds, lease, &mut self.lineage, keys, fragments).await?;
                        if !finished {
                            applied.retain(|e| e.envelope_id != envelope.envelope_id);
                        } else if listing.last {
                            self.listed.insert(envelope.source_id.clone());
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

pub(super) type WarmStep<'a> = (
    Vec<&'a PreparedEnvelope>,
    BTreeMap<&'a str, Vec<lance::table::format::Fragment>>,
);

/// Builds the next warm `apply_staged` step from `content_envelopes[*cursor..]`,
/// verifying each envelope's staged files only as its own step is about to run.
/// Never carries a verified `Fragment` across an `apply_staged` commit: if a
/// root-conflicting boundary envelope is peek-verified to see whether a later
/// non-conflicting envelope can stay in the current step, a valid peek result
/// is discarded so the next step verifies it fresh after this step commits.
pub(super) async fn next_warm_step<'a>(
    config: &Config,
    lease: &LeaseGuard,
    content_envelopes: &[&'a PreparedEnvelope],
    cursor: &mut usize,
    api: bool,
    rejected: &mut Vec<String>,
    deferred: &mut crate::apply::DeferredFiles,
) -> Result<WarmStep<'a>> {
    let mut step = Vec::new();
    let mut verified_fragments = BTreeMap::new();
    let mut keys = std::collections::BTreeSet::<(&str, &str)>::new();
    while *cursor < content_envelopes.len() {
        let envelope = content_envelopes[*cursor];
        let EnvelopePayload::Content(payload) = &envelope.payload else {
            *cursor += 1;
            continue;
        };
        let env_reads_stored = api && reads_stored(envelope);
        if step.is_empty() {
            *cursor += 1;
            lease.head().await?;
            let Some(fragments) =
                crate::apply::verify_deferred(config, envelope, rejected, deferred).await?
            else {
                continue;
            };
            verified_fragments.insert(envelope.envelope_id.as_str(), fragments);
            step.push(envelope);
            if env_reads_stored {
                break;
            }
            keys.extend(
                payload
                    .documents
                    .iter()
                    .map(|d| (envelope.source_id.as_str(), d.root_id.as_str())),
            );
            continue;
        }
        if env_reads_stored {
            break;
        }
        let root_conflicts = payload
            .documents
            .iter()
            .any(|d| keys.contains(&(envelope.source_id.as_str(), d.root_id.as_str())));
        if !root_conflicts {
            *cursor += 1;
            lease.head().await?;
            if let Some(fragments) =
                crate::apply::verify_deferred(config, envelope, rejected, deferred).await?
            {
                keys.extend(
                    payload
                        .documents
                        .iter()
                        .map(|d| (envelope.source_id.as_str(), d.root_id.as_str())),
                );
                verified_fragments.insert(envelope.envelope_id.as_str(), fragments);
                step.push(envelope);
            }
            continue;
        }
        // Only peek-verify a root-conflicting boundary envelope if a later
        // envelope before the next `reads_stored` barrier could still join this
        // step when the boundary envelope is invalid/unread.
        let later_can_join = content_envelopes[*cursor + 1..]
            .iter()
            .take_while(|later| !(api && reads_stored(later)))
            .any(|later| {
                let EnvelopePayload::Content(p) = &later.payload else {
                    return false;
                };
                !p.documents
                    .iter()
                    .any(|d| keys.contains(&(later.source_id.as_str(), d.root_id.as_str())))
            });
        if !later_can_join {
            break;
        }
        lease.head().await?;
        if crate::apply::verify_deferred(config, envelope, rejected, deferred)
            .await?
            .is_none()
        {
            *cursor += 1;
            continue;
        }
        // Valid boundary envelope: leave `*cursor` here and discard the peeked
        // fragments so the next step verifies them fresh after this step commits.
        break;
    }
    Ok((step, verified_fragments))
}

/// The changes of a group: one for a connector group; for the API, one for
/// each write that reads what is stored, and one for each run of the others.
fn api_steps<'a>(group: &'a [&'a PreparedEnvelope], api: bool) -> Vec<&'a [&'a PreparedEnvelope]> {
    if !api {
        return vec![group];
    }
    let mut steps = Vec::new();
    let mut start = 0;
    for (at, envelope) in group.iter().enumerate() {
        if !reads_stored(envelope) {
            continue;
        }
        if start < at {
            steps.push(&group[start..at]);
        }
        steps.push(&group[at..=at]);
        start = at + 1;
    }
    if start < group.len() {
        steps.push(&group[start..]);
    }
    steps
}

/// Whether a write of the API reads what is stored when it is applied.
fn reads_stored(envelope: &PreparedEnvelope) -> bool {
    match &envelope.payload {
        EnvelopePayload::Content(payload) => {
            payload.filter_writes.is_some()
                || payload.documents.iter().any(|document| {
                    document.patch.is_some()
                        || document.condition.is_some()
                        || document.expected_prior_revision.is_some()
                })
        }
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::{EnvelopePayload, PreparedEnvelope, api_steps};
    use arrow_array::{RecordBatch, RecordBatchIterator, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use lance::Dataset;
    use lance::dataset::{WriteMode, WriteParams};
    use std::sync::Arc;

    /// A content envelope of the contract fixture, changed by `change`.
    fn content(change: impl FnOnce(&mut fyrr_core::envelope::ContentPayload)) -> PreparedEnvelope {
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/content.json");
        let mut envelope: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let EnvelopePayload::Content(payload) = &mut envelope.payload else {
            panic!("a content envelope");
        };
        payload.filter_writes = None;
        for document in &mut payload.documents {
            (
                document.patch,
                document.condition,
                document.expected_prior_revision,
            ) = (None, None, None);
        }
        change(payload);
        envelope
    }

    /// A write of the API that reads what is stored (a condition, an expected
    /// prior revision, a filter write) is a change of its own; the writes
    /// between such writes are one change; a connector group is one.
    #[test]
    fn a_write_that_reads_what_is_stored_is_a_change_of_its_own() {
        let plain = content(|_| {});
        let condition = content(|payload| {
            payload.documents[0].condition = Some(
                serde_json::from_value(
                    serde_json::json!({"field": "root_id", "op": "eq", "value": "x"}),
                )
                .unwrap(),
            );
        });
        let prior = content(|payload| {
            payload.documents[0].expected_prior_revision = Some("r1".into());
        });
        let filter = content(|payload| {
            payload.filter_writes = Some(Box::new(fyrr_core::envelope::FilterWrites {
                source_revision: "r2".into(),
                revision_order: 2,
                delete: Some(
                    serde_json::from_value(
                        serde_json::json!({"field": "root_id", "op": "eq", "value": "y"}),
                    )
                    .unwrap(),
                ),
                patch: None,
            }));
        });
        let group = [
            &plain, &plain, &condition, &plain, &prior, &prior, &plain, &plain, &filter,
        ];
        let lengths = |api| {
            api_steps(&group, api)
                .iter()
                .map(|step| step.len())
                .collect::<Vec<_>>()
        };
        assert_eq!(lengths(true), [2, 1, 1, 1, 1, 2, 1]);
        assert_eq!(lengths(false), [9]);
        assert_eq!(api_steps(&[&condition], true).len(), 1);
    }

    /// Under either manifest naming scheme, the version after an opened one
    /// exists exactly when the latest version is later: what an interrupted
    /// commit leaves.
    #[tokio::test]
    async fn the_next_version_shows_a_later_one_under_either_naming_scheme() {
        for v2 in [false, true] {
            let directory =
                std::env::temp_dir().join(format!("fyrr-successor-{}-{v2}", std::process::id()));
            let uri = directory.join("rows.lance");
            let uri = uri.to_str().unwrap();
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
            let write = async |id: &str, mode| {
                let rows = RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(StringArray::from(vec![id]))],
                )
                .unwrap();
                let params = WriteParams {
                    mode,
                    enable_v2_manifest_paths: v2,
                    ..Default::default()
                };
                Dataset::write(
                    RecordBatchIterator::new([Ok(rows)], schema.clone()),
                    uri,
                    Some(params),
                )
                .await
                .unwrap()
            };
            let first = write("a", WriteMode::Create).await;
            assert!(!first.has_successor_version().await.unwrap(), "v2={v2}");
            assert_eq!(first.latest_version_id().await.unwrap(), 1);
            write("b", WriteMode::Append).await;
            write("c", WriteMode::Append).await;
            let published = Dataset::open(uri)
                .await
                .unwrap()
                .checkout_version(1)
                .await
                .unwrap();
            assert!(published.has_successor_version().await.unwrap(), "v2={v2}");
            assert_eq!(published.latest_version_id().await.unwrap(), 3);
            let latest = Dataset::open(uri).await.unwrap();
            assert!(!latest.has_successor_version().await.unwrap(), "v2={v2}");
            let _ = std::fs::remove_dir_all(&directory);
        }
    }

    /// A first publication does not take a prepared fragment that is not a
    /// Lance fragment.
    #[tokio::test]
    async fn a_first_publication_does_not_take_a_fragment_that_is_not_one() {
        let (config, root) = crate::lease::tests::created("staged-fragment").await;
        let lease = crate::lease::LeaseGuard::acquire(&config).await.unwrap();
        let head = lease.head().await.unwrap();
        assert!(head.content.is_none() && config.namespace.settings.write_api.is_none());
        // Of this build's table, so that its fragments are what is judged.
        let envelope = content(|payload| {
            payload.table_schema_version = fyrr_core::envelope::TABLE_SCHEMA_VERSION;
            payload.fragments = vec![fyrr_core::envelope::PreparedFragment {
                rows: 1,
                files: Vec::new(),
                lance_fragment: serde_json::json!({"not": "a fragment"}),
                digest: "0".repeat(64),
            }];
        });
        let mut work = super::ContentWork::open(&config, &lease, &head, false)
            .await
            .unwrap();
        let mut rejected = Vec::new();
        let applied = work
            .apply_groups(&[], &[&envelope], 1, &mut rejected, None)
            .await;
        assert_eq!(
            applied.err(),
            Some(crate::WriterError::PreparedFragmentInvalid)
        );
        assert!(rejected.is_empty(), "{rejected:?}");
        drop(work);
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A table whose columns name one twice is not created.
    #[tokio::test]
    async fn a_table_that_names_a_column_twice_is_not_created() {
        let (mut config, root) = crate::lease::tests::created("schema-twice").await;
        let settings = &mut config.namespace.settings;
        settings.attributes.insert(
            "summary".into(),
            fyrr_core::attributes::AttributeType::String,
        );
        settings.vectors =
            serde_json::from_value(serde_json::json!({"summary": {"dimensions": 8}})).unwrap();
        let lease = crate::lease::LeaseGuard::acquire(&config).await.unwrap();
        let head = lease.head().await.unwrap();
        let mut work = super::ContentWork::open(&config, &lease, &head, false)
            .await
            .unwrap();
        assert_eq!(
            work.overwrite(Vec::new()).await.err(),
            Some(crate::WriterError::PreparedSchemaInvalid)
        );
        drop(work);
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}
