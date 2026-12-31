use super::publication::rewritable_manifest;
use super::*;

mod accept;
mod native;
mod schema;

use super::indexes::build_indexes;
use super::namespace::{clear_listings, ended_lists, refresh_identity, refresh_policy};
#[cfg(test)]
use crate::commit::namespace::{keeps_inputs, unchanged_key};
use accept::{RejectionFences, on_chains, superseded, verify_content};
pub(crate) use accept::{idle, part_before};
#[cfg(test)]
use lance_index::IndexType;
pub(crate) use schema::{change_schema, check_schema_change, drop_attribute_indexes, switched_off};

/// What a publication did with its envelopes.
#[derive(Debug, Default)]
pub(crate) struct Outcome {
    /// The IDs of those it refuses.
    pub(crate) rejected: Vec<String>,
    /// The IDs of the API's writes that end unpublished, as their rows were not read.
    pub(crate) unread: Vec<String>,
    /// API requests refused because a document changed after key issuance.
    pub(crate) stale: BTreeSet<String>,
    pub(crate) applied: BTreeMap<String, crate::apply::Applied>,
    /// True when the group attempted a fenced `head.writes` CAS without a new
    /// content manifest (`skipped && recorded`).
    pub(crate) writes_only: bool,
}

/// Commits `envelopes` together. Returns the Lance version it serves.
/// `outcome` is also told when it fails to publish it.
#[allow(clippy::print_stderr)]
pub(crate) async fn commit_one(
    config: &Config,
    stage_timings: bool,
    lease: &LeaseGuard,
    envelopes: Vec<PreparedEnvelope>,
    outcome: &mut Outcome,
) -> Result<u64> {
    commit_as(config, true, stage_timings, lease, envelopes, outcome, None).await
}

/// [`commit_one`]; unless it `configures`, the identity and the policy stay as they are
/// published, whatever the configuration of this process is. `writer serve` configures only
/// while its file names the rights it loaded.
pub(crate) async fn commit_as(
    config: &Config,
    configures: bool,
    stage_timings: bool,
    lease: &LeaseGuard,
    envelopes: Vec<PreparedEnvelope>,
    outcome: &mut Outcome,
    api: Option<direct::ApiGroup<'_>>,
) -> Result<u64> {
    let preparation_start = std::time::Instant::now();
    if configures {
        crate::serve::file::unchanged()?;
    }
    let (store, root) = namespace_store(config)?;
    let mut head = lease.head().await?;
    if head.namespace != config.namespace.name {
        return Err(WriterError::PublicationNamespaceInvalid);
    }
    let previous_manifest = rewritable_manifest(store.as_ref(), &root, &head).await?;
    let read_by = head.content.clone();
    let taken = taken(config, &head).await?;
    let markers = RejectionFences::new(&taken.open_rejections);
    let fresh;
    let current_policy = match &api {
        Some(group) if group.generation == &head.policy => group.policy,
        _ => {
            fresh = rewritable_policy(config, store.as_ref(), &root, &head).await?;
            &fresh
        }
    };
    // The namespace's settings change only by a schema request: a configuration
    // that does not carry the ones the policy holds now judges no batch, rather
    // than rejecting it for good.
    if current_policy.settings != config.namespace_settings() {
        return Err(WriterError::NamespaceSettingsFixed);
    }
    let (mut envelopes, judged) = accept::judge(
        config,
        &head,
        current_policy,
        &markers,
        &taken.open_rejections,
        envelopes,
        outcome,
    )
    .await?;
    let Outcome {
        rejected,
        unread,
        applied: outcome_applied,
        ..
    } = outcome;
    stage(stage_timings, "envelopes", preparation_start);
    let grants_start = std::time::Instant::now();
    // What the head was, before the grants of these envelopes were prepared.
    let unchanged = head.clone();
    let identity_changed = configures
        && refresh_identity(
            config,
            lease,
            store.as_ref(),
            &root,
            &mut head,
            current_policy,
            &envelopes,
        )
        .await?;
    let ended = match configures {
        true => ended_lists(config, current_policy, &envelopes, &taken.open_rejections),
        false => BTreeMap::new(),
    };
    let (policy_changed, acl_changed) = match configures {
        true => {
            refresh_policy(
                config,
                store.as_ref(),
                &root,
                &mut head,
                current_policy,
                &envelopes,
                &ended,
            )
            .await?
        }
        false => (false, false),
    };
    stage(stage_timings, "grants", grants_start);
    let data_start = std::time::Instant::now();
    let mut work = native::ContentWork::open(config, lease, &head, acl_changed).await?;
    if envelopes.is_empty()
        && work.lineage.transactions.is_empty()
        && on_chains(rejected) == head.rejected_envelope_ids
        && (!policy_changed || head.content.is_none())
    {
        // An idle namespace publishes nothing.
        if identity_changed || policy_changed {
            head.updated_at = fyrr_core::clock::now();
            lease.publish(head.clone()).await?;
        }
        stage(stage_timings, "data_commit", data_start);
        return Ok(head.content.map_or(0, |p| p.lance_version));
    }
    let sequence = head.content.as_ref().map_or(Ok(1), |p| {
        p.sequence
            .checked_add(1)
            .ok_or(WriterError::PublicationSequenceOverflow)
    })?;
    let content: Vec<_> = envelopes
        .iter()
        .filter(|e| matches!(e.payload, EnvelopePayload::Content(_)))
        .collect();
    let non_content: Vec<_> = envelopes
        .iter()
        .filter(|e| !matches!(e.payload, EnvelopePayload::Content(_)))
        .collect();
    let mut deferred = head
        .content
        .is_some()
        .then(crate::apply::DeferredFiles::default);
    let writes = api.as_ref().map(|group| group.writes);
    if let Some(group) = api {
        work.queued = group.queued;
        for write in group.writes {
            if let Some(issued) = write.retry.as_ref().and_then(|r| r.issued) {
                work.written
                    .issued
                    .insert(write.envelope.envelope_id.clone(), issued);
            }
        }
    }
    work.apply_groups(
        &non_content,
        &content,
        sequence,
        rejected,
        deferred.as_mut(),
    )
    .await?;
    if !work.written.stale.is_empty() {
        outcome.stale = std::mem::take(&mut work.written.stale);
        envelopes.retain(|e| !outcome.stale.contains(&e.envelope_id));
    }
    // Envelopes whose deferred `verify_files` failed on a warm commit (API
    // unread or file-binding refusal) leave `envelopes` here, matching
    // `accept_envelopes` before `verify_content` and the idle return on a
    // first publication. Envelopes refused later in apply (such as revision
    // conflicts or undeclared rows) stay in `envelopes`, matching `main`.
    if let Some(deferred) = deferred {
        unread.extend(deferred.unread.iter().cloned());
        if !deferred.unread.is_empty() || !deferred.refused.is_empty() {
            envelopes.retain(|e| {
                !deferred.unread.contains(&e.envelope_id)
                    && !deferred.refused.contains(&e.envelope_id)
            });
        }
    }
    let non_content: Vec<_> = envelopes
        .iter()
        .filter(|e| !matches!(e.payload, EnvelopePayload::Content(_)))
        .collect();
    // An envelope refused while it was applied is rejected, never applied.
    let mut applied = envelopes
        .iter()
        .filter(|e| !rejected.contains(&e.envelope_id))
        .collect();
    work.apply_non_content(
        &mut head,
        current_policy,
        &markers,
        non_content,
        &mut applied,
        rejected,
        sequence,
    )
    .await?;
    for (source, named) in &ended {
        work.close_unnamed(source, named).await?;
    }
    stage(stage_timings, "data_commit", data_start);
    let native::ContentWork {
        dataset,
        mut lineage,
        acl_changed,
        written,
        listed,
        ..
    } = work;
    if envelopes.is_empty()
        && lineage.transactions.is_empty()
        && on_chains(rejected) == head.rejected_envelope_ids
        && (!policy_changed || head.content.is_none())
    {
        if identity_changed || policy_changed {
            head.updated_at = fyrr_core::clock::now();
            lease.publish(head.clone()).await?;
        }
        return Ok(head.content.map_or(0, |p| p.lance_version));
    }
    let content_changed = !envelopes.is_empty() || !lineage.transactions.is_empty();
    let verify_start = std::time::Instant::now();
    let verified = match &dataset {
        Some(dataset) if content_changed => {
            verify_content(
                config, dataset, &head, &envelopes, rejected, sequence, &written,
            )
            .await?
        }
        Some(_) => Some(crate::apply::Verified::default()),
        None => None,
    };
    stage(stage_timings, "verify", verify_start);
    let (Some(mut dataset), Some(mut counted)) = (dataset, verified) else {
        let publication_start = std::time::Instant::now();
        publish_rejections(
            config, lease, head, unchanged, &envelopes, &judged, rejected,
        )
        .await?;
        stage(stage_timings, "publication", publication_start);
        return Ok(0);
    };
    *outcome_applied = std::mem::take(&mut counted.applied);
    // Later writes can replace a match before verification sees the final rows.
    for (id, matches) in written.matches {
        outcome_applied.entry(id).or_default().matches = matches;
    }
    // A listing that applied every delete it derives clears what a recovery
    // gate waits for of it, in the publication that serves those deletes.
    if configures {
        let listings_start = std::time::Instant::now();
        clear_listings(
            config,
            lease,
            store.as_ref(),
            &root,
            &mut head,
            current_policy,
            &listed,
        )
        .await?;
        stage(stage_timings, "listings", listings_start);
    }
    rejected.sort();
    counted.include_previous(previous_manifest.as_ref());
    if needs_index_build(content_changed, previous_manifest.as_ref(), config) {
        build_indexes(
            config,
            lease,
            &mut dataset,
            &mut lineage,
            (&counted, &envelopes),
            previous_manifest.as_ref(),
            stage_timings,
        )
        .await?;
    }
    head.rejected_envelope_ids = on_chains(rejected);
    // Only verification determines the final per-request counts. A skipped
    // keyed write still needs a fenced head CAS, but no new content version.
    let skipped = lineage.transactions.is_empty()
        && !acl_changed
        && head == unchanged
        && rejected.is_empty()
        && unread.is_empty()
        && writes.is_some()
        && !envelopes.is_empty();
    let mut recorded = false;
    for write in writes.unwrap_or_default() {
        if let Some(retry) = &write.retry
            && let Ok(response) = write.result(outcome)
        {
            retry.record(&mut head, response)?;
            recorded = true;
        }
    }
    if skipped && let Some(version) = head.content.as_ref().map(|p| p.lance_version) {
        verify_lineage(&dataset, &lineage).await?;
        if recorded {
            outcome.writes_only = true;
            lease.publish(head).await?;
        } else {
            // Confirm the lease before answering a condition without a CAS.
            lease.held_in_storage().await?;
        }
        return Ok(version);
    }
    let publication_start = std::time::Instant::now();
    let incarnation = head.incarnation.clone();
    let (pointer, manifest) = publish(
        config,
        lease,
        &dataset,
        head,
        lineage,
        PublishOptions {
            has_hidden: Some(!current_policy.hidden_documents.is_empty()),
            applied: &applied,
            verified: Some(&counted),
            acl_changed,
            checked: read_by.as_ref().zip(previous_manifest.as_ref()),
            ..PublishOptions::default()
        },
    )
    .await?;
    hold_published(config, incarnation, &pointer, manifest)?;
    stage(stage_timings, "publication", publication_start);
    Ok(pointer.lance_version)
}

/// Whether a publication must run `build_indexes`: always when fragments
/// changed or no prior manifest exists, and also when FTS analyzer/position
/// settings differ from the previous manifest so FTS self-heal is preserved.
fn needs_index_build(
    content_changed: bool,
    previous_manifest: Option<&ContentManifest>,
    config: &Config,
) -> bool {
    content_changed
        || previous_manifest.is_none_or(|m| {
            let (built, wanted) = (&m.settings.namespace, &config.namespace.settings);
            built.analyzer != wanted.analyzer || built.fts_positions != wanted.fts_positions
        })
}

/// Publishes the rejections alone, when no content publishes. `unchanged` is the
/// head before the grants of `envelopes` were prepared.
async fn publish_rejections(
    config: &Config,
    lease: &LeaseGuard,
    head: ServingHead,
    unchanged: ServingHead,
    envelopes: &[PreparedEnvelope],
    judged: &[accept::Judged],
    rejected: &mut Vec<String>,
) -> Result<()> {
    // What is accepted waits, but never behind a rejected one of its chain:
    // it is rejected with it, and read again.
    let mut newest = BTreeMap::new();
    for (key, sequence, _) in judged.iter().filter(|(.., id)| rejected.contains(id)) {
        let newest = newest.entry(key).or_insert(*sequence);
        *newest = (*newest).max(*sequence);
    }
    for envelope in envelopes {
        let key = (envelope.source_id.clone(), envelope.kind);
        if newest.get(&key).is_some_and(|n| *n > envelope.sequence) {
            let reason = "chain_rewind_required";
            crate::apply::reject(config, envelope, reason, rejected).await?;
        }
    }
    // No content publishes, only the rejections. A permissions envelope
    // has no rows to be checked against before the first content: it
    // waits, and its container grants are not published without them.
    let mut head = if envelopes.iter().any(|e| e.kind == SyncKind::Permissions) {
        unchanged
    } else {
        head
    };
    head.rejected_envelope_ids = open_rejections::<PreparedEnvelope>(&*rejected, &[]);
    head.updated_at = fyrr_core::clock::now();
    lease.publish(head).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commit::namespace::next_identity;
    use arrow_array::Array;
    use arrow_array::types::{Float16Type, Float32Type};
    use arrow_array::{ArrayRef, FixedSizeListArray, RecordBatch, RecordBatchIterator};
    use arrow_schema::{Field, Schema};
    use fyrr_core::config::{DenseElement, DenseMetric};

    const DIM: i32 = 32;
    const ROWS: usize = 600;

    async fn index_stats(tag: &str, rq_bits: u8, partition_rows: u32) -> serde_json::Value {
        index_stats_of(
            tag,
            rq_bits,
            partition_rows,
            DenseMetric::Cosine,
            DenseElement::F16,
        )
        .await
    }

    async fn index_stats_of(
        tag: &str,
        rq_bits: u8,
        partition_rows: u32,
        metric: DenseMetric,
        element: DenseElement,
    ) -> serde_json::Value {
        let number = |row: usize, d: usize| ((row * 7 + d * 3) % 17) as f32 - 8.0;
        let vectors: ArrayRef = match element {
            DenseElement::F16 => Arc::new(FixedSizeListArray::from_iter_primitive::<
                Float16Type,
                _,
                _,
            >(
                (0..ROWS).map(|row| {
                    Some((0..DIM as usize).map(move |d| Some(half::f16::from_f32(number(row, d)))))
                }),
                DIM,
            )),
            DenseElement::F32 => Arc::new(FixedSizeListArray::from_iter_primitive::<
                Float32Type,
                _,
                _,
            >(
                (0..ROWS).map(|row| Some((0..DIM as usize).map(move |d| Some(number(row, d))))),
                DIM,
            )),
        };
        let schema = Arc::new(Schema::new(vec![Field::new(
            "vector",
            vectors.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![vectors]).unwrap();
        let root = crate::repo()
            .join("target/lance-pin")
            .join(format!("{tag}-{}", std::process::id()));
        let mut dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            root.to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        dataset
            .create_index(
                &["vector"],
                IndexType::Vector,
                Some("vector_idx".into()),
                &vector_index_params(ROWS, rq_bits, partition_rows, metric),
                true,
            )
            .await
            .unwrap();
        let stats =
            serde_json::from_str(&dataset.index_statistics("vector_idx").await.unwrap()).unwrap();
        std::fs::remove_dir_all(root).unwrap();
        stats
    }

    #[tokio::test]
    async fn vector_index_uses_the_configured_rabitq_bits_and_partition_rows() {
        for (bits, partition_rows, partitions) in
            [(1u8, 550u32, 2), (3, 550, 2), (1, 100, 6), (1, 64, 10)]
        {
            let stats = index_stats(
                &format!("rq-bits-{bits}-partition-rows-{partition_rows}"),
                bits,
                partition_rows,
            )
            .await;
            let index = &stats["indices"][0];
            assert_eq!(index["sub_index"]["num_bits"], bits, "{stats}");
            assert_eq!(index["num_partitions"], partitions, "{stats}");
        }
    }

    /// Every metric builds an IVF_RQ index over both element types in the
    /// pinned Lance, and the index records the metric it was built with.
    #[tokio::test]
    async fn vector_index_uses_the_configured_metric_on_both_element_types() {
        for (metric, name) in [
            (DenseMetric::Cosine, "cosine"),
            (DenseMetric::SquaredL2, "l2"),
            (DenseMetric::Dot, "dot"),
        ] {
            for element in [DenseElement::F16, DenseElement::F32] {
                let stats = index_stats_of(
                    &format!("metric-{name}-{element:?}"),
                    1,
                    550,
                    metric,
                    element,
                )
                .await;
                assert_eq!(stats["indices"][0]["metric_type"], name, "{stats}");
            }
        }
    }

    /// A first publication of connectors whose check cannot read the table rejects
    /// none of its envelopes: the commit fails, and the next one passes.
    #[tokio::test]
    async fn a_read_that_fails_in_the_check_of_a_first_publication_rejects_nothing() {
        let (config, root) = crate::lease::tests::local_config("verify-read");
        let head = crate::lease::tests::put_head(&config).await;
        assert!(head.content.is_none() && config.namespace.settings.write_api.is_none());
        // The table holds a row of another document than the one deleted.
        let row = crate::apply::marker_row(
            config.embedding.dimensions,
            config.namespace.settings.dense_element,
            "docs",
            "other",
            &crate::apply::DocumentState::default(),
        )
        .unwrap();
        let table = root.join("verify-read.lance");
        let schema = row.schema();
        let rows = RecordBatchIterator::new([Ok(row)], schema);
        let dataset = Dataset::write(rows, table.to_str().unwrap(), None)
            .await
            .unwrap();
        let mut envelope = crate::commit::direct::tests::envelope(&config);
        envelope.source_id = "docs".into();
        let envelopes = [envelope];
        let written = crate::apply::Written::default();
        let verify = async |rejected: &mut Vec<String>| {
            let verified =
                verify_content(&config, &dataset, &head, &envelopes, rejected, 1, &written).await;
            verified.map(|verified| verified.is_some())
        };
        let data = std::fs::read_dir(table.join("data"))
            .unwrap()
            .map(|file| file.unwrap().path())
            .collect::<Vec<_>>();
        // Storage refuses their reads for now; a file that is gone is another thing.
        use std::os::unix::fs::PermissionsExt;
        let mode = |mode| {
            for file in &data {
                std::fs::set_permissions(file, std::fs::Permissions::from_mode(mode)).unwrap();
            }
        };
        mode(0o000);
        if std::fs::File::open(&data[0]).is_ok() {
            // Root reads them anyway: nothing to refuse.
            mode(0o644);
            return;
        }
        let mut rejected = Vec::new();
        let refused = verify(&mut rejected).await;
        mode(0o644);
        assert_eq!(
            refused.map_err(WriterError::as_str),
            Err("storage_unavailable")
        );
        assert!(rejected.is_empty(), "{rejected:?}");
        assert_eq!(verify(&mut rejected).await, Ok(true));
        assert!(rejected.is_empty() && !root.join("namespaces/verify-read/rejections").exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A row of `root` as its source `source` stages it, of revision `rev-0`,
    /// with `text`.
    fn staged_row(config: &Config, source: &str, root: &str, text: &str) -> RecordBatch {
        let (dimensions, element) = (
            config.embedding.dimensions,
            config.namespace.settings.dense_element,
        );
        let state = crate::apply::DocumentState {
            revision: Some("rev-0".into()),
            ..Default::default()
        };
        let row = crate::apply::marker_row(dimensions, element, source, root, &state).unwrap();
        let mut columns = row.columns().to_vec();
        for (name, value) in [("source_id", source), ("searchable_text", text)] {
            let at = row.schema().index_of(name).unwrap();
            columns[at] = Arc::new(arrow_array::StringArray::from(vec![value]));
        }
        let at = row.schema().index_of("vector").unwrap();
        let ones = vec![1.0f32; dimensions as usize];
        columns[at] = crate::prepare::vector_column(element, dimensions, [&ones[..]].into_iter());
        RecordBatch::try_new(row.schema(), columns).unwrap()
    }

    /// The namespace's dataset, of one row of `docs`.
    async fn stored_table(config: &Config) {
        let table = staged_row(config, "docs", "other", "text");
        let schema = table.schema();
        let params = lance::dataset::WriteParams {
            store_params: Some(store_params(config).unwrap()),
            ..Default::default()
        };
        let uri = fyrr_storage::dataset_uri(config);
        Dataset::write(
            RecordBatchIterator::new([Ok(table)], schema),
            &uri,
            Some(params),
        )
        .await
        .unwrap();
    }

    /// `row` staged as a fragment of the namespace's dataset, and an envelope of
    /// its source that replaces its document with it, bound to its file, the
    /// path of which under the dataset it gives too.
    async fn staged_envelope(config: &Config, row: RecordBatch) -> (PreparedEnvelope, String) {
        let source =
            arrow_array::cast::AsArray::as_string::<i32>(row.column_by_name("source_id").unwrap())
                .value(0)
                .to_owned();
        let root_id =
            arrow_array::cast::AsArray::as_string::<i32>(row.column_by_name("root_id").unwrap())
                .value(0)
                .to_owned();
        let uri = fyrr_storage::dataset_uri(config);
        let params = lance::dataset::WriteParams {
            store_params: Some(store_params(config).unwrap()),
            ..Default::default()
        };
        let schema = row.schema();
        let fragment = lance::dataset::fragment::write::FragmentCreateBuilder::new(&uri)
            .write_params(&params)
            .write(RecordBatchIterator::new([Ok(row)], schema), None)
            .await
            .unwrap();
        let paths: Vec<_> = (fragment.files.iter())
            .map(|file| format!("data/{}", file.path))
            .collect();
        let (store, ns) = namespace_store(config).unwrap();
        let (files, digest) = crate::prepare::bind_files(store.as_ref(), &ns, &paths, None)
            .await
            .unwrap();
        let mut envelope = crate::commit::direct::tests::envelope(config);
        envelope.source_id = source;
        if let EnvelopePayload::Content(payload) = &mut envelope.payload {
            payload.documents[0].root_id = root_id;
            payload.documents[0].intent = DocumentIntent::Replace;
            payload.documents[0].records = 1;
            payload.fragments = vec![PreparedFragment {
                rows: 1,
                files,
                lance_fragment: serde_json::to_value(&fragment).unwrap(),
                digest,
            }];
        }
        (envelope, paths[0].clone())
    }

    /// Writes of the API whose staged file another one replaced, or deleted,
    /// after the commit accepted them are refused when they are applied, each
    /// alone: the file is bound again right before its rows are read.
    #[tokio::test]
    async fn a_staged_file_changed_or_gone_after_acceptance_refuses_its_write_alone() {
        let (config, root) = crate::lease::tests::local_config("staged-after");
        crate::lease::tests::put_head(&config).await;
        stored_table(&config).await;
        let api = fyrr_core::connector::API_SOURCE_ID;
        let staged =
            async |text| staged_envelope(&config, staged_row(&config, api, "d", text)).await;
        let (kept, _) = staged("text").await;
        let (changed, changed_path) = staged("text").await;
        let (gone, gone_path) = staged("text").await;
        let content = |e: &PreparedEnvelope| match &e.payload {
            EnvelopePayload::Content(payload) => payload.clone(),
            _ => unreachable!(),
        };
        for envelope in [&kept, &changed, &gone] {
            let accepted =
                crate::apply::verify_files(&config, envelope, &content(envelope), false).await;
            assert!(accepted.is_ok(), "{accepted:?}");
        }
        // Other text of the same row, in the file the envelope bound; and a
        // file deleted.
        let (_, other) = staged("other text").await;
        let dataset_dir = root.join("namespaces/staged-after/dataset.lance");
        std::fs::copy(dataset_dir.join(&other), dataset_dir.join(&changed_path)).unwrap();
        std::fs::remove_file(dataset_dir.join(&gone_path)).unwrap();
        let dataset = Dataset::open(&fyrr_storage::dataset_uri(&config))
            .await
            .unwrap();
        let rows = async |e| {
            let read = crate::apply::verified_staged(&config, &dataset, e, false).await;
            read.map(|rows| rows.num_rows())
        };
        assert_eq!(rows(&kept).await, Ok(1));
        assert_eq!(rows(&changed).await, Err(WriterError::ChangedRowsInvalid));
        assert_eq!(rows(&gone).await, Err(WriterError::ChangedRowsInvalid));
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Once content is published, `accept::refusal` checks only fragment
    /// metadata so each staged file is fetched and hashed once per commit
    /// (`verify_deferred` before grouping and scanning), while a first publication
    /// keeps `verify_files` at acceptance. Covers single full-GET count,
    /// missing-file rejection without advancing sequence, mixed valid +
    /// tampered-readable batch collapsing into one native Update, and
    /// preserving sequence advancement when an API write passes file binding
    /// but fails row validation.
    #[tokio::test]
    async fn warm_commit_hashes_staged_files_once_and_refuses_missing_without_publishing() {
        let (_, root) = crate::lease::tests::local_config("staged-once");
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='staged-once'\n\
             [storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [identity]\nhashing_key={{env='PATH'}}\n\
             [namespace.write_api]\nopen=true\n",
            root.display()
        ))
        .unwrap()
        .config;
        crate::commit::create(&config).await.unwrap();
        let api = fyrr_core::connector::API_SOURCE_ID;
        let (seed, _) = staged_envelope(&config, staged_row(&config, api, "d", "seed")).await;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let before_head = lease.head().await.unwrap();
        let (store, ns) = namespace_store(&config).unwrap();
        let policy = rewritable_policy(&config, store.as_ref(), &ns, &before_head)
            .await
            .unwrap();
        let fences = RejectionFences::new(&[]);

        // Before first content: a missing staged file is refused at acceptance.
        let (gone_first, gone_first_path) =
            staged_envelope(&config, staged_row(&config, api, "d", "text")).await;
        let dataset_dir = root.join("namespaces/staged-once/dataset.lance");
        std::fs::remove_file(dataset_dir.join(&gone_first_path)).unwrap();
        assert_eq!(
            accept::refusal(&config, &before_head, &policy, &fences, &gone_first)
                .await
                .unwrap(),
            Some(WriterError::ChangedRowsInvalid.as_str())
        );

        // Publish the first content so `head.content.is_some()`.
        commit_one(&config, false, &lease, vec![seed], &mut Outcome::default())
            .await
            .unwrap();
        let published_head = lease.head().await.unwrap();
        let seq = published_head.content.as_ref().unwrap().sequence;

        // Warm commit: `accept::refusal` still refuses bad fragment metadata
        // without reading storage, and skips reading a missing staged file.
        let (mut bad_meta, _) =
            staged_envelope(&config, staged_row(&config, api, "d", "text")).await;
        if let EnvelopePayload::Content(p) = &mut bad_meta.payload {
            p.fragments[0].lance_fragment["files"][0]["path"] = serde_json::json!("other.lance");
        }
        assert_eq!(
            accept::refusal(&config, &published_head, &policy, &fences, &bad_meta)
                .await
                .unwrap(),
            Some(WriterError::ChangedRowsInvalid.as_str())
        );

        let (mut gone_warm, gone_warm_path) =
            staged_envelope(&config, staged_row(&config, api, "d", "text")).await;
        gone_warm.envelope_id = format!("env-{}", "1".repeat(32));
        std::fs::remove_file(dataset_dir.join(&gone_warm_path)).unwrap();
        assert_eq!(
            accept::refusal(&config, &published_head, &policy, &fences, &gone_warm)
                .await
                .unwrap(),
            None
        );

        let mut outcome = Outcome::default();
        commit_one(
            &config,
            false,
            &lease,
            vec![gone_warm.clone()],
            &mut outcome,
        )
        .await
        .unwrap();
        assert_eq!(outcome.rejected, vec![gone_warm.envelope_id]);
        assert_eq!(
            lease
                .head()
                .await
                .unwrap()
                .content
                .as_ref()
                .unwrap()
                .sequence,
            seq
        );

        // A valid warm commit fetches and hashes its staged file exactly once.
        let (mut once_valid, once_path) =
            staged_envelope(&config, staged_row(&config, api, "d2", "once")).await;
        once_valid.envelope_id = format!("env-{}", "2".repeat(32));
        let reads = crate::prepare::STREAMED_DIGEST_READS
            .scope(std::cell::RefCell::new(Vec::new()), async {
                let mut outcome = Outcome::default();
                commit_one(
                    &config,
                    false,
                    &lease,
                    vec![once_valid.clone()],
                    &mut outcome,
                )
                .await
                .unwrap();
                assert!(outcome.rejected.is_empty(), "{outcome:?}");
                crate::prepare::STREAMED_DIGEST_READS.with(|r| r.borrow().clone())
            })
            .await;
        let expected_suffix = format!("dataset.lance/{once_path}");
        assert_eq!(
            reads
                .iter()
                .filter(|p| p.ends_with(&expected_suffix))
                .count(),
            1,
            "expected exactly 1 full GET of {expected_suffix}, got {reads:?}"
        );
        let after_valid = lease.head().await.unwrap().content.unwrap();
        assert_eq!(after_valid.sequence, seq + 1);

        // Mixed batch [valid X, tampered-readable X, valid Y]: the tampered
        // file is replaced with another readable Lance file (mismatched digest),
        // rejected before grouping so X and Y still commit in one Update
        // (+2 Lance versions: 1 Update + 1 index, not +3 from two Updates).
        let (mut valid_x, _) =
            staged_envelope(&config, staged_row(&config, api, "x", "fresh x")).await;
        valid_x.envelope_id = format!("env-{}", "3".repeat(32));
        let (mut tampered_x, tampered_path) =
            staged_envelope(&config, staged_row(&config, api, "x", "old x")).await;
        tampered_x.envelope_id = format!("env-{}", "4".repeat(32));
        let (_, replacement_path) = staged_envelope(
            &config,
            staged_row(&config, api, "x", "other readable text"),
        )
        .await;
        std::fs::copy(
            dataset_dir.join(&replacement_path),
            dataset_dir.join(&tampered_path),
        )
        .unwrap();
        let (mut valid_y, _) =
            staged_envelope(&config, staged_row(&config, api, "y", "fresh y")).await;
        valid_y.envelope_id = format!("env-{}", "5".repeat(32));
        let mut mixed = Outcome::default();
        commit_one(
            &config,
            false,
            &lease,
            vec![valid_x, tampered_x.clone(), valid_y],
            &mut mixed,
        )
        .await
        .unwrap();
        assert_eq!(mixed.rejected, vec![tampered_x.envelope_id]);
        let after_mixed = lease.head().await.unwrap().content.unwrap();
        assert_eq!(after_mixed.sequence, after_valid.sequence + 1);
        assert_eq!(
            after_mixed.lance_version - after_valid.lance_version,
            2,
            "valid X and valid Y should share one native Update (+1) and one index commit (+1)"
        );

        // An API write whose staged file matches its digest but fails row
        // validation (undeclared row count) is rejected after `verify_files`
        // and still advances sequence just as on `main`.
        let (mut bad_rows, _) =
            staged_envelope(&config, staged_row(&config, api, "z", "undeclared")).await;
        bad_rows.envelope_id = format!("env-{}", "6".repeat(32));
        if let EnvelopePayload::Content(p) = &mut bad_rows.payload {
            p.documents[0].records = 2;
        }
        let mut bad_rows_out = Outcome::default();
        commit_one(
            &config,
            false,
            &lease,
            vec![bad_rows.clone()],
            &mut bad_rows_out,
        )
        .await
        .unwrap();
        assert_eq!(bad_rows_out.rejected, vec![bad_rows.envelope_id]);
        assert_eq!(
            lease
                .head()
                .await
                .unwrap()
                .content
                .as_ref()
                .unwrap()
                .sequence,
            after_mixed.sequence + 1
        );

        lease.release().await.unwrap();

        // Model a legacy restore that changed the positions of two same-type
        // fields. Neither a memory batch nor a readable spill may be published.
        use crate::commit::direct::{Queue, direct, tests::write};
        use crate::prepare::QueuedRows;
        let row = staged_row(&config, api, "pending", "pending");
        let mut order: Vec<_> = (0..row.num_columns()).collect();
        let schema = row.schema();
        order.swap(
            schema.index_of("author").unwrap(),
            schema.index_of("project").unwrap(),
        );
        let batch = row.project(&order).unwrap();
        let (envelope, _) = staged_envelope(&config, batch.clone()).await;
        for rows in [
            QueuedRows::Spill(batch.schema()),
            QueuedRows::Memory {
                batch: batch.clone(),
                _room: Arc::new(tokio::sync::Semaphore::new(1))
                    .try_acquire_owned()
                    .unwrap(),
            },
        ] {
            let (mut request, mut answer) = write(&config, &published_head.incarnation);
            request.envelope = envelope.clone();
            if let (QueuedRows::Memory { .. }, EnvelopePayload::Content(payload)) =
                (&rows, &mut request.envelope.payload)
            {
                payload.fragments.clear();
            }
            request.rows = Some(rows);
            let (writes, mut queue) = Queue::new();
            assert!(writes.send(request).is_ok());
            direct(&config, &mut queue, true, &Default::default(), &|| false)
                .await
                .unwrap();
            assert_eq!(
                answer.try_recv().unwrap().unwrap_err(),
                crate::write_api::ApiError(503, "unavailable")
            );
        }
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        assert_eq!(
            lease.head().await.unwrap().content.unwrap().sequence,
            after_mixed.sequence + 1
        );
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Publish below the admission guard so the second source can invalidate
    /// both the API's metadata proof and its root-only lookup.
    #[tokio::test]
    async fn a_connector_after_api_rows_builds_the_omitted_indexes() {
        let (mut config, root) = crate::lease::tests::local_config("metadata-transition");
        config.namespace.settings = serde_json::from_str(r#"{"write_api":{"open":true}}"#).unwrap();
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        crate::commit::create(&config).await.unwrap();
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let mut previous = None;
        for (sequence, source) in [(1, fyrr_core::connector::API_SOURCE_ID), (2, "docs")] {
            let head = lease.head().await.unwrap();
            let mut work = native::ContentWork::open(&config, &lease, &head, false)
                .await
                .unwrap();
            let row = staged_row(&config, source, "a", "text");
            let mut columns = row.columns().to_vec();
            let (name, value) = if sequence == 1 {
                ("source_uri", "a")
            } else {
                ("author", "Ann")
            };
            columns[row.schema().index_of(name).unwrap()] =
                Arc::new(arrow_array::StringArray::from(vec![value]));
            let row = RecordBatch::try_new(row.schema(), columns).unwrap();
            let (envelope, _) = staged_envelope(&config, row).await;
            let mut rejected = Vec::new();
            work.apply_groups(&[], &[&envelope], sequence, &mut rejected, None)
                .await
                .unwrap();
            assert!(rejected.is_empty());
            let dataset = work.dataset.as_mut().unwrap();
            let envelopes = [envelope];
            let mut verified = crate::apply::verify_publication(
                &config,
                dataset,
                &envelopes,
                sequence,
                &[],
                &work.written,
            )
            .await
            .unwrap();
            verified.include_previous(previous.as_ref());
            build_indexes(
                &config,
                &lease,
                dataset,
                &mut work.lineage,
                (&verified, &envelopes),
                previous.as_ref(),
                false,
            )
            .await
            .unwrap();
            let (_, manifest) = publish(
                &config,
                &lease,
                dataset,
                head,
                work.lineage,
                PublishOptions {
                    verified: Some(&verified),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let has = |name| manifest.indexes.iter().any(|i| i.name == name);
            let proof = manifest.stats.empty_metadata.as_ref();
            assert_eq!(proof.is_some_and(|p| p.author), sequence == 1);
            for name in [
                "author_idx",
                "project_idx",
                "updated_at_idx",
                "record_id_idx",
                "source_uri_idx",
            ] {
                assert_eq!(has(name), sequence == 2, "{name}");
            }
            fyrr_reader::search::verify_indices(dataset, &manifest, &config.namespace.settings)
                .await
                .unwrap();
            previous = Some(manifest);
        }
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Exercise the writer below the namespace admission guard. Both sources
    /// name the same two roots, even their record IDs coincide.
    #[tokio::test]
    async fn a_step_keeps_conditions_rows_and_grants_with_their_source() {
        use crate::apply::{PermissionState, strings, tokens, with_state};
        use fyrr_core::connector::API_SOURCE_ID as API;
        let (mut config, root) = crate::lease::tests::created("source-step").await;
        config.namespace.settings.attributes.clear();
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let head = lease.head().await.unwrap();
        let mut work = native::ContentWork::open(&config, &lease, &head, false)
            .await
            .unwrap();
        let mut rejected = Vec::new();
        let mut seed = Vec::new();
        for source in ["docs", API] {
            for id in ["a", "b"] {
                let row = staged_row(&config, source, id, source);
                let mut state = crate::apply::state(&row, 0).unwrap();
                let readers = vec![format!("reader-{source}")];
                state.permission = Some(PermissionState {
                    readers: readers.clone(),
                    ..Default::default()
                });
                let row = with_state(&row, &state, &readers).unwrap();
                let (mut envelope, _) = staged_envelope(&config, row).await;
                envelope.envelope_id = format!("env-{:032}", seed.len());
                let EnvelopePayload::Content(p) = &mut envelope.payload else {
                    unreachable!()
                };
                p.documents[0].revision_order = Some(1);
                seed.push(envelope);
            }
        }
        let run: Vec<_> = seed.iter().collect();
        work.apply_groups(&[], &run, 1, &mut rejected, None)
            .await
            .unwrap();
        let dataset = work.dataset.as_ref().unwrap();
        let verified = verify_content(
            &config,
            dataset,
            &head,
            &seed,
            &mut rejected,
            1,
            &work.written,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(verified.empty_metadata.is_some());
        assert_eq!(verified.documents.unwrap().single_source, None);
        let mut enabled = config.clone();
        enabled.namespace.settings.write_api = Some(serde_json::from_str("{}").unwrap());
        let connector = crate::apply::verify_publication(
            &enabled,
            dataset,
            &seed[..2],
            1,
            &rejected,
            &work.written,
        )
        .await
        .unwrap();
        assert!(connector.empty_metadata.is_none());

        // Both deletes of a fail their conditions. Only the API may patch b.
        let condition = |source: &str| {
            serde_json::from_value(serde_json::json!({
                "field": "source_id", "op": "eq", "value": source
            }))
            .unwrap()
        };
        let change = |source: &str, id: &str, order: i64, matches: Option<&str>, patch: bool| {
            let mut envelope = crate::commit::direct::tests::envelope(&config);
            envelope.source_id = source.into();
            envelope.envelope_id = format!("env-{order:032}");
            let EnvelopePayload::Content(p) = &mut envelope.payload else {
                unreachable!()
            };
            let doc = &mut p.documents[0];
            doc.root_id = id.into();
            doc.source_revision = Some(format!("rev-{order}"));
            doc.revision_order = Some(order);
            doc.condition = matches.map(condition);
            if patch {
                doc.intent = DocumentIntent::Patch;
                doc.patch = Some(Box::new(DocumentPatch {
                    readers: Some(vec!["new".into()]),
                    attributes: Default::default(),
                    text: None,
                    vector: None,
                }));
            }
            envelope
        };
        let step = [
            change(API, "a", 4, Some("docs"), false),
            change("docs", "a", 5, Some(API), false),
            change(API, "b", 6, Some(API), true),
            change("docs", "b", 7, Some(API), true),
        ];
        let run: Vec<_> = step.iter().collect();
        work.apply_groups(&[], &run, 2, &mut rejected, None)
            .await
            .unwrap();
        let dataset = work.dataset.as_ref().unwrap();
        let verified =
            crate::apply::verify_publication(&config, dataset, &step, 2, &rejected, &work.written)
                .await
                .unwrap();
        assert_eq!(verified.applied.len(), 1);
        assert_eq!(verified.applied[&step[2].envelope_id].patched, 1);
        let check = async |dataset: &Dataset, source: &str, id: &str, reader: &str| {
            let rows = dataset
                .scan()
                .filter(&crate::apply::rows_filter(source, &[id.into()]))
                .unwrap()
                .try_into_batch()
                .await
                .unwrap();
            assert_eq!(rows.num_rows(), 1);
            assert_eq!(strings(&rows, "searchable_text").unwrap().value(0), source);
            assert_eq!(tokens(&rows, 0).unwrap(), [reader]);
        };
        check(dataset, API, "a", "reader-_api").await;
        check(dataset, "docs", "a", "reader-docs").await;
        check(dataset, API, "b", "new").await;
        check(dataset, "docs", "b", "reader-docs").await;

        // A later API upsert can replace its own grant in full. Replay the
        // original row over the patch, without changing the connector's grant.
        let mut replace = seed[3].clone();
        replace.envelope_id = format!("env-{:032}", 8);
        let EnvelopePayload::Content(p) = &mut replace.payload else {
            unreachable!()
        };
        p.documents[0].revision_order = Some(8);
        p.documents[0].condition = Some(condition(API));
        work.apply_groups(&[], &[&replace], 3, &mut rejected, None)
            .await
            .unwrap();
        let dataset = work.dataset.as_ref().unwrap();
        check(dataset, API, "b", "reader-_api").await;
        check(dataset, "docs", "b", "reader-docs").await;

        let deletes = [
            change(API, "a", 9, None, false),
            change("docs", "b", 10, None, false),
        ];
        work.apply_groups(&[], &[&deletes[0], &deletes[1]], 4, &mut rejected, None)
            .await
            .unwrap();
        let dataset = work.dataset.as_ref().unwrap();
        crate::apply::verify_publication(&config, dataset, &deletes, 4, &rejected, &work.written)
            .await
            .unwrap();
        assert!(rejected.is_empty());
        check(dataset, "docs", "a", "reader-docs").await;
        check(dataset, API, "b", "reader-_api").await;
        drop(work);
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A step deletes the stored rows of the documents it changes and names no
    /// other in its delete: one that has no row of its keys in the dataset has
    /// nothing to delete, so a step of new documents runs no delete scan. The
    /// stored documents it replaces or deletes keep no old row, and each
    /// document has one row after it.
    #[tokio::test]
    async fn a_step_deletes_only_the_stored_documents_it_changes() {
        let (_, root) = crate::lease::tests::local_config("step-deletes");
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='step-deletes'\n\
             [storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [identity]\nhashing_key={{env='PATH'}}\n\
             [namespace.write_api]\nopen=true\n",
            root.display()
        ))
        .unwrap()
        .config;
        crate::commit::create(&config).await.unwrap();
        let api = fyrr_core::connector::API_SOURCE_ID;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let mut ids = 0..;
        let mut change = |mut envelope: PreparedEnvelope, order| {
            envelope.envelope_id = format!("env-{:032}", ids.next().unwrap());
            if let EnvelopePayload::Content(payload) = &mut envelope.payload {
                payload.documents[0].source_revision = Some(format!("rev-{order}"));
                payload.documents[0].revision_order = Some(order);
            }
            envelope
        };
        // A replacement of revision `rev-{order}`.
        let replace = async |root_id, text, order: u64| {
            let row = staged_row(&config, api, root_id, text);
            let mut columns = row.columns().to_vec();
            let at = row.schema().index_of("source_revision").unwrap();
            columns[at] = Arc::new(arrow_array::StringArray::from(vec![format!("rev-{order}")]));
            let row = RecordBatch::try_new(row.schema(), columns).unwrap();
            staged_envelope(&config, row).await.0
        };
        let delete = |root_id: &str| {
            let mut envelope = crate::commit::direct::tests::envelope(&config);
            if let EnvelopePayload::Content(payload) = &mut envelope.payload {
                payload.documents[0].root_id = root_id.into();
            }
            envelope
        };
        let seed = vec![
            change(replace("kept", "seed", 1).await, 1),
            change(replace("gone", "seed", 1).await, 1),
        ];
        let mut outcome = Outcome::default();
        commit_one(&config, false, &lease, seed, &mut outcome)
            .await
            .unwrap();
        assert!(outcome.rejected.is_empty(), "{outcome:?}");
        let step = vec![
            change(replace("kept", "again", 2).await, 2),
            change(replace("new", "new", 2).await, 2),
            change(delete("gone"), 2),
            change(delete("never"), 2),
        ];
        let head = lease.head().await.unwrap();
        let published = fyrr_storage::pinned(&config, &head).await.unwrap();
        let run: Vec<_> = step.iter().collect();
        let mut state = crate::apply::StepState::read(&config, &published, &run)
            .await
            .unwrap();
        let (mut rejected, mut written) = (Vec::new(), crate::apply::Written::default());
        let mut deleted = Vec::new();
        for envelope in &step {
            let (changed, rows, _) = crate::apply::content(
                &config,
                &published,
                envelope,
                None,
                &mut state,
                2,
                &mut rejected,
                &mut written,
            )
            .await
            .unwrap();
            assert!(!rows.is_empty(), "{}", envelope.envelope_id);
            deleted.extend(changed);
        }
        assert!(rejected.is_empty(), "{rejected:?}");
        assert_eq!(
            deleted,
            ["kept", "gone"],
            "only stored documents are deleted"
        );

        let rows = async |filter: &str| {
            let head = lease.head().await.unwrap();
            let published = fyrr_storage::pinned(&config, &head).await.unwrap();
            let batch = published
                .scan()
                .project(&["root_id", "searchable_text", "metadata_json"])
                .unwrap()
                .filter(filter)
                .unwrap()
                .try_into_batch()
                .await
                .unwrap();
            let (roots, text) = (
                crate::apply::strings(&batch, "root_id").unwrap(),
                crate::apply::strings(&batch, "searchable_text").unwrap(),
            );
            let mut rows: Vec<_> = (0..batch.num_rows())
                .map(|row| {
                    (
                        roots.value(row).to_owned(),
                        text.is_valid(row).then(|| text.value(row).to_owned()),
                        crate::apply::state(&batch, row).unwrap().deleted,
                    )
                })
                .collect();
            rows.sort();
            rows
        };
        let one = |root: &str, text: Option<&str>, deleted| {
            (root.to_owned(), text.map(str::to_owned), deleted)
        };
        commit_one(&config, false, &lease, step, &mut outcome)
            .await
            .unwrap();
        assert!(outcome.rejected.is_empty(), "{outcome:?}");
        // One row of each document: the replaced and the deleted one keep no
        // old row, and each delete leaves its marker.
        let after = rows("true").await;
        assert_eq!(after.len(), 4, "{after:?}");
        let (markers, live): (Vec<_>, Vec<_>) = after.into_iter().partition(|row| row.2);
        assert_eq!(
            live,
            [
                one("kept", Some("again"), false),
                one("new", Some("new"), false)
            ]
        );
        let markers: Vec<_> = markers.into_iter().map(|row| row.0).collect();
        assert_eq!(markers, ["gone", "never"]);
        // A marker is a stored row: the document written again replaces it.
        let mut back = change(replace("never", "back", 3).await, 3);
        back.sequence = 1;
        commit_one(&config, false, &lease, vec![back], &mut outcome)
            .await
            .unwrap();
        assert!(outcome.rejected.is_empty(), "{outcome:?}");
        assert_eq!(
            rows("root_id = 'never'").await,
            [one("never", Some("back"), false)]
        );
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Deferred `verify_files` on a warm commit preserves `main`'s connector
    /// and first-publication behavior:
    /// 1. A connector envelope with an old `table_schema_version.major` AND a
    ///    missing staged file is rejected with `changed_rows_invalid` rather
    ///    than aborting the batch with `namespace_layout_old`.
    /// 2. A connector envelope rejected by deferred `verify_files` is excluded
    ///    from `verify_content` so an unreadable fragment of its source cannot
    ///    block another source's valid write.
    /// 3. On a first publication (`deferred: None`), transient unreadability of
    ///    an API staged file propagates `StorageUnavailable` for retry instead
    ///    of routing to `outcome.unread`.
    #[tokio::test]
    async fn warm_commit_deferred_verify_preserves_connector_and_first_pub_semantics() {
        let (_, root) = crate::lease::tests::local_config("staged-conn");
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='staged-conn'\n\
             [storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [identity]\nhashing_key={{env='PATH'}}\n\
             [[sources]]\nid='a'\ntype='test'\npermissions='fixed'\nreaders=['grp:a']\n\
             [[sources]]\nid='b'\ntype='test'\npermissions='fixed'\nreaders=['grp:b']\n",
            root.display()
        ))
        .unwrap()
        .config;
        crate::commit::create(&config).await.unwrap();
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let dataset_dir = root.join("namespaces/staged-conn/dataset.lance");

        let chain_env = |mut env: PreparedEnvelope, source: &str, seq: u64| {
            env.source_id = source.into();
            env.sequence = seq;
            env.envelope_id = fyrr_core::envelope::leased_envelope_id(
                &env.namespace,
                source,
                env.kind,
                seq,
                env.rejection_generation,
                env.cursor.start.as_deref(),
                env.lease_generation,
            );
            env
        };

        // Publish source A first so `head.content.is_some()` and A has a
        // published, indexed fragment.
        let (seed_a, _) = staged_envelope(&config, staged_row(&config, "a", "ra", "seed a")).await;
        let seed_a = chain_env(seed_a, "a", 1);
        commit_one(
            &config,
            false,
            &lease,
            vec![seed_a],
            &mut Outcome::default(),
        )
        .await
        .unwrap();

        // 1. Old table major + missing staged file => rejected (not NamespaceLayoutOld).
        let (old_missing, old_missing_path) =
            staged_envelope(&config, staged_row(&config, "a", "ra", "old")).await;
        let mut old_missing = chain_env(old_missing, "a", 2);
        if let EnvelopePayload::Content(p) = &mut old_missing.payload {
            p.table_schema_version.major = 1;
        }
        std::fs::remove_file(dataset_dir.join(&old_missing_path)).unwrap();
        let mut out1 = Outcome::default();
        commit_one(&config, false, &lease, vec![old_missing.clone()], &mut out1)
            .await
            .unwrap();
        assert_eq!(out1.rejected, vec![old_missing.envelope_id.clone()]);
        assert!(
            taken(&config, &lease.head().await.unwrap())
                .await
                .unwrap()
                .open_rejections
                .contains(&old_missing.envelope_id)
        );
        let marker = root
            .join("namespaces/staged-conn/rejections")
            .join(format!("{}.json", old_missing.envelope_id));
        let marker_body = std::fs::read_to_string(&marker).unwrap();
        assert!(
            marker_body.contains("changed_rows_invalid"),
            "{marker_body}"
        );

        // 2. Mixed batch [bad-digest A, valid B]: make A's already-published
        // fragment unreadable while keeping B's staged file valid; because
        // rejected A leaves `envelopes` before `verify_content`, B publishes.
        let before_head = lease.head().await.unwrap();
        let published_a_files: Vec<_> = Dataset::open(&fyrr_storage::dataset_uri(&config))
            .await
            .unwrap()
            .get_fragments()
            .into_iter()
            .flat_map(|f| f.metadata().files.clone())
            .map(|f| dataset_dir.join("data").join(f.path))
            .collect();
        let (bad_a, bad_a_path) =
            staged_envelope(&config, staged_row(&config, "a", "ra", "bad a")).await;
        let bad_a = chain_env(bad_a, "a", 3);
        let (_, other_a_path) =
            staged_envelope(&config, staged_row(&config, "a", "ra", "tampered a")).await;
        std::fs::copy(
            dataset_dir.join(&other_a_path),
            dataset_dir.join(&bad_a_path),
        )
        .unwrap();
        let (valid_b, _) = staged_envelope(&config, staged_row(&config, "b", "rb", "good b")).await;
        let valid_b = chain_env(valid_b, "b", 1);

        let saved_a: Vec<_> = published_a_files
            .iter()
            .map(|p| (p.clone(), std::fs::read(p).unwrap()))
            .collect();
        for (p, _) in &saved_a {
            std::fs::write(p, b"corrupt").unwrap();
        }
        let mut out2 = Outcome::default();
        let res2 = commit_one(
            &config,
            false,
            &lease,
            vec![bad_a.clone(), valid_b],
            &mut out2,
        )
        .await;
        for (p, bytes) in &saved_a {
            std::fs::write(p, bytes).unwrap();
        }
        res2.unwrap();
        assert!(out2.rejected.contains(&bad_a.envelope_id));
        assert_eq!(
            lease.head().await.unwrap().content.unwrap().sequence,
            before_head.content.unwrap().sequence + 1
        );
        let published = Dataset::open(&fyrr_storage::dataset_uri(&config))
            .await
            .unwrap();
        let mut scan_b = published.scan();
        scan_b.filter("root_id = 'rb'").unwrap();
        let rows_b = scan_b.try_into_batch().await.unwrap();
        assert_eq!(rows_b.num_rows(), 1);
        assert_eq!(
            crate::apply::strings(&rows_b, "searchable_text")
                .unwrap()
                .value(0),
            "good b"
        );

        // 3. First-pub API path (`verified_fragments: None`): transient
        // unreadability inside `apply::content` returns `StorageUnavailable`
        // for retry instead of routing to `unread`.
        #[derive(Debug)]
        struct FailingGets;
        #[derive(Debug)]
        struct FailingGetsStore(std::sync::Arc<dyn object_store::ObjectStore>);
        impl std::fmt::Display for FailingGetsStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "FailingGets({})", self.0)
            }
        }
        #[async_trait::async_trait]
        impl object_store::ObjectStore for FailingGetsStore {
            async fn put_opts(
                &self,
                location: &object_store::path::Path,
                payload: object_store::PutPayload,
                opts: object_store::PutOptions,
            ) -> object_store::Result<object_store::PutResult> {
                self.0.put_opts(location, payload, opts).await
            }
            async fn put_multipart_opts(
                &self,
                location: &object_store::path::Path,
                opts: object_store::PutMultipartOptions,
            ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
                self.0.put_multipart_opts(location, opts).await
            }
            async fn get_opts(
                &self,
                _location: &object_store::path::Path,
                _options: object_store::GetOptions,
            ) -> object_store::Result<object_store::GetResult> {
                Err(object_store::Error::Generic {
                    store: "test",
                    source: "transient unavailable".into(),
                })
            }
            fn delete_stream(
                &self,
                locations: futures::stream::BoxStream<
                    'static,
                    object_store::Result<object_store::path::Path>,
                >,
            ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
            {
                self.0.delete_stream(locations)
            }
            fn list(
                &self,
                prefix: Option<&object_store::path::Path>,
            ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
            {
                self.0.list(prefix)
            }
            async fn list_with_delimiter(
                &self,
                prefix: Option<&object_store::path::Path>,
            ) -> object_store::Result<object_store::ListResult> {
                self.0.list_with_delimiter(prefix).await
            }
            async fn copy_opts(
                &self,
                from: &object_store::path::Path,
                to: &object_store::path::Path,
                options: object_store::CopyOptions,
            ) -> object_store::Result<()> {
                self.0.copy_opts(from, to, options).await
            }
            async fn rename_opts(
                &self,
                from: &object_store::path::Path,
                to: &object_store::path::Path,
                options: object_store::RenameOptions,
            ) -> object_store::Result<()> {
                self.0.rename_opts(from, to, options).await
            }
        }
        impl lance::io::WrappingObjectStore for FailingGets {
            fn wrap(
                &self,
                _store_prefix: &str,
                original: std::sync::Arc<dyn object_store::ObjectStore>,
            ) -> std::sync::Arc<dyn object_store::ObjectStore> {
                std::sync::Arc::new(FailingGetsStore(original))
            }
            fn wrap_paginated(
                &self,
                _store_prefix: &str,
                original: std::sync::Arc<dyn object_store::list::PaginatedListStore>,
            ) -> Option<std::sync::Arc<dyn object_store::list::PaginatedListStore>> {
                Some(original)
            }
        }

        let api = fyrr_core::connector::API_SOURCE_ID;
        let (api_env, _) = staged_envelope(&config, staged_row(&config, api, "r1", "first")).await;
        let mut state = crate::apply::StepState::read(&config, &published, &[&api_env])
            .await
            .unwrap();
        let failing = published
            .with_object_store_wrappers([std::sync::Arc::new(FailingGets)
                as std::sync::Arc<dyn lance::io::WrappingObjectStore>]);
        let mut rej = Vec::new();
        let mut written = crate::apply::Written::default();
        let err = crate::apply::content(
            &config,
            &failing,
            &api_env,
            None,
            &mut state,
            1,
            &mut rej,
            &mut written,
        )
        .await;
        assert_eq!(
            err.err().map(WriterError::as_str),
            Some("storage_unavailable")
        );
        assert!(rej.is_empty(), "{rej:?}");

        // 4. Pinned scan refuses an object atomically replaced AFTER
        // `verify_deferred` — both within a single `[X, Y]` step and across
        // `[X1, X2]` conflict groups — even when the replacement is a valid
        // readable Lance file carrying identical keys and source_revision.
        let swap_atomic = |src: &std::path::Path, dst: &std::path::Path| {
            let tmp = dst.with_extension("swap");
            std::fs::copy(src, &tmp).unwrap();
            std::fs::rename(&tmp, dst).unwrap();
        };
        let head = lease.head().await.unwrap();
        let mut work = native::ContentWork::open(&config, &lease, &head, false)
            .await
            .unwrap();
        let (x_ok, _) = staged_envelope(&config, staged_row(&config, "g", "x", "x-ok")).await;
        let (y_ok, y_path) = staged_envelope(&config, staged_row(&config, "g", "y", "y-ok")).await;
        let (_, y_tampered) =
            staged_envelope(&config, staged_row(&config, "g", "y", "y-tampered")).await;
        let (x_ok, y_ok) = (chain_env(x_ok, "g", 1), chain_env(y_ok, "g", 2));
        let mut step_rej = Vec::new();
        let mut step_def = crate::apply::DeferredFiles::default();
        let mut pinned = BTreeMap::new();
        {
            let ds = work.dataset.as_ref().unwrap();
            let mut scratch = crate::apply::StagedScratch::default();
            for env in [&x_ok, &y_ok] {
                let v = crate::apply::verify_deferred(
                    &config,
                    ds,
                    env,
                    &mut scratch,
                    &mut step_rej,
                    &mut step_def,
                )
                .await
                .unwrap()
                .unwrap();
                pinned.insert(env.envelope_id.as_str(), v);
            }
        }
        // Replace Y after both X and Y were verified, before `apply_step` scans.
        swap_atomic(&dataset_dir.join(&y_tampered), &dataset_dir.join(&y_path));
        work.apply_step(&[&x_ok, &y_ok], &mut pinned, 9, &mut step_rej)
            .await
            .unwrap();
        assert!(pinned.is_empty());
        assert!(
            step_rej.contains(&y_ok.envelope_id),
            "replaced Y must be rejected by pinned scan: {step_rej:?}"
        );
        assert!(!step_rej.contains(&x_ok.envelope_id));
        let ds_after = work.dataset.as_ref().unwrap();
        let mut scan_y = ds_after.scan();
        scan_y.filter("root_id = 'y'").unwrap();
        assert_eq!(scan_y.try_into_batch().await.unwrap().num_rows(), 0);
        let mut scan_x = ds_after.scan();
        scan_x.filter("root_id = 'x'").unwrap();
        let rows_x = scan_x.try_into_batch().await.unwrap();
        assert_eq!(rows_x.num_rows(), 1);
        assert_eq!(
            crate::apply::strings(&rows_x, "searchable_text")
                .unwrap()
                .value(0),
            "x-ok"
        );

        // Multi-group swap: X1 and X2 share root `gx`; both are verified upfront,
        // Group 1 writes X1, then X2 is replaced before Group 2 scans X2.
        let (x1, _) = staged_envelope(&config, staged_row(&config, "g2", "gx", "v1")).await;
        let (x2, x2_path) = staged_envelope(&config, staged_row(&config, "g2", "gx", "v2")).await;
        let (_, x2_tampered) =
            staged_envelope(&config, staged_row(&config, "g2", "gx", "v2-tampered")).await;
        let (x1, x2) = (chain_env(x1, "g2", 1), chain_env(x2, "g2", 2));
        let mut rej2 = Vec::new();
        let mut def2 = crate::apply::DeferredFiles::default();
        let mut pinned2 = BTreeMap::new();
        {
            let ds = work.dataset.as_ref().unwrap();
            let mut scratch = crate::apply::StagedScratch::default();
            for env in [&x1, &x2] {
                let v = crate::apply::verify_deferred(
                    &config,
                    ds,
                    env,
                    &mut scratch,
                    &mut rej2,
                    &mut def2,
                )
                .await
                .unwrap()
                .unwrap();
                pinned2.insert(env.envelope_id.as_str(), v);
            }
        }
        work.apply_step(&[&x1], &mut pinned2, 9, &mut rej2)
            .await
            .unwrap();
        swap_atomic(&dataset_dir.join(&x2_tampered), &dataset_dir.join(&x2_path));
        work.apply_step(&[&x2], &mut pinned2, 9, &mut rej2)
            .await
            .unwrap();
        assert!(pinned2.is_empty());
        assert!(
            rej2.contains(&x2.envelope_id),
            "replaced X2 must be rejected after Group 1: {rej2:?}"
        );
        let mut scan_gx = work.dataset.as_ref().unwrap().scan();
        scan_gx.filter("root_id = 'gx'").unwrap();
        let rows_gx = scan_gx.try_into_batch().await.unwrap();
        assert_eq!(rows_gx.num_rows(), 1);
        assert_eq!(
            crate::apply::strings(&rows_gx, "searchable_text")
                .unwrap()
                .value(0),
            "v1"
        );

        // 5. Warm API commits reject tampered envelopes before grouping and
        // keep conflict keys across a refused conditional write.
        let mut api_config = config.clone();
        api_config.namespace.settings.write_api = Some(fyrr_core::config::WriteApiSettings {
            text_attribute: "text".into(),
            open: true,
        });
        let api_env_for = |mut env: PreparedEnvelope, seq: u64, cond: bool| {
            env.source_id = api.into();
            env.sequence = seq;
            if cond && let EnvelopePayload::Content(p) = &mut env.payload {
                p.documents[0].expected_prior_revision = Some("rev-0".into());
            }
            env.envelope_id = fyrr_core::envelope::leased_envelope_id(
                &env.namespace,
                api,
                env.kind,
                seq,
                env.rejection_generation,
                env.cursor.start.as_deref(),
                env.lease_generation,
            );
            env
        };
        let (ax, _) = staged_envelope(&api_config, staged_row(&api_config, api, "ax", "x")).await;
        let (ay_bad, ay_bad_path) =
            staged_envelope(&api_config, staged_row(&api_config, api, "ay", "y")).await;
        let (az, _) = staged_envelope(&api_config, staged_row(&api_config, api, "az", "z")).await;
        std::fs::remove_file(dataset_dir.join(&ay_bad_path)).unwrap();
        let (ax, ay_bad, az) = (
            api_env_for(ax, 1, false),
            api_env_for(ay_bad, 2, true),
            api_env_for(az, 3, false),
        );
        let mut work_a = native::ContentWork::open(&api_config, &lease, &head, false)
            .await
            .unwrap();
        let before_a = work_a.lineage.transactions.len();
        let (mut rej_a, mut def_a) = (Vec::new(), crate::apply::DeferredFiles::default());
        work_a
            .apply_groups(&[], &[&ax, &ay_bad, &az], 10, &mut rej_a, Some(&mut def_a))
            .await
            .unwrap();
        assert_eq!(rej_a, vec![ay_bad.envelope_id.clone()]);
        assert_eq!(work_a.lineage.transactions.len() - before_a, 1);

        let (bx1, _) = staged_envelope(&api_config, staged_row(&api_config, api, "bx", "1")).await;
        let (by, _) = staged_envelope(&api_config, staged_row(&api_config, api, "by", "y")).await;
        let (bz, _) = staged_envelope(&api_config, staged_row(&api_config, api, "bz", "z")).await;
        let (bx2, _) = staged_envelope(&api_config, staged_row(&api_config, api, "bx", "2")).await;
        let (mut bx1, by, bz, mut bx2) = (
            api_env_for(bx1, 4, false),
            api_env_for(by, 5, true),
            api_env_for(bz, 6, false),
            api_env_for(bx2, 7, false),
        );
        if let EnvelopePayload::Content(p) = &mut bx1.payload {
            p.documents[0].revision_order = Some(1);
        }
        if let EnvelopePayload::Content(p) = &mut bx2.payload {
            p.documents[0].intent = DocumentIntent::Delete;
            p.documents[0].records = 0;
            p.documents[0].source_revision = Some("rev-2".into());
            p.documents[0].revision_order = Some(2);
            p.fragments.clear();
        }
        let mut work_b = native::ContentWork::open(&api_config, &lease, &head, false)
            .await
            .unwrap();
        let before_b = work_b.lineage.transactions.len();
        let (mut rej_b, mut def_b) = (Vec::new(), crate::apply::DeferredFiles::default());
        work_b
            .apply_groups(
                &[],
                &[&bx1, &by, &bz, &bx2],
                11,
                &mut rej_b,
                Some(&mut def_b),
            )
            .await
            .unwrap();
        // A failed prior revision refuses only by. The first Update contains
        // bx1 and bz together. The repeated root keeps bx2 in the next Update.
        assert_eq!(rej_b, vec![by.envelope_id.clone()]);
        let updates = &work_b.lineage.transactions[before_b..];
        assert_eq!(updates.len(), 2);
        let last = work_b.dataset.as_ref().unwrap();
        let first = last.checkout_version(updates[0].version).await.unwrap();
        let live = format!("source_id = '{api}' AND root_id IN ('bx', 'bz')");
        assert_eq!(first.count_rows(Some(live.clone())).await.unwrap(), 2);
        assert_eq!(last.count_rows(Some(live)).await.unwrap(), 1);

        // 6. In-place overwrite on LocalFileSystem keeping identical inode,
        // byte length, and mtime (identical local ETag) is STILL refused as
        // `ChangedRowsInvalid` (never `StorageUnavailable`, even for an API
        // write) because `PinnedReadsStore` verifies bytes against the
        // unlinked digest copy.
        let (ip_env, ip_path) = staged_envelope(
            &api_config,
            staged_row(&api_config, api, "ip", "same-len-1"),
        )
        .await;
        let (_, ip_repl_path) = staged_envelope(
            &api_config,
            staged_row(&api_config, api, "ip", "same-len-2"),
        )
        .await;
        let ip_env = api_env_for(ip_env, 8, false);
        let ip_disk = dataset_dir.join(&ip_path);
        let orig_bytes = std::fs::read(&ip_disk).unwrap();
        let repl_bytes = std::fs::read(dataset_dir.join(&ip_repl_path)).unwrap();
        assert_eq!(orig_bytes.len(), repl_bytes.len());
        let mut work_ip = native::ContentWork::open(&api_config, &lease, &head, false)
            .await
            .unwrap();
        let (mut rej_ip, mut def_ip) = (Vec::new(), crate::apply::DeferredFiles::default());
        let mut pinned_ip = BTreeMap::new();
        {
            let ds = work_ip.dataset.as_ref().unwrap();
            let mut scratch = crate::apply::StagedScratch::default();
            let v = crate::apply::verify_deferred(
                &api_config,
                ds,
                &ip_env,
                &mut scratch,
                &mut rej_ip,
                &mut def_ip,
            )
            .await
            .unwrap()
            .unwrap();
            pinned_ip.insert(ip_env.envelope_id.as_str(), v);
        }
        {
            use std::io::Write;
            use std::os::unix::fs::MetadataExt;
            let meta_before = std::fs::metadata(&ip_disk).unwrap();
            let orig_ino = meta_before.ino();
            let orig_mtime = meta_before.modified().unwrap();
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .open(&ip_disk)
                .unwrap();
            f.write_all(&repl_bytes).unwrap();
            f.set_modified(orig_mtime).unwrap();
            drop(f);
            let meta_after = std::fs::metadata(&ip_disk).unwrap();
            assert_eq!(meta_after.ino(), orig_ino);
            assert_eq!(meta_after.len(), orig_bytes.len() as u64);
            assert_eq!(meta_after.modified().unwrap(), orig_mtime);
        }
        work_ip
            .apply_step(&[&ip_env], &mut pinned_ip, 12, &mut rej_ip)
            .await
            .unwrap();
        assert_eq!(rej_ip, vec![ip_env.envelope_id.clone()]);
        let mut scan_ip = work_ip.dataset.as_ref().unwrap().scan();
        scan_ip.filter("root_id = 'ip'").unwrap();
        assert_eq!(scan_ip.try_into_batch().await.unwrap().num_rows(), 0);

        // 7. Reusing the exact same staged file path for a second verified
        // version on the same `Dataset`/`Session` cannot serve stale
        // `FileMetadataCache` entries from the first version.
        let (mut r1_env, r1_path) =
            staged_envelope(&config, staged_row(&config, "reuse", "rr", "alpha-1")).await;
        let (mut r2_env, r2_path) =
            staged_envelope(&config, staged_row(&config, "reuse", "rr", "beta-2")).await;
        let shared_name = "reused-staged.lance";
        let shared_rel = format!("data/{shared_name}");
        let shared_disk = dataset_dir.join(&shared_rel);
        let rewrite_env = |env: &mut PreparedEnvelope| {
            if let EnvelopePayload::Content(p) = &mut env.payload {
                p.fragments[0].files[0].path = shared_rel.clone();
                p.fragments[0].lance_fragment["files"][0]["path"] =
                    serde_json::Value::String(shared_name.into());
            }
        };
        rewrite_env(&mut r1_env);
        rewrite_env(&mut r2_env);
        let shared_ds = fyrr_storage::pinned(&config, &head).await.unwrap();
        std::fs::copy(dataset_dir.join(&r1_path), &shared_disk).unwrap();
        let batch1 = crate::apply::verified_staged(&config, &shared_ds, &r1_env, false)
            .await
            .unwrap();
        assert_eq!(
            crate::apply::strings(&batch1, "searchable_text")
                .unwrap()
                .value(0),
            "alpha-1"
        );
        // Replace the same path with v2 and scan on the SAME Dataset/Session.
        swap_atomic(&dataset_dir.join(&r2_path), &shared_disk);
        let batch2 = crate::apply::verified_staged(&config, &shared_ds, &r2_env, false)
            .await
            .unwrap();
        assert_eq!(
            crate::apply::strings(&batch2, "searchable_text")
                .unwrap()
                .value(0),
            "beta-2"
        );

        // 8. Local scratch failure (e.g. unwritable scratch fd / ENOSPC) on a
        // valid connector envelope aborts with retryable `StorageUnavailable`
        // instead of rejecting the connector envelope with `ChangedRowsInvalid`.
        let (sc_env, _) = staged_envelope(&config, staged_row(&config, "sc", "sr", "valid")).await;
        let sc_env = chain_env(sc_env, "sc", 1);
        let ro_null = std::fs::File::open("/dev/null").unwrap();
        let mut bad_scratch = crate::apply::StagedScratch::from_file(ro_null);
        let (mut sc_rej, mut sc_def) = (Vec::new(), crate::apply::DeferredFiles::default());
        let sc_err = crate::apply::verify_deferred(
            &config,
            &shared_ds,
            &sc_env,
            &mut bad_scratch,
            &mut sc_rej,
            &mut sc_def,
        )
        .await
        .unwrap_err();
        // The log names the scratch space; the code is `storage_unavailable`.
        assert_eq!(sc_err, crate::scratch::UNAVAILABLE);
        assert_eq!(sc_err.as_str(), "storage_unavailable");
        assert!(sc_rej.is_empty(), "{sc_rej:?}");
        assert!(sc_def.refused.is_empty(), "{:?}", sc_def.refused);
        assert!(
            !root
                .join("namespaces/staged-conn/rejections")
                .join(format!("{}.json", sc_env.envelope_id))
                .exists()
        );

        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A first publication of connectors whose staged rows storage fails to give
    /// rejects none of its envelopes: the commit fails, and is tried again.
    #[tokio::test]
    async fn a_staged_read_that_fails_in_a_first_publication_rejects_nothing() {
        let (config, root) = crate::lease::tests::local_config("staged-read");
        let head = crate::lease::tests::put_head(&config).await;
        assert!(head.content.is_none() && config.namespace.settings.write_api.is_none());
        stored_table(&config).await;
        let (envelope, path) =
            staged_envelope(&config, staged_row(&config, "docs", "d", "text")).await;
        let paths = [path];
        let uri = fyrr_storage::dataset_uri(&config);
        let dataset = Dataset::open(&uri).await.unwrap();
        // Storage refuses the staged file's read for now.
        use std::os::unix::fs::PermissionsExt;
        let file = root
            .join("namespaces/staged-read/dataset.lance")
            .join(&paths[0]);
        let mode = |mode| std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode));
        mode(0o000).unwrap();
        if std::fs::File::open(&file).is_ok() {
            // Root reads it anyway: nothing to refuse.
            mode(0o644).unwrap();
            return;
        }
        let envelopes = [envelope];
        let mut rejected = Vec::new();
        let written = crate::apply::Written::default();
        let verified = verify_content(
            &config,
            &dataset,
            &head,
            &envelopes,
            &mut rejected,
            1,
            &written,
        )
        .await;
        mode(0o644).unwrap();
        assert_eq!(
            verified.err().map(WriterError::as_str),
            Some("storage_unavailable")
        );
        assert!(rejected.is_empty(), "{rejected:?}");
        assert!(!root.join("namespaces/staged-read/rejections").exists());
        // Read again, the rows are those staged.
        let staged = crate::apply::verified_staged(&config, &dataset, &envelopes[0], true);
        assert_eq!(staged.await.map(|rows| rows.num_rows()).ok(), Some(1));
        std::fs::remove_dir_all(root).unwrap();
    }

    /// An identity is not built past its last generation.
    #[tokio::test]
    async fn an_identity_at_its_last_generation_is_not_built_again() {
        let (config, root) = crate::lease::tests::created("identity-limit").await;
        let (store, namespace) = namespace_store(&config).unwrap();
        let mut head = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        let policy = rewritable_policy(&config, store.as_ref(), &namespace, &head)
            .await
            .unwrap();
        // A members read changes the inputs: the identity is built again.
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/members.json");
        let members: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        head.identity.generation = u64::MAX;
        let next = next_identity(
            &config,
            store.as_ref(),
            &namespace,
            &head,
            &policy,
            std::slice::from_ref(&members),
            1,
        )
        .await;
        assert_eq!(next.err(), Some(WriterError::IdentityGenerationOverflow));
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A policy-only commit on an already-published namespace (no envelopes, no
    /// new fragments) skips `verify_content` and `build_indexes` while still
    /// publishing the updated policy in a new manifest.
    #[tokio::test]
    async fn policy_only_commit_on_published_namespace_skips_verify_and_indexes() {
        let (_, root) = crate::lease::tests::local_config("policy-only");
        let mut config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='policy-only'\n\
             [storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [identity]\nhashing_key={{env='PATH'}}\n\
             [[sources]]\nid='docs'\ntype='test'\npermissions='fixed'\nreaders=['grp:a']\n",
            root.display()
        ))
        .unwrap()
        .config;
        crate::commit::create(&config).await.unwrap();
        let row = staged_row(&config, "docs", "d", "text");
        let (envelope, _) = staged_envelope(&config, row).await;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let v1 = commit_one(
            &config,
            false,
            &lease,
            vec![envelope],
            &mut Outcome::default(),
        )
        .await
        .unwrap();
        let head_v1 = lease.head().await.unwrap();
        let pointer = head_v1.content.as_ref().unwrap();
        let (store, ns) = namespace_store(&config).unwrap();
        let manifest_path = Path::from(format!("{ns}/{}", pointer.manifest));
        let previous: ContentManifest = fyrr_storage::read_contract(store.as_ref(), &manifest_path)
            .await
            .unwrap();
        assert!(!needs_index_build(false, Some(&previous), &config));
        assert!(needs_index_build(true, Some(&previous), &config));
        assert!(needs_index_build(false, None, &config));
        let mut drifted = previous.clone();
        drifted.settings.namespace.fts_positions = !drifted.settings.namespace.fts_positions;
        assert!(needs_index_build(false, Some(&drifted), &config));

        config.sources[0].readers = vec!["grp:b".into()];
        let v2 = commit_one(&config, false, &lease, Vec::new(), &mut Outcome::default())
            .await
            .unwrap();
        assert_eq!(v2, v1);
        let head_v2 = lease.head().await.unwrap();
        assert_eq!(head_v2.policy.generation, head_v1.policy.generation + 1);
        assert_eq!(
            head_v2.content.as_ref().unwrap().sequence,
            pointer.sequence + 1
        );
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod fences_tests {
    use super::*;

    /// An identity build is remembered with the configuration it read and
    /// the secrets that shape it: a reader grant taken from the configuration,
    /// a changed source or a changed key builds again.
    #[test]
    fn an_unchanged_identity_is_remembered_with_its_configuration() {
        use fyrr_core::config::SecretRef;
        let (config, _) = crate::lease::tests::local_config("unchanged-key");
        let path = crate::repo().join("fixtures/contracts/serving-head/head.json");
        let head: ServingHead = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let env = |name: &str| Some(format!("value-of-{name}"));
        let mut granted = config.clone();
        granted.identity.stdio_user = Some("me".into());
        granted.identity.stdio_readers = vec!["usr:me".into()];
        granted.identity.hashing_key = Some(SecretRef {
            env: "HASHING".into(),
        });
        granted.identity.encryption_key = Some(SecretRef {
            env: "ENCRYPTION".into(),
        });
        let key = unchanged_key(&granted, &head, &env).unwrap();
        assert_eq!(key, unchanged_key(&granted, &head, &env).unwrap());
        let mut revoked = granted.clone();
        revoked.identity.stdio_readers.clear();
        assert_ne!(key, unchanged_key(&revoked, &head, &env).unwrap());
        // Only the sources differ.
        let mut sourced = granted.clone();
        sourced.sources = fyrr_core::config::parse(
            "[namespace]\nname='unchanged-key'\n[storage]\nuri='s3://bucket/unchanged'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [[sources]]\nid='docs'\ntype='test'\npermissions='sync'\nreaders=['grp:eng']\n",
        )
        .unwrap()
        .config
        .sources;
        assert!(!sourced.sources.is_empty());
        assert_ne!(key, unchanged_key(&sourced, &head, &env).unwrap());
        // The same variables, other values.
        for rotated in ["HASHING", "ENCRYPTION"] {
            let other = |name: &str| {
                Some(if name == rotated {
                    "rotated".to_owned()
                } else {
                    format!("value-of-{name}")
                })
            };
            assert_ne!(
                key,
                unchanged_key(&granted, &head, &other).unwrap(),
                "{rotated}"
            );
        }
        // The values are digested, never kept.
        assert!(!format!("{key:?}").contains("value-of-"));
    }

    /// Only a members snapshot or container grants change the inputs of the
    /// identity; a build is skipped for any other envelope.
    #[test]
    fn only_members_and_container_grants_change_the_identity_inputs() {
        let mut grants = envelope("permissions");
        let EnvelopePayload::Permissions(payload) = &mut grants.payload else {
            panic!("a permissions envelope");
        };
        let granted = !payload.container_grants.is_empty();
        let mut bare = grants.clone();
        if let EnvelopePayload::Permissions(payload) = &mut bare.payload {
            payload.container_grants.clear();
        }
        assert!(keeps_inputs(&[]));
        assert!(keeps_inputs(&[
            envelope("content"),
            envelope("reconcile"),
            bare.clone()
        ]));
        assert!(!keeps_inputs(&[envelope("content"), envelope("members")]));
        assert!(granted, "the fixture has container grants");
        assert!(!keeps_inputs(&[bare, grants]));
    }

    fn envelope(kind: &str) -> PreparedEnvelope {
        let path = crate::repo().join(format!("fixtures/contracts/prepared-envelope/{kind}.json"));
        let mut envelope: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        envelope.source_id = "source".into();
        envelope
    }

    #[test]
    fn acceptance_fences_preserve_kind_and_generation_boundaries() {
        for (kind, generation, expected) in [
            ("content", 0, None),
            ("permissions", 3, Some("authorization_rewind_required")),
            ("permissions", 4, None),
            ("members", 3, Some("authorization_rewind_required")),
            ("reconcile", 0, None),
        ] {
            let mut envelope = envelope(kind);
            envelope.rejection_generation = generation;
            let rejected = |source| {
                let id = fyrr_core::envelope::leased_envelope_id;
                [id("acme", source, envelope.kind, 1, 3, None, 0)]
            };
            let fences = RejectionFences::new(&rejected("source"));
            assert_eq!(fences.refusal(&envelope), expected, "{kind}/{generation}");
            let unrelated = RejectionFences::new(&rejected("other"));
            assert_eq!(unrelated.refusal(&envelope), None);
        }
    }
}
