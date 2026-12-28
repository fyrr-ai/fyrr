//! The indexes a first publication builds, and the parameters of each.

use crate::commit::{INDEXES, native_step, record_transaction, stage};
use crate::lease::LeaseGuard;
use crate::{Result, WriterError};
use fyrr_core::attributes::{AttributeIndexes, AttributeType, FilterIndex, stale_analyzers};
use fyrr_core::config::Config;
use fyrr_core::publication::{CommitLineage, ContentManifest};
use lance::Dataset;
use lance::dataset::{NewColumnTransform, transaction::Operation};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance_index::scalar::inverted::DocumentGranularity;
use lance_index::vector::{bq::RQBuildParams, ivf::builder::IvfBuildParams};
use lance_index::{IndexType, scalar::ScalarIndexParams};
use std::collections::BTreeSet;
use std::sync::Arc;

/// Vectors per partition that k-means trains on, in the first build and in the maintenance step
/// that trains a larger model (`vector_index_params`). At 4,096 partitions, Lance's 256 trained
/// for 229-277 s and 128 for 132-287 s of a 300 s step on a loaded host; 64 trains on
/// 262,144 vectors.
pub(crate) const VECTOR_SAMPLE_RATE: usize = 64;

pub(crate) fn vector_index_params(
    rows: usize,
    rq_bits: u8,
    partition_rows: u32,
    metric: fyrr_core::config::DenseMetric,
) -> VectorIndexParams {
    VectorIndexParams::with_ivf_rq_params(
        fyrr_reader::embedding::distance_type(metric),
        IvfBuildParams {
            // At most Lance's ceiling of 4,096, the most a maintenance step trains: a first
            // build of more rows than that many partitions hold has larger partitions.
            num_partitions: Some(rows.div_ceil(partition_rows as usize).clamp(
                1,
                lance_index::vector::ivf::builder::recommended_num_partitions(usize::MAX, 1),
            )),
            target_partition_size: Some(partition_rows as usize),
            sample_rate: VECTOR_SAMPLE_RATE,
            ..Default::default()
        },
        RQBuildParams::new(rq_bits),
    )
}

#[allow(clippy::print_stderr)]
pub(super) async fn build_indexes(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    lineage: &mut CommitLineage,
    (verified, envelopes): (
        &crate::apply::Verified,
        &[fyrr_core::envelope::PreparedEnvelope],
    ),
    previous_manifest: Option<&ContentManifest>,
    stage_timings: bool,
) -> Result<()> {
    let first = previous_manifest.is_none();
    if !first {
        let start = std::time::Instant::now();
        crate::maintenance::append_indexes(config, lease, dataset, lineage).await?;
        stage(stage_timings, "index_append", start);
    }
    let fts_changed = previous_manifest.is_none_or(|m| {
        let (built, wanted) = (&m.settings.namespace, &config.namespace.settings);
        built.analyzer != wanted.analyzer || built.fts_positions != wanted.fts_positions
    });
    let start = std::time::Instant::now();
    let count = if first && !config.embedding.omitted {
        dataset.count_rows(None).await?
    } else {
        0
    };
    if first {
        // Boxed: the build's future is already at the compiler's depth limit.
        Box::pin(add_attribute_columns(config, lease, dataset, lineage, None)).await?;
        stage(stage_timings, "attribute_columns", start);
    }
    let vector = vector_index_params(
        count,
        config.namespace.settings.dense_rq_bits,
        config.namespace.settings.dense_partition_rows,
        config.namespace.settings.dense_metric,
    );
    let scalar = ScalarIndexParams::default();
    let fts = fts_params(config)?;
    let mut text = None;
    let before = dataset.version().version;
    let mut built = Vec::new();
    let mut expected = std::collections::BTreeMap::new();
    // A first publication can contain only API delete markers. With no
    // live records the API lookup guarantees hold vacuously.
    let api = fyrr_core::connector::API_SOURCE_ID;
    let root_only = verified.documents.as_ref().is_none_or(|layout| {
        layout.one_record_per_document
            && layout.uri_is_root
            && layout.single_source.as_deref() == Some(api)
    }) && envelopes.iter().all(|e| e.source_id == api)
        && previous_manifest.is_none_or(|m| !m.has_connector_sources());
    for &(column, name, kind) in INDEXES {
        if column == "vector" && config.embedding.omitted {
            continue;
        }
        if name == "fts_idx" {
            if fts_changed {
                text = Some((column, name, kind));
            }
            continue;
        }
        // Append already extended every existing index. Build an omitted
        // scalar index as soon as its proof no longer holds.
        let locator = matches!(column, "record_id" | "source_uri");
        if previous_manifest.is_some_and(|m| {
            let omitted = locator
                || m.stats
                    .empty_metadata
                    .as_ref()
                    .is_some_and(|p| p.proves_empty(column));
            !omitted || m.indexes.iter().any(|i| i.name == name)
        }) || verified
            .empty_metadata
            .as_ref()
            .is_some_and(|proof| proof.proves_empty(column))
            || (root_only && locator)
        {
            continue;
        }
        let params: &dyn lance_index::IndexParams = match name {
            "vector_idx" => &vector,
            _ => &scalar,
        };
        let start = std::time::Instant::now();
        let index = native_step(
            lease,
            dataset
                .create_index_builder(&[column], kind, params)
                .name(name.into())
                .replace(false)
                .execute_uncommitted(),
            WriterError::IndexBuildFailed,
        )
        .await
        .inspect_err(|_error| {
            if stage_timings {
                eprintln!("writer_stage stage={name} status=failed");
            }
        })?;
        if index.dataset_version != before
            || index.uuid.is_nil()
            || index.name != name
            || expected.values().any(|id| *id == index.uuid)
            || expected.insert(name, index.uuid).is_some()
        {
            return Err(WriterError::IndexBuildFailed);
        }
        built.push(index);
        stage(stage_timings, name, start);
    }
    // Commit the new indexes together against the same fragments.
    if !built.is_empty() {
        let start = std::time::Instant::now();
        let operation = Operation::CreateIndex {
            new_indices: built,
            removed_indices: Vec::new(),
        };
        super::lance_steps::commit_operation(
            config,
            dataset,
            lease,
            lineage,
            operation,
            WriterError::IndexBuildFailed,
        )
        .await?;
        if before.checked_add(1) != Some(dataset.version().version) {
            return Err(WriterError::ForeignLineage);
        }
        let committed = dataset.load_indices().await?;
        for index in committed.iter() {
            if !first && !expected.contains_key(index.name.as_str()) {
                continue;
            }
            if expected.remove(index.name.as_str()) != Some(index.uuid)
                || index.fragment_bitmap.as_ref() != Some(dataset.fragment_bitmap().as_ref())
            {
                return Err(WriterError::IndexBuildFailed);
            }
        }
        if !expected.is_empty() {
            return Err(WriterError::IndexBuildFailed);
        }
        stage(stage_timings, "index_commit", start);
    }
    // Keep the text rebuild independent, as on analyzer changes. Committing
    // it last also avoids reopening the local manifest on the next write.
    if let Some((column, name, kind)) = text {
        let start = std::time::Instant::now();
        let before = dataset.version().version;
        native_step(
            lease,
            dataset.create_index(&[column], kind, Some(name.into()), &fts, true),
            WriterError::IndexBuildFailed,
        )
        .await
        .inspect_err(|_error| {
            if stage_timings {
                eprintln!("writer_stage stage={name} status=failed");
            }
        })?;
        record_transaction(dataset, lineage, before).await?;
        stage(stage_timings, name, start);
    }
    let start = std::time::Instant::now();
    // Boxed for the same reason.
    Box::pin(build_vector_indexes(config, lease, dataset, lineage)).await?;
    if first {
        // Boxed for the same reason.
        Box::pin(build_attribute_indexes(
            config,
            lease,
            dataset,
            lineage,
            &AttributeIndexes::new(),
        ))
        .await?;
    }
    stage(stage_timings, "attribute_indexes", start);
    Ok(())
}

/// Builds the vector index of each named vector attribute that has none and
/// whose column holds a vector. An attribute that no row has a vector for yet
/// has no index, and a search of it scans: the next commit that brings one
/// builds it, and `optimize_indices` indexes every later row.
async fn build_vector_indexes(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    lineage: &mut CommitLineage,
) -> Result<()> {
    if config.namespace.settings.vectors.is_empty() {
        return Ok(());
    }
    let present: BTreeSet<_> = dataset
        .load_indices()
        .await?
        .iter()
        .map(|index| index.name.clone())
        .collect();
    for name in config.namespace.settings.vectors.keys() {
        let index = fyrr_core::attributes::vector_index_name(name);
        if present.contains(&index) {
            continue;
        }
        let rows = dataset
            // Backticks make the name a column whatever it spells (`null`, `order`).
            .count_rows(Some(format!("`{name}` IS NOT NULL")))
            .await?;
        if rows == 0 {
            continue;
        }
        // shortcut: a multi-vector attribute sizes its partitions by the rows
        // that hold vectors, not by the vectors, so it has fewer partitions than
        // its vectors would fill (Lance caps them by the vectors it counts);
        // size them by the vectors if a search of such a column proves slow.
        let params = vector_index_params(
            rows,
            config.namespace.settings.dense_rq_bits,
            config.namespace.settings.dense_partition_rows,
            config.namespace.settings.dense_metric,
        );
        let before = dataset.version().version;
        native_step(
            lease,
            dataset.create_index(
                &[name.as_str()],
                IndexType::Vector,
                Some(index),
                &params,
                true,
            ),
            WriterError::IndexBuildFailed,
        )
        .await?;
        record_transaction(dataset, lineage, before).await?;
    }
    Ok(())
}

/// The same decision schedules maintenance and selects the builds under
/// the lease. A change of kind or analyzer keeps the old index name.
pub(crate) fn needed_attribute_indexes<'a>(
    config: &'a Config,
    built: &'a AttributeIndexes,
    present: impl Fn(&str) -> bool + 'a,
) -> impl Iterator<Item = (String, String, IndexType)> + 'a {
    let settings = &config.namespace.settings;
    let wanted = &settings.attribute_indexes;
    let stale: BTreeSet<_> = stale_analyzers(wanted, built).collect();
    fyrr_reader::search::attribute_indexes(&settings.attributes, wanted).filter(
        move |(column, name, kind)| {
            !present(name)
                || match kind {
                    IndexType::Inverted => stale.contains(column.as_str()),
                    IndexType::BTree | IndexType::Bitmap => {
                        settings.attributes[column] == AttributeType::String
                            && FilterIndex::of(wanted, column).string_kind()
                                != FilterIndex::of(built, column).string_kind()
                    }
                    _ => false,
                }
        },
    )
}

/// Build missing and changed indexes on the private version. A reader
/// serves the previous publication until the replacement publishes.
pub(crate) async fn build_attribute_indexes(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    lineage: &mut CommitLineage,
    built: &AttributeIndexes,
) -> Result<()> {
    let present: BTreeSet<_> = dataset
        .load_indices()
        .await?
        .iter()
        .map(|index| index.name.clone())
        .collect();
    let scalar = ScalarIndexParams::default();
    for (column, name, kind) in
        needed_attribute_indexes(config, built, |name| present.contains(name))
    {
        let mut fts;
        let params: &dyn lance_index::IndexParams = if kind == IndexType::Inverted {
            // Without an analyzer of its own the index takes the namespace's
            // settings, but not its positions: a phrase reads `searchable_text` only.
            fts = match config
                .namespace
                .settings
                .attribute_indexes
                .get(&column)
                .and_then(|options| options.analyzer.as_ref())
            {
                Some(analyzer) => with_workers(config, fyrr_reader::analyzer_params(analyzer)?),
                None => fts_params(config)?.with_position(false),
            };
            // A string array has one document per element: a match never spans two.
            if matches!(
                config.namespace.settings.attributes.get(&column),
                Some(AttributeType::Array(_))
            ) {
                fts = fts.document_granularity(DocumentGranularity::ListElement);
            }
            &fts
        } else {
            &scalar
        };
        let before = dataset.version().version;
        native_step(
            lease,
            dataset.create_index(&[column.as_str()], kind, Some(name), params, true),
            WriterError::IndexBuildFailed,
        )
        .await?;
        record_transaction(dataset, lineage, before).await?;
    }
    Ok(())
}

/// Adds a nullable column for each declared attribute. Lance records it in the
/// table's metadata: no data file is written, and rows read as null until a
/// value is written.
pub(crate) async fn add_attribute_columns(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    lineage: &mut CommitLineage,
    restore_from: Option<&Dataset>,
) -> Result<()> {
    // A namespace written through the API created them with its table.
    let mut fields: Vec<_> = config
        .namespace
        .settings
        .attributes
        .iter()
        .filter(|(name, _)| dataset.schema().field(name).is_none())
        .map(|(name, kind)| arrow_schema::Field::new(name, kind.arrow_type(), true))
        .collect();
    if fields.is_empty() {
        return Ok(());
    }
    // Pending API fragments use the served table's field positions. Restore
    // missing attributes in that order even when they were added separately.
    if let Some(served) = restore_from {
        fields.sort_by_cached_key(|field| {
            served
                .schema()
                .fields
                .iter()
                .position(|f| f.name == *field.name())
                .unwrap_or(usize::MAX)
        });
    }
    let before = dataset.version().version;
    native_step(
        lease,
        dataset.add_columns(
            NewColumnTransform::AllNulls(Arc::new(arrow_schema::Schema::new(fields))),
            None,
            None,
        ),
        WriterError::IndexBuildFailed,
    )
    .await?;
    record_transaction(dataset, lineage, before).await
}

/// Parameters of the full-text index. They leave the partition size to Lance,
/// which uses one size for builds and index merges.
fn fts_params(config: &Config) -> Result<lance_index::scalar::InvertedIndexParams> {
    Ok(with_workers(
        config,
        fyrr_reader::fts_params(&config.namespace)?,
    ))
}

fn with_workers(
    config: &Config,
    fts: lance_index::scalar::InvertedIndexParams,
) -> lance_index::scalar::InvertedIndexParams {
    match config.writer.threads {
        Some(threads) => fts.num_workers(crate::threads::pools(threads).fts_workers),
        None => fts,
    }
}
