//! Verification of a publication's native indexes: kinds, columns and coverage.
use super::*;

/// Index opens kept in flight at once. Each is a few small reads (footers and
/// lookup tables), and Lance bounds its own I/O below them.
pub(super) const INDEX_OPEN_CONCURRENCY: usize = 16;

/// The built-in indexes in verification order, with the connector URI locator.
pub(super) const INDEX_KINDS: [(&str, &str, IndexType); 8] = [
    ("readers", "readers_idx", IndexType::LabelList),
    ("searchable_text", Layout::FTS_INDEX, IndexType::Inverted),
    ("source_uri", "source_uri_idx", IndexType::BTree),
    ("source_type", "source_type_idx", IndexType::Bitmap),
    ("project", "project_idx", IndexType::Bitmap),
    ("author", "author_idx", IndexType::Bitmap),
    ("updated_at", "updated_at_idx", IndexType::BTree),
    ("attributes", "attributes_idx", IndexType::LabelList),
];

/// The indexes the attributes have where `options` say so, as column, name and
/// kind: the scalar index of the attribute's type (a bitmap for `bool`, a label
/// list for an array, a B-tree for every other type but `bytes`, which has
/// none) unless the attribute opts out, and the text indexes it asks for.
pub fn attribute_indexes(
    attributes: &AttributeSchema,
    options: &AttributeIndexes,
) -> impl Iterator<Item = (String, String, IndexType)> {
    possible_indexes(attributes)
        .filter(|(name, _, option, _)| {
            options.get(*name).map_or_else(
                || AttributeIndex::default().has(*option),
                |o| o.has(*option),
            )
        })
        .map(|(name, kind, option, index)| {
            let index_type = match option {
                IndexOption::FullText => IndexType::Inverted,
                IndexOption::Ngram => IndexType::NGram,
                IndexOption::Scalar => match kind.index_kind() {
                    Some("bitmap") => IndexType::Bitmap,
                    Some("label_list") => IndexType::LabelList,
                    _ => IndexType::BTree,
                },
            };
            (name.to_owned(), index, index_type)
        })
}

/// The indexes a namespace carries, as column, name and kind, in the order
/// they are verified: the built-in ones, then those of the attributes.
pub(crate) fn expected_indexes(
    root_locator: bool,
    attributes: &AttributeSchema,
    options: &AttributeIndexes,
) -> Vec<(String, String, IndexType)> {
    INDEX_KINDS
        .iter()
        .map(|&(column, name, kind)| {
            if root_locator && column == "source_uri" {
                ("root_id".to_owned(), "root_id_idx".to_owned(), kind)
            } else {
                (column.to_owned(), name.to_owned(), kind)
            }
        })
        .chain(attribute_indexes(attributes, options))
        .collect()
}

/// Verify native index kinds and coverage without opening a query embedding cache.
pub async fn verify_indices(
    dataset: &Dataset,
    manifest: &ContentManifest,
    config: &Config,
) -> Result<Arc<Vec<lance_table::format::IndexMetadata>>, IndexVerificationError> {
    let indexes = dataset
        .load_indices()
        .await
        .map_err(|_| IndexVerificationError::StorageUnavailable)?;
    let (built, configured) = (&manifest.settings.namespace, &config.namespace.settings);
    let fts_compatible =
        built.analyzer == configured.analyzer && built.fts_positions == configured.fts_positions;
    let fragments: Vec<u32> = dataset
        .manifest()
        .fragments
        .iter()
        .map(|f| coverage_fragment(f.id))
        .collect();
    if !attribute_columns_match(
        dataset.schema(),
        &manifest.settings.namespace.attributes,
        &indexes,
    ) || !vector_columns_match(
        dataset.schema(),
        &manifest.settings.namespace.vectors,
        manifest.settings.namespace.dense_element,
        &indexes,
    ) {
        return Err(IndexVerificationError::IncompatibleIndex);
    }
    // Older API publications still declare the URI index. Keep checking
    // its coverage there, and require the root index in its place on new ones.
    let root_locator =
        built.write_api.is_some() && !manifest.indexes.iter().any(|i| i.name == "source_uri_idx");
    verify_loaded_indices(
        &indexes,
        &fragments,
        fts_compatible,
        &expected_indexes(
            root_locator,
            &manifest.settings.namespace.attributes,
            &manifest.settings.namespace.attribute_indexes,
        ),
        |column, index| async move {
            dataset
                .open_generic_index(&column, &index.uuid, &NoOpMetricsCollector)
                .await
                .map(|opened| opened.index_type())
                .map_err(|_| IndexVerificationError::StorageUnavailable)
        },
    )
    .await?;
    Ok(indexes)
}

/// Every attribute is a nullable column of its type, and its indexes are built
/// on that column: an index of the right kind says nothing about what it indexes.
pub(super) fn attribute_columns_match(
    schema: &lance::datatypes::Schema,
    attributes: &AttributeSchema,
    indexes: &[lance_table::format::IndexMetadata],
) -> bool {
    attributes.iter().all(|(name, kind)| {
        schema.field(name).is_some_and(|field| {
            field.nullable
                && field.data_type() == kind.arrow_type()
                && IndexOption::ALL.into_iter().all(|option| {
                    let index = fyrr_core::attributes::attribute_index_name(name, option);
                    indexes
                        .iter()
                        .filter(|i| i.name == index)
                        .all(|i| i.fields == [field.id])
                })
        })
    })
}

/// Every named vector attribute is a nullable column of vectors of its
/// dimensions in the namespace's element type, or of lists of them when it is
/// multi-vector, and its index, once built, is on that column.
pub(super) fn vector_columns_match(
    schema: &lance::datatypes::Schema,
    vectors: &fyrr_core::attributes::VectorAttributes,
    element: fyrr_core::config::DenseElement,
    indexes: &[lance_table::format::IndexMetadata],
) -> bool {
    use arrow_schema::DataType;
    let item = match element {
        fyrr_core::config::DenseElement::F16 => DataType::Float16,
        fyrr_core::config::DenseElement::F32 => DataType::Float32,
    };
    vectors.iter().all(|(name, vector)| {
        schema.field(name).is_some_and(|field| {
            let index = fyrr_core::attributes::vector_index_name(name);
            let stored = match field.data_type() {
                DataType::List(inner) if vector.multi => inner.data_type().clone(),
                other if !vector.multi => other,
                _ => return false,
            };
            field.nullable
                && matches!(
                    stored,
                    DataType::FixedSizeList(inner, dimensions)
                        if u32::try_from(dimensions) == Ok(vector.dimensions)
                            && *inner.data_type() == item
                )
                && indexes
                    .iter()
                    .filter(|i| i.name == index)
                    .all(|i| i.fields == [field.id])
        })
    })
}

/// The checks of `verify_indices` over loaded index metadata. Opening is the
/// only I/O: up to `INDEX_OPEN_CONCURRENCY` opens run at once, in the order the
/// checks consume them, and the checks run in the fixed kind order. The error
/// reported is therefore the one a strictly sequential pass reports: an open or
/// kind failure of an earlier index, or a coverage or compatibility failure of
/// an earlier kind, always wins over anything later.
pub(super) async fn verify_loaded_indices<F, Fut>(
    indexes: &[lance_table::format::IndexMetadata],
    fragments: &[u32],
    fts_compatible: bool,
    expected: &[(String, String, IndexType)],
    open: F,
) -> Result<(), IndexVerificationError>
where
    F: Fn(String, lance_table::format::IndexMetadata) -> Fut,
    Fut: std::future::Future<Output = Result<IndexType, IndexVerificationError>>,
{
    use futures::StreamExt;
    let mut queued = std::collections::VecDeque::new();
    for (column, name, _) in expected {
        for index in indexes.iter().filter(|i| i.name == *name) {
            queued.push_back((column.clone(), index.clone()));
        }
    }
    let mut opened = futures::stream::FuturesOrdered::new();
    for (column, name, kind) in expected {
        let error = if column == "readers" {
            IndexVerificationError::ReadersIndexMissing
        } else {
            IndexVerificationError::IncompatibleIndex
        };
        if name == Layout::FTS_INDEX && !fts_compatible {
            return Err(IndexVerificationError::IncompatibleIndex);
        }
        for _ in indexes.iter().filter(|i| i.name == *name) {
            while opened.len() < INDEX_OPEN_CONCURRENCY
                && let Some((column, index)) = queued.pop_front()
            {
                opened.push_back(open(column, index));
            }
            let Some(actual) = opened.next().await else {
                unreachable!("one open is queued for every index of every kind");
            };
            if actual? != *kind {
                return Err(error);
            }
        }
        let coverage = coverage(indexes, name);
        if fragments
            .iter()
            .any(|fragment| !coverage.contains(fragment))
        {
            return Err(error);
        }
    }
    Ok(())
}
