use super::*;
use fyrr_core::attributes::{AttributeIndexes, indexes_present, possible_indexes};
use lance::index::DatasetIndexInternalExt;
use lance::table::format::IndexMetadata;
use lance_index::metrics::NoOpMetricsCollector;

/// Publish native work through the same immutable manifest and fenced head CAS.
/// `applied` are the envelopes it applies; the head names those it rejects.
/// `carry` holds the options of the indexes that stand as they were built: the
/// manifest before's by default. An index that is not in it was built by this
/// work, with the analyzer of the settings. `known` are files of another
/// publication that this one takes as they are, with the digests recorded there.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn publish(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &Dataset,
    mut head: ServingHead,
    lineage: CommitLineage,
    applied: &[&PreparedEnvelope],
    acl_changed: bool,
    maintenance_completed: bool,
    carry: Option<&AttributeIndexes>,
    known: &[FileRef],
) -> Result<u64> {
    let manifest = write_manifest(
        config,
        dataset,
        &mut head,
        &lineage,
        1,
        applied,
        acl_changed,
        maintenance_completed,
        carry,
        known,
    )
    .await?;
    verify_lineage(dataset, &lineage).await?;
    lease.publish(head).await?;
    fyrr_reader::metrics::add(&crate::telemetry::PUBLICATIONS, &[], 1);
    Ok(manifest.lance_version)
}

/// Writes the immutable manifest of `dataset` and points `head` at it, without
/// making the head visible: `publish` does that under the lease, and a copied
/// namespace's first head is written by its copy. `first_sequence` is the
/// sequence of the first publication of a head that has none; a copy continues
/// its source's, which the rows' publication sequences are compared against.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_manifest(
    config: &Config,
    dataset: &Dataset,
    head: &mut ServingHead,
    lineage: &CommitLineage,
    first_sequence: u64,
    applied: &[&PreparedEnvelope],
    acl_changed: bool,
    maintenance_completed: bool,
    carry: Option<&AttributeIndexes>,
    known: &[FileRef],
) -> Result<ContentManifest> {
    let (store, root) = namespace_store(config)?;
    let previous_manifest = rewritable_manifest(store.as_ref(), &root, head).await?;
    let actual = dataset.load_indices().await?;
    let fragment_rows: std::collections::HashMap<u32, u64> = dataset
        .manifest()
        .fragments
        .iter()
        .map(|f| (crate::narrow_u32(f.id), f.num_rows().unwrap_or(0) as u64))
        .collect();
    let mut indexes = Vec::new();
    let mut vector_segments: std::collections::BTreeMap<String, Vec<(u32, u64)>> =
        std::collections::BTreeMap::new();
    for index in actual.iter() {
        let vector = crate::maintenance::vector_column(config, &index.name);
        if vector.is_none()
            && !INDEXES.iter().any(|(_, name, _)| *name == index.name)
            && !possible_indexes(&config.namespace.settings.attributes)
                .any(|(_, _, _, name)| name == index.name)
        {
            continue;
        }
        let uuid = index.uuid.to_string();
        let partitions = if let Some(column) = vector {
            // A segment's partitions never change, so the previous manifest's
            // count stands; only a segment it does not know is read from Lance.
            let known = previous_manifest.as_ref().and_then(|m| {
                m.indexes
                    .iter()
                    .find(|previous| previous.uuid == uuid)
                    .and_then(|previous| previous.partitions)
            });
            match known {
                Some(count) => Some(count),
                // The segment's own IVF model: no other segment is opened and no
                // statistics are serialized.
                None => {
                    let segment = dataset
                        .open_vector_index(column, &index.uuid, &NoOpMetricsCollector)
                        .await?;
                    Some(
                        u32::try_from(segment.total_partitions())
                            .map_err(|_| WriterError::IndexBuildFailed)?,
                    )
                }
            }
        } else {
            None
        };
        if vector.is_some() {
            let covered = index
                .fragment_bitmap
                .iter()
                .flat_map(|bitmap| bitmap.iter())
                .filter(|id| fragment_rows.contains_key(id))
                .collect::<Vec<_>>();
            if let Some(&first) = covered.first() {
                vector_segments
                    .entry(index.name.clone())
                    .or_default()
                    .push((first, covered.iter().map(|id| fragment_rows[id]).sum()));
            }
        }
        indexes.push(IndexIdentity {
            name: index.name.clone(),
            uuid,
            partitions,
        });
    }
    // What the table has, not what the settings ask for: an index that is
    // switched on waits for maintenance, and a reader expects what is built.
    // A full-text index that stands has the analyzer it was built with, which
    // the settings may have left since.
    let carry = carry.or(previous_manifest
        .as_ref()
        .map(|m| &m.settings.namespace.attribute_indexes));
    let attribute_indexes = indexes_present(
        &config.namespace.settings.attributes,
        |name| indexes.iter().any(|index| index.name == name),
        |attribute| {
            carry
                .and_then(|indexes| indexes.get(attribute))
                .filter(|options| options.full_text)
                .or_else(|| config.namespace.settings.attribute_indexes.get(attribute))
                .and_then(|options| options.analyzer.clone())
        },
    );
    let mut settings = namespace_settings(config);
    settings.namespace.attribute_indexes = attribute_indexes;
    let reader_coverage = fyrr_reader::storage::coverage(&actual, "readers_idx");
    if dataset
        .manifest()
        .fragments
        .iter()
        .any(|f| !reader_coverage.contains(&(crate::narrow_u32(f.id))))
    {
        return Err(WriterError::ReadersIndexMissing);
    }
    let files = file_inventory(
        store.as_ref(),
        &root,
        dataset,
        previous_manifest.as_ref(),
        &indexes,
        &actual,
        applied,
        known,
    )
    .await?;
    let sizes = fyrr_reader::storage::file_sizes(&files);
    let (rows, logical_bytes) = dataset
        .manifest()
        .fragments
        .iter()
        .map(|fragment| fyrr_reader::storage::fragment_extent(fragment, &sizes))
        .fold((0, 0), |(rows, bytes), (r, b)| (rows + r, bytes + b));
    let stats = PublicationStats {
        rows,
        logical_bytes,
        first_published_at: previous_manifest
            .as_ref()
            .map_or_else(fyrr_core::clock::now, |previous| {
                previous.stats.first_published_at
            }),
    };
    let durable: BTreeSet<_> = previous_manifest
        .iter()
        .flat_map(|manifest| manifest.files.iter())
        .map(|file| file.path.as_str())
        .collect();
    fyrr_reader::storage::persist_native_files(
        config,
        files
            .iter()
            .filter(|file| !durable.contains(file.path.as_str()))
            .cloned()
            .collect(),
    )
    .await?;
    let sequence = head.content.as_ref().map_or(Ok(first_sequence), |p| {
        p.sequence
            .checked_add(1)
            .ok_or(WriterError::PublicationSequenceOverflow)
    })?;
    // A write of the API is on no chain, and its request has its answer.
    let receipts: Vec<_> = (applied.iter().map(|e| &e.envelope_id))
        .filter(|id| chain_position(id).is_some())
        .cloned()
        .collect();
    let publication_id = format!(
        "pub-{}",
        &digest(
            serde_json::json!([
                config.namespace.name,
                sequence,
                dataset.version().version,
                receipts,
                lineage
            ])
            .to_string()
            .as_bytes()
        )[7..39]
    );
    if acl_changed {
        let mut policy = rewritable_policy(store.as_ref(), &root, head).await?;
        policy.generation = head
            .policy
            .generation
            .checked_add(1)
            .ok_or(WriterError::PolicyGenerationOverflow)?;
        policy.row_acl_sequence = Some(sequence);
        head.policy = crate::prepare::put_generation(
            store.as_ref(),
            &root,
            "policy",
            policy.generation,
            &policy,
        )
        .await?;
    }
    // Carried forward, and moved on by what this one took.
    let (mut chains, open) = previous_manifest
        .as_ref()
        .map(|m| (m.chains.clone(), m.open_rejections.clone()))
        .unwrap_or_default();
    let rejected = &head.rejected_envelope_ids;
    advance(&mut chains, receipts.iter().chain(rejected));
    let open_rejections = open_rejections(open.iter().chain(rejected), applied);
    let manifest = ContentManifest {
        schema_version: MANIFEST_CONTRACT_VERSION,
        namespace: config.namespace.name.clone(),
        publication_id: publication_id.clone(),
        sequence,
        previous_publication_id: head.content.as_ref().map(|p| p.publication_id.clone()),
        lance_version: dataset.version().version,
        committed_at: fyrr_core::clock::now(),
        maintenance_completed_at: if maintenance_completed {
            Some(fyrr_core::clock::now())
        } else {
            previous_manifest
                .as_ref()
                .and_then(|m| m.maintenance_completed_at)
        },
        settings,
        chunk_profile: chunk_identity(),
        indexes,
        merge_pair_rows: vector_segments
            .into_iter()
            .filter_map(|(name, segments)| {
                crate::maintenance::crowded_pair_rows(segments).map(|rows| (name, rows))
            })
            .collect(),
        files,
        envelope_ids: receipts,
        lineage: lineage.clone(),
        identity: head.identity.clone(),
        policy: head.policy.clone(),
        incarnation: head.incarnation.clone(),
        stats,
        chains,
        open_rejections,
    };
    let manifest_path = format!("publications/{publication_id}.json");
    put_immutable(
        store.as_ref(),
        &Path::from(format!("{root}/{manifest_path}")),
        &manifest,
    )
    .await?;
    head.rejected_envelope_ids.clear();
    head.content = Some(ContentPointer {
        publication_id,
        sequence,
        lance_version: manifest.lance_version,
        manifest: manifest_path,
        committed_at: manifest.committed_at,
    });
    head.updated_at = fyrr_core::clock::now();
    Ok(manifest)
}

/// [`previous_manifest`], whose next one this build writes.
pub(crate) async fn rewritable_manifest(
    store: &dyn ObjectStore,
    root: &Path,
    head: &ServingHead,
) -> Result<Option<ContentManifest>> {
    let manifest = previous_manifest(store, root, head).await?;
    if let Some(manifest) = &manifest {
        crate::lease::rewritten::<ContentManifest>(manifest.schema_version)?;
    }
    Ok(manifest)
}

pub(crate) async fn previous_manifest(
    store: &dyn ObjectStore,
    root: &Path,
    head: &ServingHead,
) -> Result<Option<ContentManifest>> {
    let previous_manifest = if let Some(pointer) = &head.content {
        Some(
            fyrr_reader::storage::read_contract::<ContentManifest>(
                store,
                &Path::from(format!("{root}/{}", pointer.manifest)),
            )
            .await?,
        )
    } else {
        None
    };
    if previous_manifest
        .as_ref()
        .is_some_and(|manifest| manifest.chunk_profile != chunk_identity())
    {
        return Err(WriterError::ChunkProfileMismatch);
    }
    Ok(previous_manifest)
}

#[allow(clippy::too_many_arguments)]
async fn file_inventory(
    store: &dyn ObjectStore,
    root: &Path,
    dataset: &Dataset,
    previous_manifest: Option<&ContentManifest>,
    indexes: &[IndexIdentity],
    segments: &[IndexMetadata],
    applied: &[&PreparedEnvelope],
    known: &[FileRef],
) -> Result<Vec<FileRef>> {
    let index_uuids: HashSet<_> = indexes.iter().map(|index| index.uuid.as_str()).collect();
    // Carry immutable files forward. Incremental publications inspect only the
    // new data, deletion, manifest and transaction files, not the whole S3
    // corpus; Lance's metadata names the files of a new index segment.
    let dataset_root = root.clone().join("dataset.lance");
    let mut inventory: BTreeMap<String, (u64, String)> = previous_manifest
        .map(|m| {
            m.files
                .iter()
                .map(|f| (f.path.clone(), (f.size_bytes, f.digest.clone())))
                .collect()
        })
        .unwrap_or_default();
    let mut new_paths = Vec::new();
    if previous_manifest.is_none() {
        let objects: Vec<_> = store
            .list(Some(&dataset_root))
            .try_collect()
            .await
            .map_err(|_| WriterError::FileInventoryUnavailable)?;
        for object in objects {
            if object.location.prefix_match(&dataset_root).is_some() {
                new_paths.push(fyrr_reader::storage::relative_path(
                    &object.location,
                    &dataset_root,
                ));
            }
        }
    } else {
        let mut paths = fyrr_reader::storage::data_paths(dataset);
        let manifest_path = &dataset.manifest_location().path;
        paths.insert(fyrr_reader::storage::relative_path(
            manifest_path,
            &dataset_root,
        ));
        if let Some(transaction) = &dataset.manifest().transaction_file {
            paths.insert(format!("_transactions/{transaction}"));
        }
        new_paths.extend(
            paths
                .into_iter()
                .filter(|path| !inventory.contains_key(path)),
        );
        let old_uuids: BTreeSet<_> = previous_manifest
            .iter()
            .flat_map(|m| &m.indexes)
            .map(|i| i.uuid.as_str())
            .collect();
        for index in segments {
            let uuid = index.uuid.to_string();
            if index_uuids.contains(uuid.as_str()) && !old_uuids.contains(uuid.as_str()) {
                let files = index
                    .files
                    .as_ref()
                    .ok_or(WriterError::FileInventoryUnavailable)?;
                new_paths.extend(
                    files
                        .iter()
                        .map(|file| format!("_indices/{uuid}/{}", file.path)),
                );
            }
        }
    }
    let referenced = fyrr_reader::storage::data_paths(dataset);
    let manifest_path = dataset.manifest_location().path.to_string();
    let published = |path: &str| {
        referenced.contains(path)
            || manifest_path.ends_with(&format!("/{path}"))
            || dataset
                .manifest()
                .transaction_file
                .as_ref()
                .is_some_and(|tx| path == format!("_transactions/{tx}"))
            || path
                .strip_prefix("_indices/")
                .and_then(|path| path.split_once('/'))
                .is_some_and(|(uuid, _)| index_uuids.contains(uuid))
    };
    new_paths.retain(|path| published(path));
    // A new file's size and digest come from what wrote it: the worker that
    // prepared its fragment (the committer read it back to verify it), or this
    // process, whose writes through Lance are digested on their way to storage.
    let prepared: HashMap<&str, &FileRef> = applied
        .iter()
        .filter_map(|envelope| match &envelope.payload {
            EnvelopePayload::Content(content) => Some(&content.fragments),
            _ => None,
        })
        .flatten()
        .flat_map(|fragment| &fragment.files)
        .map(|file| (file.path.as_str(), file))
        .collect();
    let data = dataset.data_dir();
    let lance_root = data
        .as_ref()
        .strip_suffix("/data")
        .ok_or(WriterError::FileInventoryUnavailable)?;
    let known: HashMap<&str, &FileRef> = known.iter().map(|f| (f.path.as_str(), f)).collect();
    let mut unknown = Vec::new();
    for path in new_paths {
        let written = fyrr_reader::storage::written::take(&format!("{lance_root}/{path}"));
        // A file another publication records (a copy's source, a restore's
        // target) must have the bytes it records: as written here, or else read
        // back below. Other bytes are refused.
        if let Some(file) = known.get(path.as_str()) {
            match written {
                Some(written) if written != (file.size_bytes, file.digest.clone()) => {
                    return Err(WriterError::CopyIncomplete);
                }
                Some(written) => {
                    inventory.insert(path, written);
                }
                None => unknown.push(path),
            }
            continue;
        }
        match written.or_else(|| {
            prepared
                .get(path.as_str())
                .map(|file| (file.size_bytes, file.digest.clone()))
        }) {
            Some(written) => {
                inventory.insert(path, written);
            }
            None => unknown.push(path),
        }
    }
    // Only a file that neither knows is read back: one an earlier process
    // wrote before it stopped (a recovered commit), one Lance copied on the
    // server side, or one a restore takes back.
    let native_root = &dataset_root;
    for (path, read) in crate::io::bounded(unknown, |path| async move {
        let read = fyrr_reader::storage::written::read(
            store,
            &Path::from(format!("{native_root}/{path}")),
        )
        .await
        .map_err(|_| WriterError::FileInventoryUnavailable)?;
        Ok((path, read))
    })
    .await?
    {
        if known
            .get(path.as_str())
            .is_some_and(|file| (file.size_bytes, &file.digest) != (read.0, &read.1))
        {
            return Err(WriterError::CopyIncomplete);
        }
        inventory.insert(path, read);
    }
    inventory.retain(|path, _| published(path));
    // Every file the other publication lists keeps the digest it records there,
    // also one this publication had before under another.
    for (path, entry) in inventory.iter_mut() {
        if let Some(file) = known.get(path.as_str()) {
            *entry = (file.size_bytes, file.digest.clone());
        }
    }
    let files = inventory
        .into_iter()
        .map(|(path, (size_bytes, digest))| FileRef {
            path,
            size_bytes,
            digest,
        })
        .collect();
    Ok(files)
}
