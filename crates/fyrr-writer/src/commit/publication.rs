use super::*;
use fyrr_core::attributes::{AttributeIndexes, indexes_present, possible_indexes};
use fyrr_core::limits::{Json, digest_json};
use lance::index::DatasetIndexInternalExt;
use lance::table::format::IndexMetadata;
use lance_index::metrics::NoOpMetricsCollector;

/// What a publication records besides its dataset, head and lineage. The default
/// applies no envelope, changes no rights, completes no maintenance, carries the
/// manifest before's indexes and reads that manifest again.
#[derive(Clone, Copy, Default)]
pub(crate) struct PublishOptions<'a> {
    /// The envelopes it applies; the head names those it rejects.
    pub(crate) applied: &'a [&'a PreparedEnvelope],
    pub(crate) acl_changed: bool,
    pub(crate) maintenance_completed: bool,
    /// The options of the indexes that stand as they were built: the manifest
    /// before's by default. An index that is not in it was built by this work,
    /// with the analyzer of the settings.
    pub(crate) carry: Option<&'a AttributeIndexes>,
    /// The manifest a caller has read with [`rewritable_manifest`], and the head
    /// pointer it read it by.
    pub(crate) checked: Option<(&'a ContentPointer, &'a ContentManifest)>,
    /// A manifest whose files this publication takes as they are, with the
    /// digests recorded there: a restore's target. A copy's source is the
    /// `copied_from` of [`write_manifest`].
    pub(crate) known: Option<&'a ContentManifest>,
}

/// Whether a publication lists the index `name`: a vector index of the
/// settings, one fyrr builds for itself, or an attribute's.
pub(crate) fn published_index(config: &Config, name: &str) -> bool {
    crate::maintenance::vector_column(config, name).is_some()
        || INDEXES.iter().any(|(_, index, _)| *index == name)
        || possible_indexes(&config.namespace.settings.attributes)
            .any(|(_, _, _, index)| index == name)
}

/// Debug builds only: a test that sets `FYRR_TEST_NO_READ_BACK` proves that
/// its path reads no file back. Such a read fails the publication for good.
pub(crate) fn no_read_back() -> bool {
    cfg!(debug_assertions) && std::env::var_os("FYRR_TEST_NO_READ_BACK").is_some()
}

/// Publish native work through the same immutable manifest and fenced head CAS.
/// It returns the manifest it wrote, and the pointer the head names it by.
pub(crate) async fn publish(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &Dataset,
    mut head: ServingHead,
    lineage: CommitLineage,
    options: PublishOptions<'_>,
) -> Result<(ContentPointer, ContentManifest)> {
    // Reading the manifest again stopped a writer whose lease ran out, as the
    // next one may have removed it: without that read, the lease stops it first.
    let published = async {
        if options.checked.is_some() {
            lease.head().await?;
        }
        let manifest =
            write_manifest(config, dataset, &mut head, &lineage, 1, options, None).await?;
        verify_lineage(dataset, &lineage).await?;
        let pointer = head
            .content
            .clone()
            .ok_or(WriterError::PublicationUnavailable)?;
        lease.publish(head).await?;
        Ok((pointer, manifest))
    }
    .await;
    match published {
        Ok(_) => fyrr_reader::metrics::add(&crate::telemetry::PUBLICATIONS, &[], 1),
        // What it wrote is not published: its digests are not taken for a file
        // written at the same path later.
        Err(_) => fyrr_reader::storage::written::forget(&fyrr_reader::storage::dataset_uri(config)),
    }
    published
}

/// Writes the immutable manifest of `dataset` and points `head` at it, without
/// making the head visible: `publish` does that under the lease, and a copied
/// namespace's first head is written by its copy. `first_sequence` is the
/// sequence of the first publication of a head that has none; a copy continues
/// its source's, which the rows' publication sequences are compared against.
pub(crate) async fn write_manifest(
    config: &Config,
    dataset: &Dataset,
    head: &mut ServingHead,
    lineage: &CommitLineage,
    first_sequence: u64,
    options: PublishOptions<'_>,
    copied_from: Option<&ContentManifest>,
) -> Result<ContentManifest> {
    let PublishOptions {
        applied,
        acl_changed,
        maintenance_completed,
        carry,
        checked,
        known,
    } = options;
    let (store, root) = namespace_store(config)?;
    // A manifest is immutable: the one checked by the pointer the head still holds is it.
    let read;
    let previous_manifest = match checked {
        Some((pointer, manifest)) if head.content.as_ref() == Some(pointer) => Some(manifest),
        _ => {
            read = rewritable_manifest(store.as_ref(), &root, head).await?;
            read.as_ref()
        }
    };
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
        if !published_index(config, &index.name) {
            continue;
        }
        let vector = crate::maintenance::vector_column(config, &index.name);
        let uuid = index.uuid.to_string();
        let partitions = if let Some(column) = vector {
            // A segment's partitions never change, so the count of the previous
            // manifest, or of a copy's source, stands; only a segment neither knows
            // is read from Lance.
            let known = previous_manifest.or(copied_from).and_then(|m| {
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
    let carry = carry.or(previous_manifest.map(|m| &m.settings.namespace.attribute_indexes));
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
        previous_manifest,
        &indexes,
        &actual,
        applied,
        // A file whose bytes differ from what the manifest it came from records.
        known
            .map(|known| (known, WriterError::RestoreHorizonExpired))
            .or(copied_from.map(|source| (source, WriterError::CopyIncomplete))),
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
        first_published_at: previous_manifest.map_or_else(fyrr_core::clock::now, |previous| {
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
        &digest_json(
            &serde_json::json!([
                config.namespace.name,
                sequence,
                dataset.version().version,
                receipts,
                lineage
            ]),
            Json::Compact
        )[7..39]
    );
    if acl_changed {
        let mut policy = rewritable_policy(config, store.as_ref(), &root, head).await?;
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
        .map(|m| (m.chains.clone(), m.open_rejections.clone()))
        .unwrap_or_default();
    let rejected = &head.rejected_envelope_ids;
    advance(&mut chains, receipts.iter().chain(rejected));
    let open_rejections = open_rejections(open.iter().chain(rejected), applied);
    // Those of the source of a copy, or of the version before.
    let before = copied_from.or(previous_manifest);
    let taken: Vec<_> = (applied.iter())
        .filter_map(|envelope| match &envelope.payload {
            fyrr_core::envelope::EnvelopePayload::Content(payload) => Some(&payload.longest_lists),
            _ => None,
        })
        .collect();
    let longest_lists = longest_lists(config, before.map(|m| &m.longest_lists), &taken);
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
            previous_manifest.and_then(|m| m.maintenance_completed_at)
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
        longest_lists,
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

/// The longest list of each multi-vector attribute a publication records: what `before`
/// recorded, none before the first publication, raised by the lists of what it `taken`. An
/// attribute `before` does not know (an older release wrote it) stays unknown.
fn longest_lists(
    config: &Config,
    before: Option<&BTreeMap<String, u64>>,
    taken: &[&BTreeMap<String, u64>],
) -> BTreeMap<String, u64> {
    let multi = config.namespace.settings.vectors.iter();
    multi
        .filter(|(_, vector)| vector.multi)
        .filter_map(|(name, _)| {
            let known = before.map_or(Some(0), |before| before.get(name).copied())?;
            let longest = taken.iter().filter_map(|lists| lists.get(name).copied());
            Some((name.clone(), longest.fold(known, u64::max)))
        })
        .collect()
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

/// The files `dataset` lists, with their sizes and digests. The files of the
/// manifest before are carried as it records them. A new file's size and digest
/// come from what wrote it or recorded it: this process, whose writes through
/// Lance are digested on their way to storage; the worker that prepared one of
/// `applied`'s fragments (`verify_files` read it again in this commit); or
/// `known`, the manifest of a copy's source or a restore's target, whose data,
/// deletion and index files this publication takes as they are. A file this
/// process wrote with other bytes than `known` records fails with `known`'s
/// error. Only a file none of them names is read back, and counted: one an
/// earlier process wrote before it stopped (a recovered commit, a missing head),
/// or one Lance copied on the server.
#[allow(clippy::too_many_arguments)]
async fn file_inventory(
    store: &dyn ObjectStore,
    root: &Path,
    dataset: &Dataset,
    previous_manifest: Option<&ContentManifest>,
    indexes: &[IndexIdentity],
    segments: &[IndexMetadata],
    applied: &[&PreparedEnvelope],
    known: Option<(&ContentManifest, WriterError)>,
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
                let prefix = format!("_indices/{uuid}/");
                match &index.files {
                    Some(files) => {
                        new_paths.extend(files.iter().map(|file| format!("{prefix}{}", file.path)));
                    }
                    // Lance names none when it could not list them at commit:
                    // those the manifest it comes from lists, which a restore
                    // found in storage before it began.
                    None => {
                        let listed: Vec<_> = known
                            .iter()
                            .flat_map(|(manifest, _)| &manifest.files)
                            .filter(|file| file.path.starts_with(&prefix))
                            .map(|file| file.path.clone())
                            .collect();
                        if listed.is_empty() {
                            return Err(WriterError::FileInventoryUnavailable);
                        }
                        new_paths.extend(listed);
                    }
                }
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
    inventory.retain(|path, _| published(path));
    new_paths.retain(|path| published(path));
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
    let (known, differs) = known.unzip();
    // Only files taken over as they are: Lance writes the version manifest and
    // transaction of the new version itself, also at a path the known manifest
    // lists, as a copy of a copy does.
    let known: HashMap<&str, &FileRef> = known
        .iter()
        .flat_map(|manifest| &manifest.files)
        .filter(|file| {
            ["data/", "_deletions/", "_indices/"]
                .iter()
                .any(|class| file.path.starts_with(class))
        })
        .map(|file| (file.path.as_str(), file))
        .collect();
    // The recorder keys an object by the path Lance wrote it at.
    let data = dataset.data_dir();
    let lance_root = data
        .as_ref()
        .strip_suffix("/data")
        .ok_or(WriterError::FileInventoryUnavailable)?;
    let mut unknown = Vec::new();
    for path in new_paths {
        let written = fyrr_reader::storage::written::take(&format!("{lance_root}/{path}"));
        let recorded = known
            .get(path.as_str())
            .or_else(|| prepared.get(path.as_str()))
            .map(|file| (file.size_bytes, file.digest.clone()));
        match (written, recorded) {
            // Lance wrote another publication's file with other bytes than it
            // records: a reader would refuse it.
            (Some(written), Some(recorded)) if written != recorded => {
                return Err(differs.unwrap_or(WriterError::CopyIncomplete));
            }
            (Some(entry), _) | (None, Some(entry)) => drop(inventory.insert(path, entry)),
            (None, None) => unknown.push(path),
        }
    }
    if !unknown.is_empty() && no_read_back() {
        return Err(WriterError::FileInventoryUnavailable);
    }
    let native_root = &dataset_root;
    for (path, read) in crate::io::bounded(unknown, |path| async move {
        let (digest, size) =
            crate::prepare::streamed_digest(store, &Path::from(format!("{native_root}/{path}")))
                .await
                .map_err(|_| WriterError::FileInventoryUnavailable)?;
        fyrr_reader::metrics::add(&crate::telemetry::FILE_READ_BACKS, &[], 1);
        Ok((path, (size, digest)))
    })
    .await?
    {
        inventory.insert(path, read);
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};

    /// A writer whose lease is gone when it publishes from a manifest its commit
    /// checked stops before it builds the next one: it reads nothing of a
    /// namespace that another writer may have replaced meanwhile, and writes
    /// nothing. Reading that manifest again stopped it before.
    #[tokio::test]
    async fn a_writer_without_its_lease_builds_no_manifest_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("checked-manifest");
        let mut head = crate::lease::tests::put_head(&config).await;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        lease.release().await.unwrap();
        let path = crate::repo().join("fixtures/contracts/content-manifest/manifest.json");
        let manifest: ContentManifest =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let pointer = ContentPointer {
            publication_id: manifest.publication_id.clone(),
            sequence: manifest.sequence,
            lance_version: manifest.lance_version,
            manifest: format!("publications/{}.json", manifest.publication_id),
            committed_at: manifest.committed_at,
        };
        head.content = Some(pointer.clone());
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, false)]));
        let rows = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1]))])
            .unwrap();
        let dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(rows)], schema),
            root.join("dataset").to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        let (store, ns) = namespace_store(&config).unwrap();
        let objects = async || {
            let listed: Vec<_> = store.list(Some(&ns)).try_collect().await.unwrap();
            listed.into_iter().map(|o| o.location).collect::<Vec<_>>()
        };
        let before = objects().await;
        let lineage = CommitLineage {
            holder: lease.holder().holder.clone(),
            epoch: lease.holder().epoch,
            base_version: manifest.lance_version,
            recovery_version: None,
            transactions: Vec::new(),
        };
        let checked = Some((&pointer, &manifest));
        let published = publish(
            &config,
            &lease,
            &dataset,
            head,
            lineage,
            PublishOptions {
                checked,
                ..PublishOptions::default()
            },
        )
        .await;
        assert_eq!(published.err(), Some(WriterError::LeaseLost));
        assert_eq!(objects().await, before);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The longest lists start at nothing with the first publication, rise with what a
    /// publication takes, and stay unknown after a version that did not know them.
    #[test]
    fn longest_lists_are_known_from_the_first_publication_on() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='lists'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n[namespace.write_api]\n\
             [namespace.vectors.m]\ndimensions=8\nmulti=true\n\
             [namespace.vectors.s]\ndimensions=8\n",
        )
        .unwrap()
        .config;
        let lists = |n: u64| BTreeMap::from([("m".to_owned(), n)]);
        let none = BTreeMap::new();
        assert_eq!(longest_lists(&config, None, &[]), lists(0));
        assert_eq!(
            longest_lists(&config, None, &[&lists(3), &lists(2)]),
            lists(3)
        );
        assert_eq!(
            longest_lists(&config, Some(&lists(5)), &[&lists(2)]),
            lists(5)
        );
        assert_eq!(
            longest_lists(&config, Some(&lists(5)), &[&lists(9)]),
            lists(9)
        );
        assert_eq!(longest_lists(&config, Some(&none), &[&lists(1)]), none);
    }

    fn fixture_manifest() -> ContentManifest {
        serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap()
    }

    /// A served manifest of another chunk profile is not built on.
    #[tokio::test]
    async fn a_manifest_of_another_chunk_profile_is_not_built_on() {
        let store = object_store::memory::InMemory::new();
        let root = Path::from("namespaces/profile");
        let head: ServingHead = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        let at = Path::from(format!(
            "{root}/{}",
            head.content.as_ref().unwrap().manifest
        ));
        let mut manifest = fixture_manifest();
        assert_ne!(manifest.chunk_profile, chunk_identity());
        for (profile, refused) in [
            (
                manifest.chunk_profile.clone(),
                Some(WriterError::ChunkProfileMismatch),
            ),
            (chunk_identity(), None),
        ] {
            manifest.chunk_profile = profile;
            store
                .put(&at, write_contract(&manifest).into())
                .await
                .unwrap();
            assert_eq!(previous_manifest(&store, &root, &head).await.err(), refused);
        }
    }

    /// A file of the table that no record names and storage does not show is
    /// not published without its size and digest.
    #[tokio::test]
    async fn a_file_storage_does_not_show_is_not_inventoried() {
        let directory = std::env::temp_dir().join(format!("inventory-{}", std::process::id()));
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, false)]));
        let rows = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1]))])
            .unwrap();
        let dataset = Dataset::write(
            RecordBatchIterator::new([Ok(rows)], schema),
            directory.to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        let store = object_store::memory::InMemory::new();
        let root = Path::from("namespaces/inventory");
        let manifest = fixture_manifest();
        assert_eq!(
            file_inventory(
                &store,
                &root,
                &dataset,
                Some(&manifest),
                &[],
                &[],
                &[],
                None
            )
            .await
            .err(),
            Some(WriterError::FileInventoryUnavailable)
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    /// A new index segment whose files Lance does not name takes them from the
    /// manifest it comes from, a restore's target, with the digests recorded
    /// there: the publication a restore makes after its native commit needs no
    /// `files` from Lance. Without such a manifest it is not inventoried.
    #[tokio::test]
    async fn an_unnamed_index_takes_its_files_from_the_known_manifest() {
        let directory = std::env::temp_dir().join(format!(
            "unnamed-inventory-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
        ));
        let native = directory.join("namespaces/unnamed/dataset.lance");
        let (dataset, index) = crate::lease::tests::unnamed_index(native.to_str().unwrap()).await;
        let store = object_store::local::LocalFileSystem::new_with_prefix(&directory).unwrap();
        let root = Path::from("namespaces/unnamed");
        let prefix = format!("_indices/{}/", index.uuid);
        let mut known = fixture_manifest();
        known.files = std::fs::read_dir(native.join(&prefix))
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                let bytes = std::fs::read(entry.path()).unwrap();
                FileRef {
                    path: format!("{prefix}{}", entry.file_name().to_str().unwrap()),
                    size_bytes: bytes.len() as u64,
                    digest: fyrr_core::pages::digest(&bytes),
                }
            })
            .collect();
        known.files.sort_by(|a, b| a.path.cmp(&b.path));
        assert!(known.files.len() > 1);
        // Another publication's index of that name is served now.
        let previous = fixture_manifest();
        let identity = [IndexIdentity {
            name: index.name.clone(),
            uuid: index.uuid.to_string(),
            partitions: None,
        }];
        let segments = [index.clone()];
        let files = file_inventory(
            &store,
            &root,
            &dataset,
            Some(&previous),
            &identity,
            &segments,
            &[],
            Some((&known, WriterError::RestoreHorizonExpired)),
        )
        .await
        .unwrap();
        let listed: Vec<_> = files
            .into_iter()
            .filter(|file| file.path.starts_with(&prefix))
            .collect();
        assert_eq!(listed, known.files);
        assert_eq!(
            file_inventory(
                &store,
                &root,
                &dataset,
                Some(&previous),
                &identity,
                &segments,
                &[],
                None
            )
            .await
            .err(),
            Some(WriterError::FileInventoryUnavailable)
        );
        std::fs::remove_dir_all(directory).unwrap();
    }
}
