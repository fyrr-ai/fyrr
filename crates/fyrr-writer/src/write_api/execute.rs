use super::*;
use fyrr_core::envelope::PreparedEnvelope;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::oneshot;

/// How long a request waits for its publication before the outcome is unknown.
const ANSWER_DEADLINE: Duration = Duration::from_secs(600);

fn api_source() -> SourceConfig {
    SourceConfig {
        id: API_SOURCE_ID.into(),
        provider: "api".into(),
        permissions: PermissionsMode::Sync,
        readers: Vec::new(),
        intervals: SourceIntervals::default(),
        document_max_bytes: None,
        row_warning: None,
        row_error: None,
        retention_days: None,
        scope: Map::new(),
        settings: Map::new(),
    }
}

/// How many of the documents `ids` the committer applied a change to: their
/// rows of `source` carry the revision of the request. A patch or a condition
/// the stored document did not meet leaves them as they were; a delete leaves
/// the marker of the document in the source of its state.
async fn committed(
    dataset: &lance::Dataset,
    source: &str,
    ids: &[String],
    revision: &str,
) -> Result<u64, ApiError> {
    let mut found = 0;
    for page in ids.chunks(256) {
        found += dataset
            .count_rows(Some(format!(
                "{} AND source_revision = {}",
                crate::apply::rows_filter(source, page),
                fyrr_reader::storage::sql(revision)
            )))
            .await
            .map_err(|_| ApiError(503, "unavailable"))? as u64;
    }
    Ok(found)
}

/// The request's documents as the changes of one envelope, checked as the
/// connector path checks what it quarantines: a request is refused whole.
fn changes(
    config: &Config,
    rows: Vec<Upsert>,
    deletes: Vec<String>,
    patches: Patches,
    mut conditions: BTreeMap<String, Filter>,
    filter_writes: Option<FilterWrites>,
    attributes: &[(String, arrow_array::ArrayRef)],
) -> Result<Vec<ContentChange>, ApiError> {
    let open = config
        .namespace
        .settings
        .write_api
        .as_ref()
        .is_some_and(|api| api.open);
    let change = |op, root_id: String| DocumentChange {
        op,
        root_id,
        // The revision is set with the sequence of the envelope; until then the
        // longest it can be, so that the bounds checked now are those of the envelope.
        source_revision: (op == ChangeOp::Upsert).then(|| format!("rev-{}", u64::MAX)),
        revision_order: Some(i64::MAX),
        expected_prior_revision: None,
        permission_revision: None,
        readers: Vec::new(),
        containers: Vec::new(),
        metadata: None,
        attributes: Vec::new(),
        sections: Vec::new(),
    };
    let source = api_source();
    let mut changes = Vec::with_capacity(rows.len() + deletes.len());
    for row in rows {
        let mut change = change(ChangeOp::Upsert, row.id.clone());
        if !open {
            change.readers = row.readers;
        }
        change.metadata = Some(DocumentMetadata {
            source_uri: row.id,
            source_type: "api".into(),
            title: None,
            author: None,
            team: None,
            project: None,
            status: None,
            labels: Vec::new(),
            created_at: None,
            updated_at: None,
            connector_map: None,
        });
        change.sections = vec![Section {
            text: row.text,
            location: None,
            readers: None,
            vector: row.vector,
        }];
        changes.push(change);
    }
    changes.extend(deletes.into_iter().map(|id| change(ChangeOp::Delete, id)));
    for change in &changes {
        match crate::prepare::quarantine_reason(config, &source, change) {
            None => {}
            Some("document_oversized") => return Err(ApiError(413, "document_too_large")),
            Some(_) => return Err(ApiError(400, "document_invalid")),
        }
    }
    let mut changes: Vec<_> = changes
        .into_iter()
        .map(|change| {
            let condition = conditions.remove(&change.root_id);
            ContentChange::Write(Box::new(change), condition)
        })
        .collect();
    changes.extend(patches.into_iter().map(|(root_id, patch)| {
        let condition = conditions.remove(&root_id);
        ContentChange::Present(EnvelopeDocument {
            root_id,
            intent: DocumentIntent::Patch,
            // Set with the sequence of the envelope, as an upsert's are.
            source_revision: Some(format!("rev-{}", u64::MAX)),
            revision_order: Some(i64::MAX),
            expected_prior_revision: None,
            permission_revision: None,
            records: 0,
            patch: Some(Box::new(patch)),
            condition,
        })
    }));
    changes.extend(filter_writes.map(|writes| ContentChange::Where(Box::new(writes))));
    crate::prepare::check_atomic(config, &changes, attributes)?;
    Ok(changes)
}

/// The namespace is not to be created over what a deleted one left: its
/// envelopes would be published into the new one.
async fn leftovers(
    store: &dyn object_store::ObjectStore,
    root: &object_store::path::Path,
) -> Result<(), ApiError> {
    match store
        .list(Some(&root.clone().join("envelopes")))
        .next()
        .await
    {
        None => Ok(()),
        Some(Ok(_)) => Err(ApiError(409, "namespace_not_empty")),
        Some(Err(_)) => Err(ApiError(503, "unavailable")),
    }
}

/// Every success answer follows what was written being durable.
async fn durable(config: &Config) -> Result<(), ApiError> {
    fyrr_reader::storage::observed_durability(config)?
        .persist()
        .await
        .map_err(|_| ApiError(503, "unavailable"))
}

/// A request whose rows passed their checks, before anything is embedded or
/// written for it.
struct CheckedRequest {
    /// The settings the rows were checked against, and the process's
    /// configuration with them.
    settings: NamespaceSettings,
    config: Config,
    /// The attributes that the request adds to the schema.
    added: AttributeSchema,
    changes: Vec<ContentChange>,
    /// The columns of the upserts, in the order of the table's.
    attributes: Vec<(String, ArrayRef)>,
    upserted: u64,
    deleted: u64,
    /// The documents of the patches and of the changes with a condition. They are
    /// in the envelope: the committer tests each against the document as it is
    /// then, in the order of publication, and what it did is counted.
    patches: Vec<String>,
    guarded_upserts: Vec<String>,
    guarded_deletes: Vec<String>,
    filtered: usize,
}
impl CheckedRequest {
    fn guarded(&self) -> usize {
        self.patches.len() + self.guarded_upserts.len() + self.guarded_deletes.len()
    }
    /// The answer when that many of the guarded changes were applied.
    fn answer(&self, patched: u64, upserts: u64, deletes: u64) -> WriteResponse {
        let guarded = self.guarded() as u64;
        WriteResponse {
            upserted: self.upserted - self.guarded_upserts.len() as u64 + upserts,
            deleted: self.deleted - self.guarded_deletes.len() as u64 + deletes,
            patched: (!self.patches.is_empty()).then_some(patched),
            skipped: (guarded > 0).then_some(guarded - patched - upserts - deletes),
        }
    }
}

/// Checks the rows of `body` against `settings`, those of the namespace `head`
/// serves or of the one the request creates.
async fn check(
    process: &Config,
    head: Option<&ServingHead>,
    mut settings: NamespaceSettings,
    mut body: Payload,
) -> Result<CheckedRequest, ApiError> {
    // An attribute of a row that the namespace does not declare takes the type
    // of its first value; it is added to the schema once the request is checked.
    // A namespace without a publication keeps its schema until it has one.
    let added = match head {
        Some(head) if head.content.is_some() => inferred_attributes(&body, &settings)?,
        _ => AttributeSchema::new(),
    };
    settings.namespace.attributes.extend(added.clone());
    let config = process
        .with_settings(&settings)
        .ok_or(ApiError(503, "unavailable"))?;
    let text_key = config
        .namespace
        .settings
        .write_api
        .as_ref()
        .map_or("text", |api| api.text_attribute.as_str());
    // Only an upsert builds a fragment, so only it needs the table's columns.
    let table = head.filter(|_| !body.upserts.0.is_empty());
    let order = attribute_order(&config, table).await?;
    let (rows, attributes, patches, conditions) = checked(&mut body, &config, text_key, order)?;
    let filter_writes = checked_filter_writes(&mut body, &config, text_key)?;
    let (upserted, deleted) = (rows.len() as u64, body.deletes.0.len() as u64);
    if upserted + deleted + patches.len() as u64 == 0
        && filter_writes.is_none()
        && body.settings.is_none()
    {
        return Err(ApiError(400, "empty_request"));
    }
    let ids_with_condition = |ids: Vec<&String>| -> Vec<String> {
        ids.into_iter()
            .filter(|id| conditions.contains_key(*id))
            .cloned()
            .collect()
    };
    Ok(CheckedRequest {
        upserted,
        deleted,
        patches: patches.iter().map(|(id, _)| id.clone()).collect(),
        guarded_upserts: ids_with_condition(rows.iter().map(|row| &row.id).collect()),
        guarded_deletes: ids_with_condition(body.deletes.0.iter().collect()),
        filtered: usize::from(filter_writes.is_some()),
        changes: changes(
            &config,
            rows,
            body.deletes.0,
            patches,
            conditions,
            filter_writes,
            &attributes,
        )?,
        settings,
        config,
        added,
        attributes,
    })
}

/// Publishes what the namespace needs before the request's envelope: itself, or
/// the attributes the request adds, so that the column is there, null for every
/// older row, when the envelope is applied. Returns the head that serves it.
async fn publish_settings(
    request: &CheckedRequest,
    existing: Option<ServingHead>,
) -> Result<ServingHead, ApiError> {
    let config = &request.config;
    let (store, root) = fyrr_reader::storage::namespace_store(config)?;
    match &existing {
        Some(head) => add_inferred(config, head, &request.added).await?,
        None => {
            leftovers(store.as_ref(), &root).await?;
            crate::commit::create_with(config, request.settings.clone()).await?;
        }
    }
    let head = fyrr_reader::storage::optional_head(config)
        .await?
        .ok_or(ApiError(503, "unavailable"))?;
    if let Some(checked) = &existing {
        // It may have been deleted and created again since the lease was freed.
        same_namespace(&head, &checked.incarnation)?;
        if request.upserted > 0 {
            let predicted = request.attributes.iter().map(|(name, _)| name.clone());
            let actual = attribute_order(config, Some(&head)).await?;
            columns_unchanged(&predicted.collect::<Vec<_>>(), &actual)?;
        }
    }
    // The policy that is served decides, also when another creation or another
    // schema change won.
    let policy = writable_policy(store.as_ref(), &root, &head).await?;
    if policy.settings != request.settings {
        return Err(ApiError(409, "namespace_settings_fixed"));
    }
    Ok(head)
}

/// Creates or confirms the namespace, writes the request's rows, hands it to the
/// committer and waits for the head to serve it. Returns the answer: the rows upserted and
/// deleted, and with patches the ones patched and the ones skipped because
/// their document is not there.
pub(super) async fn execute(
    config: &Config,
    queue: &UnboundedSender<Write>,
    body: Payload,
    slot: OwnedMutexGuard<()>,
) -> Result<WriteResponse, ApiError> {
    let requested = match &body.settings {
        None => None,
        Some(raw) if raw.get().len() > SETTINGS_MAX_BYTES => {
            return Err(ApiError(413, "settings_too_large"));
        }
        Some(raw) => Some(
            serde_json::from_str::<Value>(raw.get())
                .map_err(|_| ApiError(400, "settings_invalid"))?,
        ),
    };
    let (existing, settings) = resolve_namespace(config, requested.as_ref()).await?;
    if let Some((head, policy)) = &existing
        && settings != policy.settings
    {
        // A schema change carries settings only: the rows of a request that is
        // refused or lost cannot leave a changed schema behind.
        if !(body.upserts.0.is_empty()
            && body.patches.0.is_empty()
            && body.deletes.0.is_empty()
            && body.conditions.is_empty()
            && body.delete_where.is_none()
            && body.patch_where.is_none())
        {
            return Err(ApiError(400, "schema_change_with_rows"));
        }
        // The change is made again under the lease, to the settings it finds
        // there.
        change_schema_waiting(config, &head.incarnation, |current| {
            changed_schema(current, requested.as_ref())
        })
        .await?;
        return Ok(WriteResponse {
            upserted: 0,
            deleted: 0,
            patched: None,
            skipped: None,
        });
    }
    let existing = existing.map(|(head, _)| head);
    let mut request = check(config, existing.as_ref(), settings, body).await?;
    let head = match existing {
        Some(head) if request.added.is_empty() => head,
        existing => publish_settings(&request, existing).await?,
    };
    let changes = std::mem::take(&mut request.changes);
    let attributes = std::mem::take(&mut request.attributes);
    let config = &request.config;
    // Patches, filters and deletes with a condition alone, with no document
    // published, change nothing: there is nothing to publish.
    let skippable = request.patches.len() + request.guarded_deletes.len() + request.filtered;
    if changes.is_empty() || (skippable == changes.len() && head.content.is_none()) {
        durable(config).await?;
        return Ok(request.answer(0, 0, 0));
    }
    let envelope_id = new_id()?;
    let revision = format!("rev-{}", &envelope_id[4..20]);
    let mut embedding = WriterEmbedding::open(config, API_SOURCE_ID).await?;
    let envelope = crate::prepare::atomic(
        config,
        &api_source(),
        envelope_id,
        with_revision(changes, &revision),
        &mut embedding,
        &attributes,
    )
    .await?;
    drop(attributes);
    drop(slot);
    publication(queue, config, head.incarnation, envelope).await?;
    durable(config).await?;
    if request.guarded() == 0 {
        return Ok(request.answer(0, 0, 0));
    }
    // What the committer did, counted in what it published.
    let head = fyrr_reader::storage::optional_head(config)
        .await?
        .ok_or(ApiError(503, "unavailable"))?;
    let dataset = fyrr_reader::storage::pinned(config, &head).await?;
    let state = crate::apply::state_source(API_SOURCE_ID);
    let count = |source, ids| committed(&dataset, source, ids, &revision);
    Ok(request.answer(
        count(API_SOURCE_ID, &request.patches).await?,
        count(API_SOURCE_ID, &request.guarded_upserts).await?,
        count(&state, &request.guarded_deletes).await?,
    ))
}

/// The ID of a write, which no other has.
fn new_id() -> Result<String> {
    let mut id = [0; 16];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut id)
        .map_err(|_| WriterError::RuntimeUnavailable)?;
    Ok(format!("env-{}", hex::encode(id)))
}

/// `changes` with the revision of their request, which every document it writes
/// carries. The committer sets their order.
fn with_revision(mut changes: Vec<ContentChange>, revision: &str) -> Vec<ContentChange> {
    for change in &mut changes {
        let stated = match change {
            // A delete states it too: its marker tells that this request wrote it.
            ContentChange::Write(change, _) => &mut change.source_revision,
            // The only unchanged observations of this source are its patches.
            ContentChange::Present(document) => &mut document.source_revision,
            ContentChange::Where(writes) => {
                revision.clone_into(&mut writes.source_revision);
                continue;
            }
        };
        *stated = Some(revision.to_owned());
    }
    changes
}

fn staged_files(envelope: &PreparedEnvelope) -> Vec<String> {
    let EnvelopePayload::Content(payload) = &envelope.payload else {
        return Vec::new();
    };
    let files = payload.fragments.iter().flat_map(|f| &f.files);
    files.map(|file| file.path.clone()).collect()
}

/// Removes the data files `paths` of a write that was not published, which no
/// version names; maintenance removes what is left when that fails.
async fn remove(config: &Config, paths: &[String]) {
    let Ok((store, root)) = fyrr_reader::storage::namespace_store(config) else {
        return;
    };
    for path in paths {
        let path = object_store::path::Path::from(format!("{root}/dataset.lance/{path}"));
        let _ = object_store::ObjectStoreExt::delete(store.as_ref(), &path).await;
    }
}

/// Publishes `envelope`, or removes the data files of its rows, unless it is not
/// known to be unpublished.
async fn publication(
    queue: &UnboundedSender<Write>,
    config: &Config,
    incarnation: String,
    envelope: PreparedEnvelope,
) -> Result<(), ApiError> {
    let staged = staged_files(&envelope);
    let published = publish(queue, config, incarnation, envelope).await;
    if published.is_err_and(|ApiError(_, code)| code != "outcome_unknown") {
        remove(config, &staged).await;
    }
    published
}

/// Hands `envelope` to the committer and waits for its publication. A write that
/// the committer has not begun at the deadline, or when it stops, is withdrawn:
/// nothing of it is written.
async fn publish(
    queue: &UnboundedSender<Write>,
    config: &Config,
    incarnation: String,
    envelope: PreparedEnvelope,
) -> Result<(), ApiError> {
    let taken = Arc::new(AtomicBool::new(false));
    let (reply, answer) = oneshot::channel();
    let write = Write {
        namespace: config.namespace.name.clone(),
        incarnation,
        envelope,
        taken: taken.clone(),
        reply,
    };
    queue
        .send(write)
        .map_err(|_| ApiError(503, "unavailable"))?;
    let waited = tokio::time::timeout(ANSWER_DEADLINE, answer).await;
    match waited {
        Ok(Ok(published)) => published,
        _ if taken.swap(true, Ordering::AcqRel) => Err(ApiError(503, "outcome_unknown")),
        Ok(Err(_)) => Err(ApiError(503, "unavailable")),
        Err(_) => Err(ApiError(503, "busy")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;

    /// What a request that nobody answers by its deadline is told, and whether its
    /// rows stay, before and after the committer began its write.
    #[tokio::test(start_paused = true)]
    async fn a_write_is_withdrawn_at_its_deadline_unless_it_was_begun() {
        let (config, _) = crate::lease::tests::local_config("deadline");
        for (begun, code) in [(false, "busy"), (true, "outcome_unknown")] {
            let (queue, mut writes) = tokio::sync::mpsc::unbounded_channel();
            let mut envelope = crate::commit::direct::tests::envelope(&config);
            let (store, root) = fyrr_reader::storage::namespace_store(&config).unwrap();
            let file =
                object_store::path::Path::from(format!("{root}/dataset.lance/data/rows.lance"));
            store.put(&file, "rows".into()).await.unwrap();
            if let EnvelopePayload::Content(payload) = &mut envelope.payload {
                let paths = ["data/rows.lance".to_owned()];
                let bound = crate::prepare::bind_files(store.as_ref(), &root, &paths).await;
                let (files, digest) = bound.unwrap();
                payload
                    .fragments
                    .push(fyrr_core::envelope::PreparedFragment {
                        digest,
                        rows: 1,
                        files,
                        lance_fragment: serde_json::Value::Null,
                    });
            }
            let request = publication(&queue, &config, String::new(), envelope);
            let committer = async {
                let write: Write = writes.recv().await.unwrap();
                write.taken.store(begun, Ordering::Release);
                tokio::time::sleep(ANSWER_DEADLINE * 2).await;
                // The committer sees that the request gave up.
                assert!(write.reply.is_closed());
                assert!(write.taken.load(Ordering::Acquire));
            };
            let started = tokio::time::Instant::now();
            let (answer, ()) = tokio::join!(
                async {
                    let answer = request.await;
                    assert_eq!(started.elapsed().as_secs(), ANSWER_DEADLINE.as_secs());
                    answer.map_err(|ApiError(status, code)| (status, code))
                },
                committer
            );
            assert_eq!(answer, Err((503, code)));
            assert_eq!(store.head(&file).await.is_ok(), begun);
        }
    }
}
