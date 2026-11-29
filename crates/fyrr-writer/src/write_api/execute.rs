use super::*;

/// How long a request waits for its publication before the outcome is unknown.
const ANSWER_DEADLINE: Duration = Duration::from_secs(600);
/// How often a waiting request looks at the published history again, and asks
/// the committer for a round when its envelope is not in it.
const RECHECK: Duration = Duration::from_millis(500);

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
/// rows of `source` carry the revision of the envelope. A patch or a condition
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

/// Creates or confirms the namespace, prepares the request's envelope and
/// waits for the head to serve it. Returns the answer: the rows upserted and
/// deleted, and with patches the ones patched and the ones skipped because
/// their document is not there.
pub(super) async fn execute(
    config: &Config,
    commits: &Commits,
    mut body: Payload,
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
    let (store, root) = fyrr_reader::storage::namespace_store(config)?;
    let existing = match fyrr_reader::storage::optional_head(config).await? {
        Some(head) => {
            let policy: PolicyArtifact =
                fyrr_reader::storage::artifact(store.as_ref(), &root, &head.policy).await?;
            Some((head, policy))
        }
        None => None,
    };
    // The settings the request is checked against: the namespace's with the
    // schema the request asks for, or those the request would create it with.
    // Nothing is created or changed by a refused request.
    let mut settings = match &existing {
        Some((_, policy)) => {
            if policy.settings.namespace.write_api.is_none() {
                return Err(ApiError(409, "namespace_not_writable"));
            }
            changed_schema(&policy.settings, requested.as_ref())?
        }
        None => {
            let settings = laid_over(
                &crate::commit::namespace_settings(config),
                requested.as_ref(),
            )?;
            // The settings of a new namespace are held to the bounds of a
            // configuration before anything is built from them; `id` is the key
            // of a row in the request.
            if settings.validate().is_err()
                || settings.namespace.attributes.contains_key("id")
                || settings.namespace.vectors.contains_key("id")
                || settings
                    .namespace
                    .write_api
                    .as_ref()
                    .is_some_and(|api| api.text_attribute == "id")
            {
                return Err(ApiError(400, "settings_invalid"));
            }
            settings
        }
    };
    if settings.namespace.write_api.is_none() {
        return Err(ApiError(409, "namespace_not_writable"));
    }
    // Refused before anything is embedded or written. The envelope is checked
    // again, under the cursor lease, as it becomes durable.
    if existing
        .as_ref()
        .is_some_and(|(_, policy)| policy.read_only)
    {
        return Err(ApiError(409, "namespace_read_only"));
    }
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
    // An attribute of a row that the namespace does not declare takes the type
    // of its first value; it is added to the schema once the request is checked.
    // A namespace without a publication keeps its schema until it has one.
    let added = match &existing {
        Some((head, _)) if head.content.is_some() => inferred_attributes(&body, &settings)?,
        _ => AttributeSchema::new(),
    };
    settings.namespace.attributes.extend(added.clone());
    let process = config;
    let config = config
        .with_settings(&settings)
        .ok_or(ApiError(503, "unavailable"))?;
    let text_key = config
        .namespace
        .settings
        .write_api
        .as_ref()
        .map_or("text", |api| api.text_attribute.as_str());
    // Only an upsert builds a fragment, so only it needs the table's columns.
    let order = attribute_order(
        &config,
        existing
            .as_ref()
            .map(|(head, _)| head)
            .filter(|_| !body.upserts.0.is_empty()),
    )
    .await?;
    let predicted = (!body.upserts.0.is_empty()).then(|| order.clone());
    let (rows, attributes, patches, conditions) = checked(&mut body, &config, text_key, order)?;
    let filter_writes = checked_filter_writes(&mut body, &config, text_key)?;
    let (upserted, deleted) = (rows.len() as u64, body.deletes.0.len() as u64);
    if upserted + deleted + patches.len() as u64 == 0
        && filter_writes.is_none()
        && requested.is_none()
    {
        return Err(ApiError(400, "empty_request"));
    }
    // Every patch is in the envelope: the committer applies it, in the order
    // of publication, to a document that exists then, and skips it otherwise.
    let patch_ids: Vec<_> = patches.iter().map(|(id, _)| id.clone()).collect();
    // So is every change with a condition, which the committer tests against the
    // document as it is then.
    let ids_with_condition = |ids: Vec<&String>| -> Vec<String> {
        ids.into_iter()
            .filter(|id| conditions.contains_key(*id))
            .cloned()
            .collect()
    };
    let guarded_upserts = ids_with_condition(rows.iter().map(|row| &row.id).collect());
    let guarded_deletes = ids_with_condition(body.deletes.0.iter().collect());
    let guarded = patch_ids.len() + guarded_upserts.len() + guarded_deletes.len();
    let filtered = usize::from(filter_writes.is_some());
    let changes = changes(
        &config,
        rows,
        body.deletes.0,
        patches,
        conditions,
        filter_writes,
        &attributes,
    )?;
    let mut answer = WriteResponse {
        upserted,
        deleted,
        patched: None,
        skipped: None,
    };
    // The inferred attributes are published, under the lease, before the rows
    // that hold them are prepared: the column is there, null for every older
    // row, when the envelope is applied.
    let existing = match existing {
        Some((head, _)) if !added.is_empty() => {
            Some(add_inferred(process, &config, &head, &added, predicted.as_deref()).await?)
        }
        other => other,
    };
    let (head, served) = match existing {
        Some(existing) => existing,
        None => {
            leftovers(store.as_ref(), &root).await?;
            crate::commit::create_with(&config, settings.clone()).await?;
            let head = fyrr_reader::storage::optional_head(&config)
                .await?
                .ok_or(ApiError(503, "unavailable"))?;
            // The policy that is served decides, also when another creation won.
            let policy: PolicyArtifact =
                fyrr_reader::storage::artifact(store.as_ref(), &root, &head.policy).await?;
            (head, policy)
        }
    };
    if served.settings.namespace.write_api.is_none() {
        return Err(ApiError(409, "namespace_not_writable"));
    }
    if served.settings != settings {
        return Err(ApiError(409, "namespace_settings_fixed"));
    }
    // Patches, filters and deletes with a condition alone, with no document
    // published and no envelope waiting that could create one, change nothing:
    // there is nothing to publish.
    let only_skipped = (guarded > 0 || filtered > 0)
        && patch_ids.len() + guarded_deletes.len() + filtered == changes.len();
    if changes.is_empty()
        || (only_skipped
            && head.content.is_none()
            && crate::commit::pending(&config, &head).await?.is_empty())
    {
        durable(&config).await?;
        if only_skipped {
            answer.upserted = 0;
            answer.deleted = 0;
            answer.patched = (!patch_ids.is_empty()).then_some(0);
            if guarded > 0 {
                answer.skipped = Some(guarded as u64);
            }
        }
        return Ok(answer);
    }
    let mut done = commits.done.subscribe();
    let (id, revision) = prepare(&config, &head, changes, attributes, slot).await?;
    let _waiting = commits.wait(&config.namespace.name);
    commits.requested.notify_one();
    let deadline = tokio::time::Instant::now() + ANSWER_DEADLINE;
    loop {
        // The published history decides, the refusal first. A refusal is
        // published only with the head that carries it.
        let current = fyrr_reader::storage::optional_head(&config).await;
        if let Ok(Some(current)) = current
            && let Ok(resolved) = crate::commit::resolved(&config, &current).await
        {
            if resolved.rejected(&id) {
                return Err(ApiError(409, "rejected"));
            }
            if resolved.applied(&id) {
                durable(&config).await?;
                if guarded > 0 {
                    // What the committer did, counted in what it published.
                    let dataset = fyrr_reader::storage::pinned(&config, &current).await?;
                    let patched = committed(&dataset, API_SOURCE_ID, &patch_ids, &revision).await?;
                    let upserts =
                        committed(&dataset, API_SOURCE_ID, &guarded_upserts, &revision).await?;
                    let state = crate::apply::state_source(API_SOURCE_ID);
                    let deletes = committed(&dataset, &state, &guarded_deletes, &revision).await?;
                    answer.upserted = upserted - guarded_upserts.len() as u64 + upserts;
                    answer.deleted = deleted - guarded_deletes.len() as u64 + deletes;
                    answer.patched = (!patch_ids.is_empty()).then_some(patched);
                    answer.skipped = Some(guarded as u64 - patched - upserts - deletes);
                }
                return Ok(answer);
            }
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            // The envelope is durable: the committer may still publish it.
            return Err(ApiError(503, "outcome_unknown"));
        }
        commits.requested.notify_one();
        let _ = tokio::time::timeout(RECHECK.min(deadline - now), done.changed()).await;
    }
}

/// Writes the request's envelope under the source's cursor lease and returns
/// its ID and the revision of its documents. The slot is released when the
/// envelope is durable.
async fn prepare(
    config: &Config,
    head: &fyrr_core::publication::ServingHead,
    changes: Vec<ContentChange>,
    attributes: Vec<(String, ArrayRef)>,
    slot: OwnedMutexGuard<()>,
) -> Result<(String, String), ApiError> {
    let lease = CursorLease::acquire(config, API_SOURCE_ID, SyncKind::Content).await?;
    let renewal = lease.keepalive();
    let result = write_envelope(config, head, &lease, changes, attributes).await;
    let stopped = renewal.stop().await;
    let released = lease.release().await;
    drop(slot);
    let written = result?;
    stopped?;
    released?;
    Ok(written)
}

async fn write_envelope(
    config: &Config,
    head: &fyrr_core::publication::ServingHead,
    lease: &CursorLease,
    mut changes: Vec<ContentChange>,
    attributes: Vec<(String, ArrayRef)>,
) -> Result<(String, String), ApiError> {
    let mut state = lease.state().await?;
    // The namespace the request was checked against is the one it is written
    // into: another may have taken its place since.
    if fyrr_reader::storage::optional_head(config)
        .await?
        .is_none_or(|current| current.incarnation != head.incarnation)
    {
        return Err(ApiError(409, "namespace_changed"));
    }
    // An envelope that a crash left before the cursor confirmed it is not on
    // the chain: the next one takes its sequence under a new lease generation.
    let sequence = state
        .sequence
        .checked_add(1)
        .ok_or(WriterError::CursorSequenceOverflow)?;
    // Every revision of the source is newer than the one before it.
    let revision = i64::try_from(sequence).map_err(|_| WriterError::CursorSequenceOverflow)?;
    for change in &mut changes {
        match change {
            ContentChange::Write(change, _) => {
                change.revision_order = Some(revision);
                // A delete states it too: its marker tells that this request wrote it.
                change.source_revision = Some(format!("rev-{sequence}"));
            }
            ContentChange::Where(writes) => {
                writes.revision_order = revision;
                writes.source_revision = format!("rev-{sequence}");
            }
            // The only unchanged observations of this source are its patches.
            ContentChange::Present(document) => {
                document.revision_order = Some(revision);
                document.source_revision = Some(format!("rev-{sequence}"));
            }
        }
    }
    let batch = ConnectorBatch {
        schema_version: CONNECTOR_CONTRACT_VERSION,
        source_id: API_SOURCE_ID.into(),
        kind: SyncKind::Content,
        cursor: CursorStep {
            start: None,
            end: "api".into(),
        },
        body: BatchBody::DocumentChanges {
            changes: Vec::new(),
        },
    };
    let base = head.content.as_ref().map(|p| BaseHead {
        content_publication_id: p.publication_id.clone(),
        content_sequence: p.sequence,
        lance_version: p.lance_version,
    });
    let mut embedding = WriterEmbedding::open(config, API_SOURCE_ID).await?;
    crate::prepare::atomic(
        config,
        &api_source(),
        &batch,
        changes,
        &mut state,
        lease,
        base,
        &mut embedding,
        attributes,
    )
    .await?;
    let id = state.last.ok_or(WriterError::EnvelopeInvalid)?.id;
    Ok((id, format!("rev-{sequence}")))
}
