use super::*;
use crate::commit::direct::Answer;
use fyrr_core::envelope::PreparedEnvelope;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::oneshot;

/// How long a request waits for its publication before the outcome is unknown.
pub(super) const ANSWER_DEADLINE: Duration = Duration::from_secs(600);

fn api_source() -> SourceConfig {
    SourceConfig {
        id: API_SOURCE_ID.into(),
        provider: "api".into(),
        permissions: PermissionsMode::Sync,
        readers: Vec::new(),
        intervals: SourceIntervals::default(),
        row_error: None,
        retention_days: None,
        pre_index: None,
        scope: Map::new(),
        settings: Map::new(),
    }
}

/// The request's documents as the changes of one envelope, checked as the
/// connector path checks what it quarantines: a request is refused whole. Every
/// document it writes carries `revision`, the request's; the committer sets
/// their order.
#[allow(clippy::too_many_arguments)]
fn changes(
    config: &Config,
    rows: Vec<Upsert>,
    deletes: Vec<String>,
    patches: Patches,
    mut conditions: BTreeMap<String, Filter>,
    filter_writes: Option<FilterWrites>,
    attributes: &[(String, arrow_array::ArrayRef)],
    revision: &str,
) -> Result<Vec<ContentChange>, ApiError> {
    let change = |op, root_id: String| DocumentChange {
        op,
        root_id,
        // A delete states it only once checked: its size never refuses it.
        source_revision: (op == ChangeOp::Upsert).then(|| revision.to_owned()),
        revision_order: Some(i64::MAX),
        expected_prior_revision: None,
        permission_revision: None,
        readers: Vec::new(),
        containers: Vec::new(),
        metadata: None,
        attributes: Vec::new(),
        sections: Vec::new(),
    };
    let mut changes = Vec::with_capacity(rows.len() + deletes.len());
    for row in rows {
        let mut change = change(ChangeOp::Upsert, row.id.clone());
        change.readers = row.readers;
        change.metadata = Some(DocumentMetadata {
            source_uri: row.source_uri.unwrap_or(row.id),
            source_type: row.source_type.unwrap_or_else(|| "api".into()),
            title: None,
            author: row.author,
            team: None,
            project: row.project,
            status: None,
            labels: Vec::new(),
            created_at: None,
            updated_at: row.updated_at,
            connector_map: None,
        });
        change.sections = row.sections;
        changes.push(change);
    }
    changes.extend(deletes.into_iter().map(|id| change(ChangeOp::Delete, id)));
    let source = api_source();
    let mut changes = changes
        .into_iter()
        .map(|change| {
            let judged = Judged::new(config, &source, change);
            match judged.verdict {
                None => {}
                Some("document_oversized") => return Err(ApiError::DOCUMENT_TOO_LARGE),
                Some(_) => return Err(ApiError::DOCUMENT_INVALID),
            }
            let condition = conditions.remove(&judged.change.root_id);
            Ok(ContentChange::Write(judged, condition))
        })
        .collect::<Result<Vec<_>, _>>()?;
    changes.extend(patches.into_iter().map(|(root_id, patch)| {
        let condition = conditions.remove(&root_id);
        ContentChange::Present(EnvelopeDocument {
            pre_index: None,
            root_id,
            intent: DocumentIntent::Patch,
            // The only unchanged observations of this source are its patches.
            source_revision: Some(revision.to_owned()),
            revision_order: Some(i64::MAX),
            expected_prior_revision: None,
            permission_revision: None,
            records: 0,
            patch: Some(Box::new(patch)),
            condition,
        })
    }));
    changes.extend(filter_writes.map(|writes| ContentChange::Where(Box::new(writes))));
    crate::prepare::check_atomic(config, &source, &changes, attributes)?;
    // A delete states it too: its marker tells that this request wrote it.
    // Its verdict stands: a delete's revision is never weighed.
    for change in &mut changes {
        if let ContentChange::Write(Judged { change, .. }, _) = change
            && change.op == ChangeOp::Delete
        {
            change.source_revision = Some(revision.to_owned());
        }
    }
    Ok(changes)
}

/// Every success answer follows what was written being durable.
async fn durable(config: &Config) -> Result<(), ApiError> {
    fyrr_storage::observed_durability(config)?
        .persist()
        .await
        .map_err(|_| ApiError::UNAVAILABLE)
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
    /// How many are patches or have a condition. The committer tests each against
    /// the document as it is then, in the order of publication, and counts it.
    patches: u64,
    guarded_upserts: u64,
    guarded_deletes: u64,
    delete_where: bool,
    patch_where: bool,
}
impl CheckedRequest {
    /// The counts before adding the guarded changes that actually apply.
    fn counts(&self) -> WriteResponse {
        let guarded = self.patches + self.guarded_upserts + self.guarded_deletes;
        WriteResponse {
            upserted: self.upserted - self.guarded_upserts,
            deleted: self.deleted - self.guarded_deletes,
            patched: (self.patches > 0).then_some(0),
            skipped: (guarded > 0).then_some(guarded),
            delete_where_matched: self.delete_where.then_some(0),
            patch_where_matched: self.patch_where.then_some(0),
        }
    }
}

/// The attributes the rows of `body` add to `settings`, those of the namespace
/// `head` serves, with the settings and the body back. An attribute of a row
/// that the namespace does not declare takes the type of its first value; it is
/// added to the schema once the request is checked. A namespace without a
/// publication keeps its schema until it has one. Inferred off the runtime.
async fn added_attributes(
    head: &ServingHead,
    settings: NamespaceSettings,
    body: Payload,
) -> Result<(AttributeSchema, NamespaceSettings, Payload), ApiError> {
    if head.content.is_none() {
        return Ok((AttributeSchema::new(), settings, body));
    }
    let (added, settings, body) = off_runtime(move || {
        let added = inferred_attributes(&body, &settings);
        (added, settings, body)
    })
    .await?;
    Ok((added?, settings, body))
}

/// Checks the rows of `body` against `settings` with the attributes `added`,
/// those of the namespace `head` serves or of the one the request creates. The
/// rows are checked off the runtime: a large body does not hold up the
/// requests beside it.
async fn check(
    process: &Config,
    head: Option<&ServingHead>,
    mut settings: NamespaceSettings,
    added: AttributeSchema,
    body: Payload,
    revision: &str,
) -> Result<CheckedRequest, ApiError> {
    if head.is_none() && settings.embedding.is_none() && body.brings_vectors()? {
        settings.embedding = Some(process.embedding.identity());
    }
    settings.namespace.attributes.extend(added.clone());
    let config = process.with_settings(&settings).ok_or(match head {
        // A namespace with a reranker, which this process cannot reach.
        Some(_) => ApiError::UNAVAILABLE,
        // Only the request asks for one.
        None => WriterError::SettingsInvalid.into(),
    })?;
    // Only an upsert builds a fragment, so only it needs the table's columns.
    let table = head.filter(|_| !body.upserts.0.is_empty());
    let order = attribute_order(&config, table).await?;
    let revision = revision.to_owned();
    off_runtime(move || checked_request(config, settings, added, body, order, &revision)).await?
}

/// `work` on a blocking thread. A panic in it answers as one in the request's
/// task does.
async fn off_runtime<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| ApiError::UNAVAILABLE)
}

/// The rows of `body` checked against `config`, whose attributes are in `order`.
fn checked_request(
    config: Config,
    settings: NamespaceSettings,
    added: AttributeSchema,
    mut body: Payload,
    order: Vec<String>,
    revision: &str,
) -> Result<CheckedRequest, ApiError> {
    let text_key = config
        .namespace
        .settings
        .write_api
        .as_ref()
        .map_or("text", |api| api.text_attribute.as_str());
    let (rows, attributes, patches, conditions) = checked(&mut body, &config, text_key, order)?;
    let filter_writes = checked_filter_writes(&mut body, &config, text_key, revision)?;
    let (upserted, deleted) = (rows.len() as u64, body.deletes.0.len() as u64);
    if upserted + deleted + patches.len() as u64 == 0
        && filter_writes.is_none()
        && body.settings.is_none()
    {
        return Err(ApiError::EMPTY_REQUEST);
    }
    let guarded = |id: &String| u64::from(conditions.contains_key(id));
    Ok(CheckedRequest {
        upserted,
        deleted,
        patches: patches.len() as u64,
        guarded_upserts: rows.iter().map(|row| guarded(&row.id)).sum(),
        guarded_deletes: body.deletes.0.iter().map(guarded).sum(),
        delete_where: filter_writes.as_ref().is_some_and(|w| w.delete.is_some()),
        patch_where: filter_writes.as_ref().is_some_and(|w| w.patch.is_some()),
        changes: changes(
            &config,
            rows,
            body.deletes.0,
            patches,
            conditions,
            filter_writes,
            &attributes,
            revision,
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
    schema: &SchemaAccess,
    request: &CheckedRequest,
    existing: Option<ServingHead>,
) -> Result<ServingHead, ApiError> {
    let config = &request.config;
    let (store, root) = fyrr_storage::namespace_store(config)?;
    match &existing {
        Some(head) => add_inferred(schema, config, head, &request.added).await?,
        None => {
            let mut repeated = false;
            loop {
                match crate::commit::create_with(config, request.settings.clone()).await {
                    // A repeated request finds the namespace, or that its deletion has
                    // ended.
                    Err(WriterError::NamespaceDeleting)
                        if crate::commit::in_use(config).await? =>
                    {
                        return Err(ApiError::UNAVAILABLE);
                    }
                    // What refused it may have been the fence of a deletion that has
                    // ended since.
                    Err(WriterError::NamespaceDeleting) if !repeated => repeated = true,
                    created => break created?,
                }
            }
        }
    }
    let head = fyrr_storage::optional_head(config)
        .await?
        .ok_or(ApiError::UNAVAILABLE)?;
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
    let policy = writable_policy(config, store.as_ref(), &root, &head).await?;
    if policy.settings != request.settings {
        // The request asks for no setting of an existing namespace: another writer
        // service added an attribute since. It is checked again when it is sent again.
        return Err(match existing {
            Some(_) => ApiError::BUSY,
            None => ApiError::NAMESPACE_SETTINGS_FIXED,
        });
    }
    Ok(head)
}

/// Creates or confirms the namespace, writes the request's rows, hands it to the
/// committer and waits for the head to serve it. Returns the request's explicit
/// changes, skips and filter matches.
pub(super) async fn execute(
    config: &Config,
    queue: &UnboundedSender<Write>,
    removals: &Removals,
    mut body: Payload,
    held: super::Admitted,
) -> Result<WriteResponse, ApiError> {
    let super::Admitted {
        key,
        namespace_admin,
        schema,
        batches,
        room,
        gate,
        cache,
        spent,
        turn,
    } = held;
    let large = body.has_large_upsert();
    if large && key.is_none() {
        return Err(ApiError::ROW_TOO_LARGE);
    }
    if key.is_some() && body.settings.is_some() {
        return Err(ApiError::KEY_SCHEMA);
    }
    let requested = match &body.settings {
        None => None,
        Some(raw) if raw.get().len() > SETTINGS_MAX_BYTES => {
            return Err(ApiError::SETTINGS_TOO_LARGE);
        }
        Some(raw) => {
            Some(serde_json::from_str::<Value>(raw.get()).map_err(|_| ApiError::SETTINGS_INVALID)?)
        }
    };
    // In the order of complete requests in its namespace (`accept` waited for the
    // requests before it), the request reads it and decides whether it
    // changes its schema: by its settings, by creating it, or by the
    // attributes its rows add. Such a request prepares alone, after every
    // request before it has written its rows, as under the slot; the others
    // share the gate. Nothing else can change the namespace in this process
    // between its read and its turn alone.
    let shared_turn = gate.clone().read_owned().await;
    let (existing, settings) = resolve_namespace(config, requested.as_ref()).await?;
    let retry = if let Some((subject, key, payload)) = key {
        let (head, _) = existing
            .as_ref()
            .filter(|(h, _)| h.content.is_some())
            .ok_or(ApiError::KEY_INVALID)?;
        let retry = Retry::bind(head, &subject, &key, payload, large && namespace_admin)?;
        if let Some(receipt) = retry.lookup(head)? {
            drop((turn, shared_turn, room, body));
            durable(config).await?;
            return Ok(receipt);
        }
        // An existing receipt needs only the usual write permission.
        // A new large write also needs namespace admin on this attempt.
        if large && !namespace_admin {
            return Err(ApiError::ROW_TOO_LARGE);
        }
        Some(retry)
    } else {
        None
    };
    if let Some((head, _)) = &existing {
        crate::io::check_hashing_key(config, head.hashing_key_mac.as_deref())?;
    }
    let (changes_schema, added, settings) = match &existing {
        // A stored answer is readable while frozen. Refuse all new writes
        // before embedding, and check again under the lease.
        Some((_, policy)) if policy.read_only => return Err(WriterError::NamespaceReadOnly.into()),
        None => (true, AttributeSchema::new(), settings),
        Some((_, policy)) if settings != policy.settings => {
            (true, AttributeSchema::new(), settings)
        }
        Some((head, _)) => {
            let (added, settings, back) = added_attributes(head, settings, body).await?;
            body = back;
            (!added.is_empty(), added, settings)
        }
    };
    if changes_schema && retry.is_some() {
        return Err(ApiError::KEY_SCHEMA);
    }
    // A legacy key can replay a receipt but has no publication to
    // compare. Filters would also touch documents outside the request.
    if large
        && (retry.as_ref().is_none_or(|r| r.issued.is_none())
            || body.delete_where.is_some()
            || body.patch_where.is_some())
    {
        return Err(ApiError::ROW_TOO_LARGE);
    }
    let (shared, alone) = if changes_schema {
        drop(shared_turn);
        (None, Some(gate.clone().write_owned().await))
    } else {
        (Some(shared_turn), None)
    };
    turn.decided();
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
            return Err(ApiError::SCHEMA_CHANGE_WITH_ROWS);
        }
        // The change is made again under the lease, to the settings it finds
        // there.
        turn.touches(super::order::Touches::All)?;
        change_schema_waiting(&schema, config, &head.incarnation, |current| {
            changed_schema(current, requested.as_ref())
        })
        .await?;
        return Ok(WriteResponse {
            upserted: 0,
            deleted: 0,
            patched: None,
            skipped: None,
            delete_where_matched: None,
            patch_where_matched: None,
        });
    }
    let existing = existing.map(|(head, _)| head);
    // What the request touches, once its rows are checked: a request that
    // arrived after it and touches the same is published after it.
    let anything = existing.is_none() || requested.is_some() || !added.is_empty();
    // The write's ID, and with it the revision every document it writes
    // carries, so that its rows are checked with the revision they are written with.
    let envelope_id = new_id()?;
    let revision = format!("rev-{}", &envelope_id[4..20]);
    let mut request = check(config, existing.as_ref(), settings, added, body, &revision).await?;
    turn.touches(touches(anything, &request.changes))?;
    // Other requests prepare meanwhile: the cache is this request's only
    // while it embeds.
    let mut embedding = WriterEmbedding::open_shared(&request.config, API_SOURCE_ID, cache, spent)?;
    let head = match existing {
        Some(head) if request.added.is_empty() => head,
        existing => {
            // A request that creates the namespace or adds attributes embeds its
            // texts before it publishes that: one whose texts cannot be embedded
            // (its spend refused, the provider failing) publishes nothing. Its
            // rows then take these vectors: no call follows the publication.
            let calls = crate::prepare::texts_to_embed(
                &request.config,
                &request.changes,
                &request.attributes,
            )?;
            embedding.embed_ahead(&calls).await?;
            publish_settings(&schema, &request, existing).await?
        }
    };
    let changes = std::mem::take(&mut request.changes);
    let attributes = std::mem::take(&mut request.attributes);
    let config = &request.config;
    // A versioned delete can precede the first upsert. Other conditions
    // on deletes, patches and filters alone have nothing to change.
    // Both filters share one change.
    let filtered = u64::from(request.delete_where || request.patch_where);
    let skippable = request.patches + request.guarded_deletes + filtered;
    let records_delete = |change: &ContentChange| match change {
        ContentChange::Write(_, Some(test)) => crate::apply::records_delete(config, test),
        _ => false,
    };
    if changes.is_empty()
        || (head.content.is_none()
            && skippable == changes.len() as u64
            && !changes.iter().any(records_delete))
    {
        durable(config).await?;
        return Ok(request.counts());
    }
    let staged = Arc::<Staged>::default();
    let published = async {
        let (envelope, rows) = crate::prepare::atomic(
            config,
            &api_source(),
            envelope_id,
            changes,
            &mut embedding,
            &attributes,
            (&staged, batches),
        )
        .await?;
        drop(attributes);
        // Before the publication: a request that waits for it holds nothing
        // that another one needs to prepare.
        embedding.release();
        drop((room, shared, alone));
        publish(
            queue,
            config,
            head.incarnation,
            envelope,
            rows,
            turn,
            (retry, request.counts()),
        )
        .await
    }
    .await;
    let answer = settle(removals, config, published, staged)?;
    durable(config).await?;
    Ok(answer.response)
}

/// What a request with `changes` touches: their documents, or anything when
/// `anything` or one of them is a filter write.
fn touches(anything: bool, changes: &[ContentChange]) -> super::order::Touches {
    use super::order::Touches;
    if anything {
        return Touches::All;
    }
    let mut documents = std::collections::BTreeSet::new();
    for change in changes {
        match change {
            ContentChange::Write(judged, _) => documents.insert(judged.change.root_id.clone()),
            ContentChange::Present(document) => documents.insert(document.root_id.clone()),
            ContentChange::Where(_) => return Touches::All,
        };
    }
    Touches::Documents(documents)
}

/// The ID of a write, which no other has.
pub(super) fn new_id() -> Result<String> {
    let mut id = [0; 16];
    ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut id)
        .map_err(|_| WriterError::RuntimeUnavailable)?;
    Ok(format!("env-{}", hex::encode(id)))
}

/// Removes the data files of a write that failed, unless it is not known to be
/// unpublished.
fn settle(
    removals: &Removals,
    config: &Config,
    published: Result<Answer, ApiError>,
    staged: Arc<Staged>,
) -> Result<Answer, ApiError> {
    if !staged.is_empty()
        && match &published {
            Ok(answer) => answer.replayed,
            Err(error) => *error != ApiError::OUTCOME_UNKNOWN,
        }
    {
        removals.spawn(config.clone(), staged);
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
    rows: Option<crate::prepare::QueuedRows>,
    turn: super::order::Turn,
    (retry, counts): (Option<Retry>, WriteResponse),
) -> Result<Answer, ApiError> {
    let taken = Arc::new(AtomicBool::new(false));
    let (reply, answer) = oneshot::channel();
    let write = Write {
        retry,
        counts,
        namespace: config.namespace.name.clone(),
        incarnation,
        envelope,
        rows,
        taken: taken.clone(),
        passed: false,
        reply,
        ticket: None,
    };
    // After the requests that arrived before it and touch what it touches.
    let sent = turn.publish(|| queue.send(write).is_ok()).await;
    if !sent {
        return Err(ApiError::UNAVAILABLE);
    }
    let waited = tokio::time::timeout(ANSWER_DEADLINE, answer).await;
    match waited {
        Ok(Ok(published)) => published,
        _ if taken.swap(true, Ordering::AcqRel) => Err(ApiError::OUTCOME_UNKNOWN),
        Ok(Err(_)) => Err(ApiError::UNAVAILABLE),
        Err(_) => Err(ApiError::BUSY),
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
            let envelope = crate::commit::direct::tests::envelope(&config);
            let (store, root) = fyrr_storage::namespace_store(&config).unwrap();
            let file =
                object_store::path::Path::from(format!("{root}/dataset.lance/data/rows.lance"));
            store.put(&file, "rows".into()).await.unwrap();
            let staged = Arc::<Staged>::default();
            staged.add(["rows.lance"].into_iter());
            let removals = Removals::default();
            let request = async {
                let turn = Arc::<super::super::order::Order>::default().arrive("deadline");
                let published = publish(
                    &queue,
                    &config,
                    String::new(),
                    envelope,
                    None,
                    turn,
                    (None, WriteResponse::default()),
                )
                .await;
                settle(&removals, &config, published, staged)
            };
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
            removals.finish().await;
            assert_eq!(store.head(&file).await.is_ok(), begun);
        }
    }

    /// A request adds an attribute after another writer service added one of its
    /// own: it asked for no setting, so it is `busy` once and then goes through.
    #[tokio::test]
    async fn an_attribute_that_another_service_added_is_no_refusal() {
        let (mut config, root) = crate::lease::tests::local_config("schema-race");
        config.namespace.settings.write_api =
            Some(serde_json::from_value(serde_json::json!({"open": true})).unwrap());
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        crate::commit::create(&config).await.unwrap();
        let head = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        let (writes, mut queue) = crate::commit::Queue::new();
        let (write, _reply) = crate::commit::direct::tests::write(&config, &head.incarnation);
        assert!(writes.send(write).is_ok());
        let stop = std::sync::atomic::AtomicBool::new(false);
        crate::commit::direct(&config, &mut queue, false, &stop, &|| false)
            .await
            .unwrap();
        let schema = SchemaAccess {
            scheduler: crate::scheduler::Scheduler::new("schema-race"),
            stop: Default::default(),
        };
        let mut answers = Vec::new();
        for other in ["tag", "title"] {
            let answer = async {
                let (existing, settings) = resolve_namespace(&config, None).await?;
                let head = existing.ok_or(ApiError::UNAVAILABLE)?.0;
                let body = parsed(
                    br#"{"upserts":[{"id":"a","text":"text","title":"title"}]}"#,
                    true,
                )?;
                let (added, settings, body) = added_attributes(&head, settings, body).await?;
                let request = check(&config, Some(&head), settings, added, body, "rev-a").await?;
                let theirs = [(
                    other.to_owned(),
                    fyrr_core::attributes::AttributeType::String,
                )]
                .into();
                add_inferred(&schema, &config, &head, &theirs).await?;
                publish_settings(&schema, &request, Some(head)).await
            };
            answers.push(
                answer
                    .await
                    .map(drop)
                    .map_err(|ApiError(status, code)| (status, code)),
            );
        }
        assert_eq!(answers, [Err((503, "busy")), Ok(())]);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// The rows of a large body are checked off the runtime: a task beside the
    /// check, on a runtime of one worker, is not held up by it.
    #[test]
    fn a_large_body_is_checked_without_holding_up_the_runtime() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (_, root) = crate::lease::tests::local_config("stall");
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='stall'\n[namespace.write_api]\nopen=true\n\
             [namespace.attributes]\ntitle='string'\nprice='int'\n\
             [storage]\nuri='file://{}'\n[embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
            root.display()
        ))
        .unwrap()
        .config;
        let settings = config.namespace_settings();
        const ROWS: usize = 20_000;
        let rows = (0..ROWS)
            .map(|n| {
                format!(
                    r#"{{"id":"d{n}","text":"text {n} {}","title":"t{n}","price":{n}}}"#,
                    "w ".repeat(50)
                )
            })
            .collect::<Vec<_>>();
        let body = parsed(
            format!(r#"{{"upserts":[{}]}}"#, rows.join(",")).as_bytes(),
            true,
        )
        .map_err(|ApiError(status, code)| (status, code))
        .unwrap();
        // A namespace with no publication yet: nothing is inferred and no
        // table is read, so the time is the check's.
        let mut head: ServingHead = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        head.namespace = "stall".into();
        head.content = None;
        let (gap, took, checked) = runtime.block_on(async move {
            let stop = Arc::new(AtomicBool::new(false));
            let ticker = tokio::spawn({
                let stop = stop.clone();
                async move {
                    let mut longest = Duration::ZERO;
                    let mut last = std::time::Instant::now();
                    while !stop.load(Ordering::Acquire) {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                        let now = std::time::Instant::now();
                        longest = longest.max(now - last);
                        last = now;
                    }
                    longest
                }
            });
            tokio::time::sleep(Duration::from_millis(50)).await;
            let began = std::time::Instant::now();
            let checked = tokio::spawn(async move {
                check(
                    &config,
                    Some(&head),
                    settings,
                    AttributeSchema::new(),
                    body,
                    "rev-0",
                )
                .await
                .map(|request| request.upserted)
                .map_err(|ApiError(status, code)| (status, code))
            })
            .await
            .unwrap();
            let took = began.elapsed();
            stop.store(true, Ordering::Release);
            (ticker.await.unwrap(), took, checked)
        });
        assert_eq!(checked, Ok(ROWS as u64));
        // A check on the runtime stalls it for as long as the check runs,
        // 0.56 to 1.2 s unloaded; off it the longest gap is about 13 ms. A
        // loaded host slows the check and the ticker alike, so the bound is
        // half the check's own time, measured here, not a fixed one.
        assert!(
            gap < took / 2,
            "the runtime stalled {gap:?} of a check that took {took:?}"
        );
    }
}

#[cfg(test)]
#[path = "rows_tests.rs"]
mod rows_tests;
