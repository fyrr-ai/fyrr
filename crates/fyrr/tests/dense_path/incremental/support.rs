//! Helpers that the cases of several incremental modules share.
use super::*;

/// Writes `count` content envelopes of the epoch `epoch`, one document each.
pub(super) fn sync_envelopes(worker: &Path, root: &Path, epoch: &str, count: usize) {
    let content: Vec<_> = (0..count)
        .map(|n| json!([doc(&format!("{epoch}-{n}"), "r1", "fixture document 2")]))
        .collect();
    input(root, json!({"epoch": epoch, "content": content}));
    worker_sync(worker, &["incremental", "--kind", "content"]);
}

/// The objects of the envelope log of the namespace of `config`.
pub(super) async fn envelope_objects_of(
    config: &fyrr_core::config::Config,
) -> Vec<object_store::ObjectMeta> {
    fyrr_writer::commit::envelope_objects(config).await.unwrap()
}

/// The envelope sequences of the source that each publication took, oldest first.
pub(super) async fn taken_sequences(config: &Path) -> Vec<Vec<u64>> {
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, root) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = publication(config).await.0.content.unwrap();
    let mut history: Vec<_> =
        fyrr_reader::storage::manifest_chain(store, root, Some(head.manifest))
            .try_collect()
            .await
            .unwrap();
    history.reverse();
    history
        .into_iter()
        .map(|manifest| {
            (manifest.envelope_ids.iter())
                .filter_map(|id| fyrr_core::envelope::chain_position(id))
                .filter(|at| at.source_id == "incremental")
                .map(|at| at.sequence)
                .collect()
        })
        .collect()
}

/// The stored cursor of the `incremental` source's `kind`.
pub(super) async fn cursor_of(config: &Path, kind: SyncKind) -> fyrr_core::connector::CursorState {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    fyrr_reader::storage::read_contract(
        store.as_ref(),
        &ns.join("cursors")
            .join(format!("incremental-{}.json", kind.as_str())),
    )
    .await
    .unwrap()
}

/// The permission envelopes of the `incremental` source, oldest first.
pub(super) async fn permission_envelopes(config: &Path) -> Vec<PreparedEnvelope> {
    let mut found: Vec<_> = envelopes(config)
        .await
        .into_iter()
        .map(|(_, envelope)| envelope)
        .filter(|e| e.source_id == "incremental" && e.kind == SyncKind::Permissions)
        .collect();
    found.sort_by_key(|e| (e.sequence, e.lease_generation));
    found
}

/// A permission envelope put as a worker would put it, but that no cursor
/// confirmed: `previous` and `lease_generation` as given, the roots in
/// `documents` revoked (no readers) under `revision`. Without
/// `lease_generation` it is one written before permissions envelopes were chained.
pub(super) async fn put_permission_envelope(
    config: &Path,
    sequence: u64,
    previous: Option<String>,
    lease_generation: u64,
    documents: &[(&str, &str)],
) -> PreparedEnvelope {
    let documents = documents
        .iter()
        .map(
            |(root, revision)| fyrr_core::connector::DocumentPermission {
                root_id: (*root).into(),
                permission_revision: (*revision).into(),
                readers: Vec::new(),
                containers: Vec::new(),
            },
        )
        .collect();
    put_envelope_of(config, sequence, previous, lease_generation, documents).await
}

/// The same with the documents as they are.
pub(super) async fn put_envelope_of(
    config: &Path,
    sequence: u64,
    previous: Option<String>,
    lease_generation: u64,
    documents: Vec<fyrr_core::connector::DocumentPermission>,
) -> PreparedEnvelope {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut envelope: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
        "../../../../../fixtures/contracts/prepared-envelope/permissions.json"
    ))
    .unwrap();
    envelope.namespace.clone_from(&loaded.config.namespace.name);
    envelope.source_id = "incremental".into();
    envelope.rejection_generation = 0;
    envelope.cursor.start = None;
    envelope.sequence = sequence;
    envelope.created_at = fyrr_core::clock::now();
    envelope.previous = previous;
    envelope.lease_generation = lease_generation;
    envelope.advances_cursor = true;
    let EnvelopePayload::Permissions(payload) = &mut envelope.payload else {
        unreachable!()
    };
    payload.complete_read = true;
    payload.documents = documents;
    envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
        &envelope.namespace,
        &envelope.source_id,
        envelope.kind,
        envelope.sequence,
        envelope.rejection_generation,
        envelope.cursor.start.as_deref(),
        envelope.lease_generation,
    );
    store
        .put(
            &ns.join("envelopes")
                .join(format!("{}.json", envelope.envelope_id)),
            write_contract(&envelope).into(),
        )
        .await
        .unwrap();
    envelope
}

/// Whether the committer applied or rejected `id`: a kept publication lists what it
/// applied, and what is taken and has a marker is rejected. A dead one is neither.
pub(super) async fn resolved(config: &Path, id: &str) -> (bool, bool) {
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let manifest = head
        .content
        .as_ref()
        .map(|content| content.manifest.clone());
    let chain = fyrr_reader::storage::manifest_chain(store.clone(), ns.clone(), manifest);
    let manifests: Vec<_> = chain.try_collect().await.unwrap();
    let listed = |m: &ContentManifest| m.envelope_ids.iter().any(|listed| listed == id);
    if manifests.iter().any(listed) {
        return (true, false);
    }
    let taken = fyrr_writer::commit::taken(&loaded.config, &head).await;
    let marker = ns.join("rejections").join(format!("{id}.json"));
    (
        false,
        taken.unwrap().contains(id) && store.head(&marker).await.is_ok(),
    )
}

/// The shape of each permissions envelope of `parts`: its roots, whether it
/// ends the read, and whether it moves the connector cursor.
pub(super) fn part_shape(parts: &[PreparedEnvelope]) -> Vec<(usize, bool, bool)> {
    parts
        .iter()
        .map(|e| match &e.payload {
            EnvelopePayload::Permissions(p) => (
                p.documents.len() + p.container_grants.len(),
                p.complete_read,
                e.advances_cursor,
            ),
            _ => unreachable!(),
        })
        .collect()
}

/// The revision of each row of `root`.
pub(super) fn revisions(batch: &arrow_array::RecordBatch, root: &str) -> Vec<String> {
    let revisions = batch
        .column_by_name("source_revision")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    roots(batch)
        .iter()
        .enumerate()
        .filter(|(_, id)| *id == root)
        .map(|(row, _)| revisions.value(row).to_owned())
        .collect()
}

/// The configuration of `configs` with an envelope and a group of `limit`.
pub(super) fn equal_limits(configs: &[&PathBuf], limit: &str) {
    for config in configs {
        let text = std::fs::read_to_string(config).unwrap().replace_exactly(
            "[reader]",
            &format!(
                "[writer]\ndocument_max_bytes='8KiB'\n[writer.commit]\ngroup_max_bytes='{limit}'\n[reader]"
            ),
            1,
        );
        std::fs::write(config, text).unwrap();
    }
}

/// The requests of `rounds` commits of `commit` that write to storage, before the
/// first publication.
pub(super) fn observed_writes(commit: &Path, rounds: usize) -> Vec<String> {
    let (proxied, requests, _proxy) = observed(commit);
    for _ in 0..rounds {
        let receipt = publish(&proxied);
        assert!(receipt["publication_id"].is_null(), "{receipt}");
    }
    let mut writes = requests.lock().unwrap().clone();
    writes.retain(|request| writes_storage(request));
    writes
}

/// The configuration `commit` behind an observer between the committer and its
/// storage, and the requests that the observer sees.
pub(super) fn observed(
    commit: &Path,
) -> (
    PathBuf,
    std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    super::boundary::ProxyGuard,
) {
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let hook: super::boundary::BoundaryHook = Arc::new(move |request, _, after| {
        let line = request.lines().next().unwrap_or_default();
        if !after {
            seen.lock().unwrap().push(line.to_owned());
        }
        false
    });
    let (proxy, guard) = super::boundary::proxy_at_boundary(
        endpoint.clone(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    (super::boundary::proxied(commit, &proxy), requests, guard)
}

/// The groups of one row, and envelopes of one, that the cases here commit with.
pub(super) fn one_row_groups(commit: &Path) {
    let config = std::fs::read_to_string(commit).unwrap().replace_exactly(
        "[reader]",
        "# fyrr-test-group-rows = 1\n[reader]",
        1,
    );
    std::fs::write(commit, config).unwrap();
}

/// Adds `id`, a source as `incremental` is, to the worker's configuration.
pub(super) fn add_source(worker: &Path, id: &str) {
    let config = std::fs::read_to_string(worker).unwrap();
    let source = config
        .split("[[sources]]")
        .find(|s| s.contains("id='incremental'"))
        .unwrap()
        .replace_exactly("id='incremental'", &format!("id='{id}'"), 1);
    std::fs::write(worker, format!("{config}\n[[sources]]{source}")).unwrap();
}

/// The envelopes that wait at `config`, in sequence order.
pub(super) async fn pending_envelopes(config: &Path) -> Vec<PreparedEnvelope> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let mut found = fyrr_writer::commit::pending(&loaded.config, &head)
        .await
        .unwrap();
    found.sort_by_key(|e| e.sequence);
    found
}

/// Makes `envelope`, stored at `config`, older than the age of an envelope.
pub(super) async fn expire(config: &Path, envelope: &PreparedEnvelope) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut aged = envelope.clone();
    aged.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", aged.envelope_id));
    store
        .put(&path, write_contract(&aged).into())
        .await
        .unwrap();
}

/// The cursor of the `incremental` source's `kind`, changed by `change` and
/// written back as it was before a worker held it.
pub(super) async fn change_cursor(
    config: &Path,
    kind: SyncKind,
    change: impl FnOnce(&mut fyrr_core::connector::CursorState),
) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("cursors")
        .join(format!("incremental-{}.json", kind.as_str()));
    let mut state = cursor_of(config, kind).await;
    change(&mut state);
    store
        .put(&path, write_contract(&state).into())
        .await
        .unwrap();
}

/// `id` as old as `days`.
pub(super) async fn age(config: &Path, id: &str, days: i64) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, _) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let (path, mut envelope) = envelopes(config)
        .await
        .into_iter()
        .find(|(_, e)| e.envelope_id == id)
        .unwrap();
    envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(days);
    store
        .put(&path, write_contract(&envelope).into())
        .await
        .unwrap();
}

/// The envelopes of the sources other than `incremental` are removed from the
/// log of a namespace that has no publication, which leaves it one source.
pub(super) async fn drop_other_sources(config: &Path) {
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let listed: Vec<_> = store
        .list(Some(&ns.clone().join("envelopes")))
        .try_collect()
        .await
        .unwrap();
    for object in listed {
        let envelope: PreparedEnvelope =
            fyrr_reader::storage::read_contract(store.as_ref(), &object.location)
                .await
                .unwrap();
        if envelope.source_id != "incremental" {
            store.delete(&object.location).await.unwrap();
        }
    }
    // The cursors that confirmed them go too: their chains are whole, and empty.
    for source in ["allowed", "denied"] {
        for kind in ["content", "permissions", "members", "reconcile"] {
            let path = ns
                .clone()
                .join("cursors")
                .join(format!("{source}-{kind}.json"));
            let _ = store.delete(&path).await;
        }
    }
}

/// The rejection marker of `envelope`, as a committer writes it.
pub(super) async fn put_marker(config: &Path, envelope: &PreparedEnvelope) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let marker = fyrr_core::envelope::RejectionMarker {
        schema_version: fyrr_core::envelope::ENVELOPE_CONTRACT_VERSION,
        envelope_id: envelope.envelope_id.clone(),
        source_id: envelope.source_id.clone(),
        kind: envelope.kind,
        sequence: envelope.sequence,
        rejection_generation: envelope.rejection_generation,
        start_cursor: envelope.cursor.start.clone(),
        reason: "authorization_rewind_required".into(),
    };
    store
        .put(
            &ns.join("rejections")
                .join(format!("{}.json", envelope.envelope_id)),
            write_contract(&marker).into(),
        )
        .await
        .unwrap();
}

/// Every link that a cursor confirmed is taken once or waits, and the watermarks
/// tell which: what is at or below one was applied by the publication that first
/// had it there, and by no other, or the head names that it was refused; nothing
/// above it was, and no commit is to take anything below. What a retired source
/// left is refused, named or not.
pub(super) async fn assert_prefixes(config: &Path) {
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let served = fyrr_writer::commit::taken(&loaded.config, &head)
        .await
        .unwrap();
    let waiting: BTreeSet<_> = fyrr_writer::commit::pending(&loaded.config, &head)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.envelope_id)
        .collect();
    // The oldest first.
    let mut manifests: Vec<_> = fyrr_reader::storage::manifest_chain(
        store.clone(),
        ns.clone(),
        head.content.as_ref().map(|p| p.manifest.clone()),
    )
    .try_collect()
    .await
    .unwrap();
    manifests.reverse();
    // At most two open rejections of a chain, with a position each.
    let mut open = std::collections::BTreeMap::new();
    for id in &served.open_rejections {
        let at = fyrr_core::envelope::chain_position(id).unwrap();
        *open.entry((at.source_id, at.kind)).or_insert(0) += 1;
    }
    assert!(open.values().all(|count| *count <= 2), "{open:?}");
    let policy: std::sync::Arc<fyrr_core::publication::PolicyArtifact> =
        fyrr_reader::storage::artifact(
            &loaded.config,
            store.as_ref(),
            &ns,
            &head.incarnation,
            &head.policy,
        )
        .await
        .unwrap();
    let cursors: Vec<_> = store
        .list(Some(&ns.clone().join("cursors")))
        .try_collect()
        .await
        .unwrap();
    for object in cursors {
        let cursor: fyrr_core::connector::CursorState =
            fyrr_reader::storage::read_contract(store.as_ref(), &object.location)
                .await
                .unwrap();
        if policy.retired_sources.contains_key(&cursor.source_id) {
            continue;
        }
        let mut next = cursor.last.clone().map(|last| last.id);
        let mut above = true;
        while let Some(id) = next.take() {
            let at = fyrr_core::envelope::chain_position(&id).unwrap();
            assert_eq!(
                (at.source_id, at.kind),
                (cursor.source_id.as_str(), cursor.kind)
            );
            let taken = served.contains(&id);
            assert!(taken || above, "{id} waits below one that is taken");
            above = !taken;
            let first = manifests.iter().position(|manifest| {
                let end = manifest.chains.get(at.source_id);
                end.and_then(|kinds| kinds.get(&at.kind))
                    .is_some_and(|end| at.sequence <= end.sequence)
            });
            let applied: Vec<_> = (0..manifests.len())
                .filter(|n| manifests[*n].envelope_ids.contains(&id))
                .collect();
            assert!(
                applied.is_empty() || applied == [first.unwrap()],
                "{id} is applied by {applied:?}, at the watermark of {first:?}"
            );
            assert_eq!(taken, !waiting.contains(&id), "{id} is taken, or waits");
            // The publication that took it, the head before the first one, names the
            // rejections of the chain that it left open, or a newer read it applied.
            let at_position = |id: &String| {
                let other = fyrr_core::envelope::chain_position(id)?;
                ((other.source_id, other.kind) == (at.source_id, at.kind))
                    .then_some((other.rejection_generation, other.sequence))
            };
            let here = (at.rejection_generation, at.sequence);
            let (open, newer): (&[String], &[String]) = match first {
                Some(n) => (&manifests[n].open_rejections, &manifests[n].envelope_ids),
                None => (&head.rejected_envelope_ids, &[]),
            };
            let open: Vec<_> = open.iter().filter_map(at_position).collect();
            let named = open.iter().any(|(generation, _)| *generation > here.0)
                || open.iter().min() <= Some(&here) && Some(&here) <= open.iter().max()
                || newer
                    .iter()
                    .filter_map(at_position)
                    .any(|other| other.0 > here.0);
            // What was taken before the kept history is not told.
            let cut = first == Some(0) && manifests[0].previous_publication_id.is_some();
            let marker = ns.clone().join("rejections").join(format!("{id}.json"));
            assert!(
                !taken || cut || !applied.is_empty() || named && store.head(&marker).await.is_ok(),
                "{id} is neither applied nor refused"
            );
            // Cleanup deletes the links that are taken, the oldest first.
            let path = ns.clone().join("envelopes").join(format!("{id}.json"));
            let link: PreparedEnvelope = match store.get(&path).await {
                Ok(object) => fyrr_core::parse_contract(&object.bytes().await.unwrap()).unwrap(),
                Err(object_store::Error::NotFound { .. }) if taken => break,
                Err(error) => panic!("{id}: {error}"),
            };
            next = link.previous;
        }
    }
}

/// Two content envelopes of `incremental` that wait before the first publication:
/// `first`, then one whose data file is gone, which a commit refuses.
pub(super) async fn content_before_a_refused_one(
    worker: &Path,
    root: &Path,
    first: Value,
) -> [PreparedEnvelope; 2] {
    let second = json!([doc("c", "r1", "fixture document 2")]);
    for (epoch, page) in [(1, first), (2, second)] {
        input(root, json!({"epoch":epoch,"content":[page]}));
        worker_sync(worker, &["incremental", "--kind", "content"]);
    }
    let mut waiting = pending_envelopes(worker).await;
    waiting.retain(|e| e.source_id == "incremental" && e.kind == SyncKind::Content);
    let [older, refused] = waiting.try_into().unwrap();
    assert_eq!(refused.previous.as_ref(), Some(&older.envelope_id));
    let EnvelopePayload::Content(payload) = &refused.payload else {
        unreachable!()
    };
    let loaded = fyrr_core::config::load(worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .delete(&object_store::path::Path::from(format!(
            "{ns}/dataset.lance/{}",
            payload.fragments[0].files[0].path
        )))
        .await
        .unwrap();
    [older, refused]
}

/// Nothing waits and nothing is blocked.
pub(super) fn healthy(commit: &Path) {
    let status = command(commit, &["writer", "status"]);
    assert_eq!(status["pending_envelopes"], 0, "{status}");
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
}

/// `incremental` is blocked, as `writer status` reports it.
pub(super) fn blocked(commit: &Path) {
    let status = command(commit, &["writer", "status"]);
    assert_eq!(status["pending_envelopes"], 0, "{status}");
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
}

/// Syncs a content link that changes the document `a` from `prior`, and answers
/// its ID. A `prior` that `a` does not have is refused while it is applied.
pub(super) async fn change_a(worker: &Path, root: &Path, epoch: u64, prior: &str) -> String {
    input(
        root,
        json!({"epoch":epoch,"content":[[{"id":"a","revision":format!("x{epoch}"),
            "expected_prior_revision":prior,"texts":["fixture document 2"]}]]}),
    );
    worker_sync(worker, &["incremental", "--kind", "content"]);
    cursor_of(worker, SyncKind::Content).await.last.unwrap().id
}

/// The sequence of the first publication that applied each envelope.
pub(super) async fn applied_by(config: &Path) -> std::collections::BTreeMap<String, u64> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = publication(config).await.0;
    let manifests: Vec<_> = futures::TryStreamExt::try_collect(
        fyrr_reader::storage::manifest_chain(store, ns, Some(head.content.unwrap().manifest)),
    )
    .await
    .unwrap();
    let mut at = std::collections::BTreeMap::new();
    for manifest in manifests {
        for id in manifest.envelope_ids {
            let first = at.entry(id).or_insert(manifest.sequence);
            *first = (*first).min(manifest.sequence);
        }
    }
    at
}

/// The content envelope of `incremental` with the highest sequence.
pub(super) async fn newest_content(config: &Path) -> PreparedEnvelope {
    envelopes(config)
        .await
        .into_iter()
        .map(|(_, e)| e)
        .filter(|e| e.source_id == "incremental" && e.kind == SyncKind::Content)
        .max_by_key(|e| e.sequence)
        .unwrap()
}

/// A deterministic generator: the same seed, the same schedule.
pub(super) struct Dice(pub(super) u64);

impl Dice {
    pub(super) fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}

/// The IDs of the envelopes in the log.
pub(super) async fn envelope_ids(config: &Path) -> BTreeSet<String> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    futures::TryStreamExt::try_collect::<Vec<_>>(object_store::ObjectStore::list(
        store.as_ref(),
        Some(&ns.join("envelopes")),
    ))
    .await
    .unwrap()
    .into_iter()
    .filter_map(|object| {
        object
            .location
            .filename()
            .and_then(|name| name.strip_suffix(".json"))
            .map(str::to_owned)
    })
    .collect()
}

/// Puts `state` as the stored cursor of its source and kind, without its
/// lease: what a worker that died before a cursor write leaves.
pub(super) async fn put_cursor(config: &Path, state: &fyrr_core::connector::CursorState) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .put(
            &ns.join("cursors")
                .join(format!("{}-{}.json", state.source_id, state.kind.as_str())),
            write_contract(state).into(),
        )
        .await
        .unwrap();
}

/// Removes the content cursor of `incremental`, as an operator who lost it.
pub(super) async fn lose_content_cursor(config: &Path) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .delete(&ns.join("cursors").join("incremental-content.json"))
        .await
        .unwrap();
}

/// The listing envelopes of the fixture source with their paths, in sequence order.
pub(super) async fn listing_envelopes(
    config: &Path,
) -> Vec<(object_store::path::Path, PreparedEnvelope)> {
    let mut found: Vec<_> = envelopes(config)
        .await
        .into_iter()
        .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Reconcile)
        .collect();
    found.sort_by_key(|(_, e)| e.sequence);
    found
}

/// A listing of `parts`, the last of them complete, that names `a` alone.
pub(super) fn list_a_in_parts(worker: &Path, root: &Path, epoch: u64, parts: usize) {
    let listing: Vec<_> = (0..parts)
        .map(|part| {
            let last = part + 1 == parts;
            json!({"last":last,"complete":last,"roots":if part == 0 { vec!["a"] } else { vec![] }})
        })
        .collect();
    input(root, json!({"epoch":epoch,"listing":listing}));
    worker_sync(worker, &["incremental", "--kind", "reconcile"]);
}

/// Reads a listing of the parts `a`, then `rest`, the last of them complete; its
/// worker puts those after the first `landed` only after `meanwhile`.
pub(super) async fn list_late(
    worker: &Path,
    root: &Path,
    rest: &[Vec<&str>],
    landed: usize,
    meanwhile: impl AsyncFnOnce(),
) {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let mut listing = vec![json!({"last":false,"complete":false,"roots":["a"]})];
    for (at, roots) in rest.iter().enumerate() {
        let last = at + 1 == rest.len();
        listing.push(json!({"last":last,"complete":last,"roots":roots}));
    }
    input(root, json!({"epoch":2,"listing":listing}));
    let puts = AtomicUsize::new(0);
    let (gate, hook) = super::boundary::RequestGate::new(move |request, _, after| {
        !after
            && request.starts_with("PUT ")
            && request.contains("/envelopes/")
            && puts.fetch_add(1, Ordering::SeqCst) == landed
    });
    let (proxy, guard) = super::boundary::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        std::sync::Arc::new(AtomicBool::new(false)),
        hook,
    );
    let gate = gate;
    let late = worker_command(&super::boundary::proxied(worker, &proxy))
        .args(["writer", "sync", "incremental", "--kind", "reconcile"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate.entered();
    assert_eq!(listing_envelopes(worker).await.len(), landed);
    meanwhile().await;
    gate.release();
    let output = late.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    drop(guard);
}

/// A commit killed after its first write of `at`; of `/head.json ` the one of its
/// first publication. Its lease is over.
pub(super) async fn killed_commit(commit: &Path, at: &'static str) {
    use std::sync::{Arc, atomic::AtomicBool};
    let head = async || {
        let loaded = fyrr_core::config::load(commit).unwrap();
        let head = fyrr_reader::storage::optional_head(&loaded.config).await;
        head.unwrap().unwrap()
    };
    let before = head().await.content.map_or(0, |p| p.sequence);
    // A head before that of the first publication only takes or renews the lease.
    let (gate, hook) = super::boundary::RequestGate::new(move |request, body, after| {
        after
            && request.starts_with("PUT ")
            && request.contains(at)
            && (at != "/head.json "
                || serde_json::from_slice::<Value>(body)
                    .is_ok_and(|head| head["content"]["sequence"].as_u64() == Some(before + 1)))
    });
    let (proxy, guard) = super::boundary::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let gate = gate;
    let mut committer = super::hosts::CommitProcess::spawn_command(
        &super::boundary::proxied(commit, &proxy),
        &["writer", "commit"],
        Arc::new(AtomicBool::new(false)),
    );
    gate.entered();
    committer.child().kill().unwrap();
    assert!(!committer.finish_bounded().status.success());
    gate.release();
    drop(guard);
    let lease = head().await.lease.unwrap();
    let remaining = (lease.expires_at - fyrr_core::clock::now())
        .to_std()
        .unwrap_or_default();
    fyrr_core::clock::advance(remaining + std::time::Duration::from_millis(50)).unwrap();
}
