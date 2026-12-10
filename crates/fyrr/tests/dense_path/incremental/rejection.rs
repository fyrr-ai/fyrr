//! A rejected read is replaced whole: its kind waits for a complete
//! replacement, a marker stands once written, and a refused envelope publishes
//! none of its grants.
use super::*;

/// Points the first file of `payload` at a copy of its bytes, its digests kept:
/// in Lance's fragment alone (`another-file`), or in both lists under a name the
/// committer does not take: with a `/` (`nested-file`), with a character object
/// storage encodes (`percent-file`, `tilde-file`), with `..` (`dots-file`), or
/// under a regular file (`parent-file`). The name is copied where the bound path
/// puts it and where Lance joins it to `data/` as one segment; for `parent-file`
/// the bound path's parent is the copy itself.
async fn point_at_copy(
    store: &dyn object_store::ObjectStore,
    ns: &object_store::path::Path,
    payload: &mut fyrr_core::envelope::ContentPayload,
    case: &str,
    copy: &str,
) {
    let data = object_store::path::Path::from(format!("{ns}/dataset.lance/data"));
    let file = &mut payload.fragments[0].files[0].path;
    let bytes = (store.get(&object_store::path::Path::from(format!(
        "{ns}/dataset.lance/{file}"
    ))))
    .await
    .unwrap()
    .bytes()
    .await
    .unwrap();
    let name = match case {
        "nested-file" => format!("nested/{copy}"),
        "percent-file" => format!("a%2F{copy}"),
        "tilde-file" => format!("a~{copy}"),
        "dots-file" => format!("a..{copy}"),
        "parent-file" => format!("{copy}/x.lance"),
        _ => copy.to_owned(),
    };
    if case != "another-file" {
        *file = format!("data/{name}");
    }
    let bound = match case {
        "parent-file" => copy,
        _ => name.as_str(),
    };
    for at in [
        data.clone().join(name.as_str()),
        object_store::path::Path::from(format!("{data}/{bound}")),
    ] {
        store.put(&at, bytes.clone().into()).await.unwrap();
    }
    payload.fragments[0].lance_fragment["files"][0]["path"] = json!(name);
}

/// The reason of the rejection marker of `id`.
async fn rejected_for(
    store: &dyn object_store::ObjectStore,
    ns: &object_store::path::Path,
    id: &str,
) -> String {
    let path = ns.clone().join("rejections").join(format!("{id}.json"));
    let marker: fyrr_core::envelope::RejectionMarker =
        fyrr_reader::storage::read_contract(store, &path)
            .await
            .unwrap();
    marker.reason
}

async fn rejected_authorization(kind: SyncKind) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let mut late = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e)
        .filter(|e| e.source_id == "incremental" && e.kind == kind)
        .min_by_key(|e| e.sequence)
        .unwrap();
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    input(
        &root,
        if kind == SyncKind::Permissions {
            json!({"epoch":3,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]})
        } else {
            json!({"epoch":3,"members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":[]},{"id":"group","members":["grp:child"]}]}]})
        },
    );
    worker_sync(&worker, &["incremental", "--kind", kind.as_str()]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut rejected_id = String::new();
    let newest_members = envelopes(&worker)
        .await
        .iter()
        .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Members)
        .map(|(_, e)| e.sequence)
        .max();
    for (path, mut envelope) in envelopes(&worker).await {
        if (kind == SyncKind::Permissions
            && matches!(&envelope.payload, EnvelopePayload::Permissions(p) if p.documents.iter().any(|d| d.permission_revision == "p2")))
            || (kind == SyncKind::Members
                && envelope.source_id == "incremental"
                && envelope.kind == kind
                && Some(envelope.sequence) == newest_members
                && matches!(&envelope.payload, EnvelopePayload::Members(p) if !p.complete_read))
        {
            rejected_id = envelope.envelope_id.clone();
            envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
            store
                .put(&path, fyrr_core::write_contract(&envelope).into())
                .await
                .unwrap();
        }
    }
    assert!(!rejected_id.is_empty());
    input(&root, json!({"epoch":4}));
    worker_sync(
        &worker,
        &["incremental", "--kind", "permissions", "--kind", "members"],
    );
    publish(&commit);
    assert_eq!(resolved(&commit, &rejected_id).await, (false, true));
    let batch = rows(&worker).await;
    assert!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .iter()
            .all(|r| r == Some("r1"))
    );
    // Re-fetch both kinds from the rewound generation, then separate partial and complete reads.
    // A first replacement attempt fails after the generation moved on. The
    // next one must still end with the completion envelope that consumes the marker.
    input(
        &root,
        json!({"epoch":41,"catch_revision_failure":"lookup_many"}),
    );
    let failed = super::hosts::worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", kind.as_str()])
        .output()
        .unwrap();
    assert!(!failed.status.success(), "{kind:?}: failed attempt");
    // Failed because the worker refused the lookup, not for any other reason.
    assert_eq!(
        std::fs::read_to_string(root.join("revision-callback")).unwrap(),
        "caught",
        "{kind:?}"
    );
    let report: Value = serde_json::from_slice(&failed.stdout).unwrap();
    assert_eq!(
        report["kinds"][0]["error"], "host_callback_failed",
        "{kind:?}"
    );
    initial(&root);
    let mut repaired: Value =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    repaired["epoch"] = json!(5);
    if kind == SyncKind::Permissions {
        repaired["permissions"][0][0]["revision"] = json!("p2");
        repaired["permissions"][0][0]["readers"] = json!([]);
    } else {
        repaired["members"][0]["groups"][0]["members"] = json!([]);
    }
    let before_repair: BTreeSet<_> = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e.envelope_id)
        .collect();
    input(&root, repaired);
    worker_sync(
        &worker,
        &["incremental", "--kind", "permissions", "--kind", "members"],
    );
    // Only the rejected kind replaces a rejection, so only it ends with a
    // terminal completion envelope. Keep it for the original completion control.
    let marker: fyrr_core::envelope::RejectionMarker = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &ns.clone()
            .join("rejections")
            .join(format!("{rejected_id}.json")),
    )
    .await
    .unwrap();
    let mut terminals = Vec::new();
    let mut partial_ids = Vec::new();
    let mut tip = None;
    let content_id = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, envelope)| envelope)
        .filter(|envelope| {
            envelope.source_id == "incremental" && envelope.kind == SyncKind::Content
        })
        .max_by_key(|envelope| envelope.sequence)
        .unwrap()
        .envelope_id;
    for (path, envelope) in envelopes(&worker).await {
        if envelope.source_id != marker.source_id || before_repair.contains(&envelope.envelope_id) {
            continue;
        }
        if envelope.kind == kind {
            assert!(
                envelope.rejection_generation > marker.rejection_generation,
                "{kind:?}: replacement generation"
            );
        }
        if envelope.kind != kind {
            continue;
        }
        let complete = match &envelope.payload {
            EnvelopePayload::Permissions(payload) => payload.complete_read,
            EnvelopePayload::Members(payload) => payload.complete_read,
            _ => unreachable!(),
        };
        if complete {
            let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
            terminals.push((path.clone(), bytes));
            store.delete(&path).await.unwrap();
            tip = Some(envelope.previous.clone());
        } else {
            partial_ids.push(envelope.envelope_id);
        }
    }
    // The cursor does not hold the terminal yet: the chain ends at the link before
    // it.
    let cursor_path = ns
        .clone()
        .join("cursors")
        .join(format!("incremental-{}.json", kind.as_str()));
    let confirmed: fyrr_core::connector::CursorState =
        fyrr_reader::storage::read_contract(store.as_ref(), &cursor_path)
            .await
            .unwrap();
    if let Some(previous) = tip {
        let mut held = confirmed.clone();
        held.last = match previous {
            Some(id) => {
                let sequence = envelopes(&worker)
                    .await
                    .iter()
                    .find(|(_, e)| e.envelope_id == id)
                    .map(|(_, e)| e.sequence)
                    .unwrap_or(held.sequence);
                Some(fyrr_core::connector::LastEnvelope { sequence, id })
            }
            None => None,
        };
        store
            .put(&cursor_path, write_contract(&held).into())
            .await
            .unwrap();
    }
    assert!(!terminals.is_empty(), "{kind:?}: terminal control");
    // A permission read is one envelope, which ends it: only a members read has
    // parts before its completion.
    assert!(
        kind == SyncKind::Permissions || !partial_ids.is_empty(),
        "{kind:?}: partial replacement"
    );
    assert!(envelopes(&worker).await.iter().all(|(_, envelope)| {
        envelope.source_id != marker.source_id
            || envelope.kind != kind
            || envelope.rejection_generation <= marker.rejection_generation
            || match &envelope.payload {
                EnvelopePayload::Permissions(payload) => !payload.complete_read,
                EnvelopePayload::Members(payload) => !payload.complete_read,
                _ => false,
            }
    }));
    publish(&commit);
    for id in &partial_ids {
        assert_eq!(
            resolved(&commit, id).await,
            (true, false),
            "{kind:?}: partial replacement must be durably applied"
        );
    }
    // A later drain must still refuse the affected content, while publishing another source.
    std::fs::write(root.join("sources/0.txt"), "fixture document 3").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    let receipt = host_command(&commit)
        .args(["writer", "commit", "--receipt", &content_id])
        .output()
        .unwrap();
    assert!(
        !receipt.status.success(),
        "{kind:?}: partial_replacement published affected content"
    );
    assert!(
        String::from_utf8_lossy(&receipt.stderr).contains("receipt_unpublished"),
        "{kind:?}: partial_replacement receipt"
    );
    let batch = rows(&worker).await;
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .value(row),
        "r1",
        "{kind:?}: partial_replacement"
    );
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document 3"
    );
    for (path, bytes) in terminals {
        store.put(&path, bytes.into()).await.unwrap();
    }
    store
        .put(&cursor_path, write_contract(&confirmed).into())
        .await
        .unwrap();
    std::fs::write(root.join("sources/0.txt"), "fixture document 4").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    let receipt = super::hosts::command(&commit, &["writer", "commit", "--receipt", &content_id]);
    assert!(
        receipt.to_string().contains(&content_id),
        "{kind:?}: complete replacement receipt"
    );
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document 4"
    );
    let batch = rows(&worker).await;
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .value(row),
        "r2"
    );
    if kind == SyncKind::Permissions {
        assert!(fyrr_writer::apply::tokens(&batch, row).unwrap().is_empty());
    }
    let denied = super::mcp::Mcp::open(&worker)
        .call("fetch", json!({"source_id":"incremental","root_id":"a"}));
    assert_eq!(
        denied["structuredContent"]["documents"],
        json!([]),
        "{denied}"
    );
    if kind == SyncKind::Permissions {
        let allowed = super::mcp::Mcp::open(&worker)
            .call("fetch", json!({"source_id":"incremental","root_id":"b"}));
        assert_eq!(
            allowed["structuredContent"]["documents"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }
    // A holder prepared under the rejected generation may finish after recovery.
    // Its old grant must not reapply, even though the rejection is now consumed.
    late.sequence = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e)
        .filter(|e| e.source_id == "incremental" && e.kind == kind)
        .map(|e| e.sequence)
        .max()
        .unwrap()
        + 1;
    late.created_at = fyrr_core::clock::now();
    late.envelope_id = fyrr_core::envelope::leased_envelope_id(
        &late.namespace,
        &late.source_id,
        late.kind,
        late.sequence,
        late.rejection_generation,
        late.cursor.start.as_deref(),
        late.lease_generation,
    );
    store
        .put(
            &ns.clone()
                .join("envelopes")
                .join(format!("{}.json", late.envelope_id)),
            fyrr_core::write_contract(&late).into(),
        )
        .await
        .unwrap();
    publish(&commit);
    // No cursor confirmed it: it is neither applied nor rejected, and inert.
    assert_eq!(resolved(&commit, &late.envelope_id).await, (false, false));
    let denied = super::mcp::Mcp::open(&worker)
        .call("fetch", json!({"source_id":"incremental","root_id":"a"}));
    assert_eq!(denied["structuredContent"]["documents"], json!([]));
}

/// A permissions read rejected for its age holds the content of its source
/// until a complete replacement is confirmed: a replacement that failed, or
/// whose completing envelope is missing, publishes none of it while another
/// source publishes, and an envelope prepared under the rejected generation
/// never applies after it.
#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn incremental_a_rejected_permissions_read_requires_a_complete_replacement_on_storage() {
    rejected_authorization(SyncKind::Permissions).await;
}

/// The same for a members read, whose replacement has parts before the one
/// that completes it.
#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn incremental_a_rejected_members_read_requires_a_complete_replacement_on_storage() {
    rejected_authorization(SyncKind::Members).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_damaged_rows_rejected_and_cleanup_retains_log_authority_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut refused = None;
    let entries = envelopes(&worker).await;
    let (_, pending) = entries
        .iter()
        .find(|(_, e)| e.source_id == "incremental" && e.sequence == 2)
        .unwrap();
    let EnvelopePayload::Content(payload) = &pending.payload else {
        unreachable!()
    };
    let file = &payload.fragments[0].files[0];
    let path = object_store::path::Path::from(format!("{ns}/dataset.lance/{}", file.path));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    let mut damage = bytes.to_vec();
    let offset = damage.len() / 2;
    damage[offset] ^= 1;
    store.put(&path, damage.into()).await.unwrap();
    publish(&commit);
    assert_eq!(resolved(&commit, &pending.envelope_id).await, (false, true));
    let batch = rows(&worker).await;
    assert!(
        batch
            .column_by_name("source_revision")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .all(|r| r == Some("r1"))
    );
    input(
        &root,
        json!({"epoch":3,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    for (case, revision) in [
        ("declared-count", "r3"),
        ("duplicate-records", "r4"),
        ("another-file", "r5"),
        ("not-a-fragment", "r6"),
        ("nested-file", "r7"),
        ("percent-file", "r8"),
        ("tilde-file", "r9"),
        ("dots-file", "r10"),
        ("parent-file", "r11"),
    ] {
        input(
            &root,
            json!({"epoch":case,"content":[[doc("a",revision,"fixture document 2")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        let values = envelopes(&worker).await;
        let (path, mut envelope) = values
            .into_iter()
            .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Content)
            .max_by_key(|(_, e)| e.sequence)
            .unwrap();
        let EnvelopePayload::Content(payload) = &mut envelope.payload else {
            unreachable!()
        };
        if case == "not-a-fragment" {
            payload.fragments[0].lance_fragment = json!({"not": "a fragment"});
        } else if case.ends_with("-file") {
            point_at_copy(store.as_ref(), &ns, payload, case, &format!("{case}.lance")).await;
        } else {
            payload.documents[0].records += 1;
        }
        if case == "duplicate-records" {
            payload.fragments.push(payload.fragments[0].clone());
        }
        store
            .put(&path, fyrr_core::write_contract(&envelope).into())
            .await
            .unwrap();
        publish(&commit);
        assert_eq!(
            resolved(&commit, &envelope.envelope_id).await,
            (false, true),
            "{case}"
        );
        if case.ends_with("-file") || case == "not-a-fragment" {
            let reason = rejected_for(store.as_ref(), &ns, &envelope.envelope_id).await;
            assert_eq!(reason, "changed_rows_invalid", "{case}");
        }
        if case.ends_with("-file") {
            refused = Some((path, envelope));
        }
        assert_eq!(rows(&worker).await.num_rows(), 2);
        input(
            &root,
            json!({"epoch":format!("{case}-repair"),"content":[[doc("a",revision,"fixture document 2")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
    }
    // Purge reads the refused envelopes too. A name commit refuses never stops it
    // and is left in place: `a~tilde-file.lance` is the key a version that reads
    // the name would read. A name it takes that no file can be at, too long or a
    // directory, is a delete of nothing.
    let (path, mut envelope) = refused.unwrap();
    let EnvelopePayload::Content(payload) = &mut envelope.payload else {
        unreachable!()
    };
    let named = payload.fragments[0].files[0].clone();
    for name in [
        format!("data/{}", "l".repeat(256)),
        "data/nested".to_owned(),
    ] {
        let mut file = named.clone();
        file.path = name;
        payload.fragments[0].files.push(file);
    }
    store
        .put(&path, fyrr_core::write_contract(&envelope).into())
        .await
        .unwrap();
    command(&commit, &["writer", "source", "retire", "incremental"]);
    publish(&commit);
    command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    let left = envelopes(&commit).await;
    assert!(left.iter().all(|(_, e)| e.source_id != "incremental"));
    for name in [
        "a~tilde-file.lance",
        "nested/nested-file.lance",
        "a%2Fpercent-file.lance",
        "a..dots-file.lance",
        "parent-file.lance",
    ] {
        let kept = object_store::path::Path::from(format!("{ns}/dataset.lance/data/{name}"));
        store
            .head(&kept)
            .await
            .unwrap_or_else(|e| panic!("{name}: {e}"));
    }
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_delta_genesis_damaged_envelope_rejected_on_storage() {
    for case in [
        "undeclared-row",
        "another-file",
        "nested-file",
        "percent-file",
        "tilde-file",
        "dots-file",
    ] {
        let (worker, commit, root) = fixture_host(768, false);
        initial(&root);
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        let loaded = fyrr_core::config::load(&worker).unwrap();
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        let paths = fyrr_writer::commit::envelope_objects(&loaded.config)
            .await
            .unwrap()
            .into_iter()
            .map(|object| object.location);
        let mut damaged = Vec::new();
        for path in paths {
            let mut envelope: PreparedEnvelope =
                fyrr_reader::storage::read_contract(store.as_ref(), &path)
                    .await
                    .unwrap();
            if envelope.source_id != "incremental" {
                continue;
            }
            let copy = format!("copy-{}.lance", envelope.sequence);
            let EnvelopePayload::Content(payload) = &mut envelope.payload else {
                continue;
            };
            assert_eq!(payload.documents.len(), 2);
            if case.ends_with("-file") {
                point_at_copy(store.as_ref(), &ns, payload, case, &copy).await;
            } else {
                payload.documents.retain(|d| d.root_id == "a");
            }
            store
                .put(&path, write_contract(&envelope).into())
                .await
                .unwrap();
            damaged.push(envelope.envelope_id);
        }
        let result = publish(&commit);
        let after = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        assert!(!damaged.is_empty());
        if case.ends_with("-file") {
            // Refused on its own: the other sources publish, it adds no row.
            assert!(result["publication_id"].is_string(), "{case}: {result}");
            for id in &damaged {
                assert_eq!(resolved(&commit, id).await, (false, true), "{case}: {id}");
                let reason = rejected_for(store.as_ref(), &ns, id).await;
                assert_eq!(reason, "changed_rows_invalid", "{case}: {id}");
            }
            assert_eq!(rows(&commit).await.num_rows(), 0);
        } else {
            // A failed bulk rejects every envelope of the first publication.
            assert!(result["publication_id"].is_null(), "{result}");
            assert_eq!(head.content, after.content, "no staged row becomes visible");
            assert!(!after.rejected_envelope_ids.is_empty());
        }
    }
}

/// An empty read that replaces a rejection keeps the connector cursor.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_empty_replacement_keeps_the_connector_cursor_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"b","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let (path, mut aged) = envelopes(&worker)
        .await
        .into_iter()
        .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Permissions)
        .max_by_key(|(_, e)| e.sequence)
        .unwrap();
    aged.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
    store
        .put(&path, write_contract(&aged).into())
        .await
        .unwrap();
    publish(&commit);
    assert!(
        resolved(&commit, &aged.envelope_id).await.1,
        "rejected for its age"
    );
    // Both parts were rejected. The worker rewinds from the first one's marker.
    let first = aged.previous.as_ref().unwrap();
    let marker_path = ns.join("rejections").join(format!("{first}.json"));
    let marker: fyrr_core::envelope::RejectionMarker =
        fyrr_reader::storage::read_contract(store.as_ref(), &marker_path)
            .await
            .unwrap();
    let mut misplaced = marker.clone();
    misplaced.envelope_id = fyrr_core::envelope::leased_envelope_id(
        &aged.namespace,
        &marker.source_id,
        marker.kind,
        marker.sequence,
        marker.rejection_generation,
        Some("another-read"),
        aged.lease_generation,
    );
    assert_ne!(misplaced.envelope_id, marker.envelope_id);
    store
        .put(&marker_path, write_contract(&misplaced).into())
        .await
        .unwrap();
    let before = cursor_of(&worker, SyncKind::Permissions).await;
    let refused = super::hosts::worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "permissions"])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let report: Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert_eq!(report["kinds"][0]["error"], "publication_invalid");
    let after = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(
        (after.cursor, after.rejection_generation, after.last),
        (before.cursor, before.rejection_generation, before.last)
    );
    store
        .put(&marker_path, write_contract(&marker).into())
        .await
        .unwrap();
    input(&root, json!({"epoch":4}));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let replacement = permission_envelopes(&worker).await.pop().unwrap();
    let EnvelopePayload::Permissions(payload) = &replacement.payload else {
        unreachable!()
    };
    assert!(payload.documents.is_empty() && payload.complete_read);
    assert!(!replacement.advances_cursor);
    assert_eq!(replacement.previous.as_ref(), Some(&aged.envelope_id));
    let after = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(
        after.cursor, aged.cursor.start,
        "the connector position stays"
    );
    assert_ne!(after.cursor.as_deref(), Some("complete"));
    assert_eq!(after.last.unwrap().id, replacement.envelope_id);
    publish(&commit);
    assert_eq!(
        resolved(&commit, &replacement.envelope_id).await,
        (true, false)
    );
}

/// An envelope that is refused contributes nothing: a permission read whose row
/// is over the bytes of a group is rejected before its container grants or rows
/// are prepared, so the commit publishes none of its ACL, and goes on.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_refused_permission_envelope_publishes_none_of_its_grants_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    small_groups(&[&commit]);
    // Readers that, as the row of `a` states them, are over the bytes of a group.
    let readers = many_readers();
    input(
        &root,
        json!({"epoch":2,
            "permissions":[[{"id":"a","revision":"p2","readers":readers}]],
            "container_grants":[[{"container_id":"folder","container_kind":"folder","permission_revision":"c1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = permission_envelopes(&worker).await.pop().unwrap();
    let before = publication(&commit).await.0.identity;
    publish(&commit);
    assert!(
        resolved(&commit, &read.envelope_id).await.1,
        "refused with a marker"
    );
    let (head, _) = publication(&commit).await;
    assert_eq!(
        head.identity, before,
        "none of its container grants was published"
    );
    assert!(!row_readers(&rows(&worker).await, "a").is_empty());
    // The commit goes on: another source publishes.
    std::fs::write(root.join("sources/0.txt"), "fixture document 6").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document 6"
    );
}

/// The same on the first publication, which has no dataset to check before the
/// envelopes are prepared: the refused permissions envelope contributes none of
/// its container grants, and the commit goes on without it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_permission_envelope_refused_in_the_first_publication_publishes_no_grant_on_storage()
 {
    let (worker, commit, root) = fixture_host(768, false);
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    small_groups(&[&commit]);
    let readers = many_readers();
    input(
        &root,
        json!({"epoch":2,
            "permissions":[[{"id":"a","revision":"p2","readers":readers}]],
            "container_grants":[[{"container_id":"folder","container_kind":"folder","permission_revision":"c1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    // The first round publishes the rejection alone; the next, the rest.
    publish(&commit);
    publish(&commit);
    assert!(resolved(&commit, &read.id).await.1, "refused with a marker");
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = publication(&commit).await.0;
    let identity: fyrr_core::identity::IdentityArtifact = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &object_store::path::Path::from(format!("{ns}/{}", head.identity.object)),
    )
    .await
    .unwrap();
    assert!(
        !identity
            .inputs
            .iter()
            .flatten()
            .any(|input| input.id == "permissions:incremental"),
        "none of its container grants was published"
    );
    // The commit went on: the other sources are published, and the content of
    // this one waits for a read that replaces the refused one.
    assert!(!source_roots(&worker, "allowed").await.is_empty());
}

/// A source alone in a namespace without a publication: the permissions envelope
/// of its first read is refused, and a valid replacement still lets the first
/// publication happen, with the content that waited for it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_valid_replacement_lets_the_first_publication_of_a_lone_source_happen_on_storage()
 {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    small_groups(&[&commit]);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":many_readers()}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let refused = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    publish(&commit);
    publish(&commit);
    assert!(resolved(&commit, &refused.id).await.1);
    assert!(
        fyrr_reader::storage::optional_head(&fyrr_core::config::load(&commit).unwrap().config)
            .await
            .unwrap()
            .unwrap()
            .content
            .is_none(),
        "the content waits for a replacement"
    );
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p3","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty());
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
}

/// The head decides what is rejected, not a marker on storage: the marker of an
/// envelope that no publication names, as a committer that lost its lease or
/// died before it published may leave, rejects nothing. The envelope is
/// applied as its commit judges it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_marker_no_publication_names_rejects_nothing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = permission_envelopes(&worker).await.pop().unwrap();
    put_marker(&worker, &read).await;
    publish(&commit);
    assert_eq!(
        resolved(&commit, &read.envelope_id).await,
        (true, false),
        "applied, not rejected"
    );
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "its revoke was published"
    );
}

/// A rejection that a commit wrote and did not live to publish stands: the next
/// commit, which would reject the envelope for another reason, finds the marker
/// and goes on.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_rejection_marker_written_before_a_crash_is_reused_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = permission_envelopes(&worker).await.pop().unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("rejections")
        .join(format!("{}.json", read.envelope_id));
    let written = fyrr_core::envelope::RejectionMarker {
        schema_version: fyrr_core::envelope::ENVELOPE_CONTRACT_VERSION,
        envelope_id: read.envelope_id.clone(),
        source_id: read.source_id.clone(),
        kind: read.kind,
        sequence: read.sequence,
        rejection_generation: read.rejection_generation,
        start_cursor: read.cursor.start.clone(),
        reason: "authorization_rewind_required".into(),
    };
    store
        .put(&path, write_contract(&written).into())
        .await
        .unwrap();
    age(&worker, &read.envelope_id, 4).await;
    publish(&commit);
    assert!(resolved(&commit, &read.envelope_id).await.1);
    let kept: fyrr_core::envelope::RejectionMarker =
        fyrr_reader::storage::read_contract(store.as_ref(), &path)
            .await
            .unwrap();
    assert_eq!(kept.reason, "authorization_rewind_required");
}
