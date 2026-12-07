//! A content link refused during apply is resolved once (#330): the walk of its
//! chain ends at it, it costs no later read, and a lost cursor or cleanup
//! behind it blocks nothing.
use super::*;

/// A content link that the commit refuses while it applies it is rejected and
/// never applied, also when it changed another document: the manifest lists it
/// only as rejected, and the watermark is that link: it was taken. The replacement
/// is applied, and the watermark moves on to it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_the_watermark_is_a_content_link_refused_during_apply_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let replace = |id: &str, prior: &str, revision: &str, text: &str| json!({"id":id,"revision":revision,"expected_prior_revision":prior,"texts":[text]});
    let mut queued = Vec::new();
    for (epoch, batch) in [
        (2, vec![replace("a", "r1", "r2", "fixture document 2")]),
        (
            3,
            vec![
                replace("a", "r1", "r3", "fixture document 2"),
                replace("b", "r1", "r3", "fixture document 3"),
            ],
        ),
    ] {
        input(&root, json!({"epoch":epoch,"content":[batch]}));
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        queued.push(newest_content(&worker).await);
    }
    let [older, newer] = queued.as_slice() else {
        unreachable!()
    };
    assert_eq!(newer.previous.as_ref(), Some(&older.envelope_id));

    publish(&commit);
    let stored = rows(&worker).await;
    assert_eq!(revisions(&stored, "a"), ["r2"]);
    assert_eq!(revisions(&stored, "b"), ["r3"]);
    let (_, manifest) = publication(&commit).await;
    assert!(manifest.envelope_ids.contains(&older.envelope_id));
    assert!(!manifest.envelope_ids.contains(&newer.envelope_id));
    assert_eq!(resolved(&commit, &newer.envelope_id).await, (false, true));
    assert_eq!(manifest.open_rejections, [newer.envelope_id.as_str()]);
    let end = &manifest.chains["incremental"][&SyncKind::Content];
    assert_eq!(
        (end.sequence, &end.id),
        (newer.sequence, &newer.envelope_id)
    );
    healthy(&commit);

    input(
        &root,
        json!({"epoch":4,"content":[[replace("a", "r2", "r4", "fixture document 4")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let replacement = newest_content(&worker).await;
    assert_eq!(replacement.previous.as_ref(), Some(&newer.envelope_id));
    publish(&commit);
    assert_eq!(revisions(&rows(&worker).await, "a"), ["r4"]);
    let (_, manifest) = publication(&commit).await;
    assert_eq!(manifest.envelope_ids, [replacement.envelope_id.as_str()]);
    assert_eq!(
        manifest.chains["incremental"][&SyncKind::Content].id,
        replacement.envelope_id
    );
}

/// What lies beside the chain of `incremental` while its refused links are
/// counted.
#[derive(Clone, Copy, PartialEq)]
enum Beside {
    Nothing,
    /// A content envelope of it whose worker died before its cursor write.
    Unconfirmed,
    /// An unreadable content envelope of another source, which blocks that one
    /// and makes every command walk every chain.
    Unreadable,
}

/// What a commit, an idle commit and `writer status` ask of storage does not
/// follow the content links refused during apply since the last applied one: no
/// commit reads the envelope of a refused link, and each asks no more than
/// `budget`: after 0, 1, 6 and 12 refused links, the (requests, GETs of refused
/// envelopes) of the commit that refuses one more, an idle commit and a status.
async fn refused_links_cost(beside: Beside, budget: [[(usize, usize); 3]; 4]) {
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut blocked = json!([]);
    match beside {
        Beside::Nothing => {}
        Beside::Unconfirmed => {
            let path = ns.join("cursors").join("incremental-content.json");
            let before = cursor_of(&worker, SyncKind::Content).await;
            input(
                &root,
                json!({"epoch":2,"content":[[doc("b","u2","fixture document 3")]]}),
            );
            worker_sync(&worker, &["incremental", "--kind", "content"]);
            // The cursor as the worker took it, before the write that failed.
            let state = fyrr_core::connector::CursorState {
                lease: cursor_of(&worker, SyncKind::Content).await.lease,
                ..before
            };
            store
                .put(&path, fyrr_core::write_contract(&state).into())
                .await
                .unwrap();
        }
        Beside::Unreadable => {
            std::fs::write(root.join("sources/0.txt"), "fixture document 3").unwrap();
            worker_sync(&worker, &["allowed", "--kind", "content"]);
            let (path, _) = envelopes(&worker)
                .await
                .into_iter()
                .filter(|(_, e)| e.kind == SyncKind::Content && e.source_id == "allowed")
                .max_by_key(|(_, e)| e.sequence)
                .unwrap();
            let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
            store
                .put(&path, bytes.slice(..bytes.len() / 2).into())
                .await
                .unwrap();
            blocked = json!(["allowed"]);
        }
    }
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let log = seen.clone();
    let hook: super::boundary::BoundaryHook = Arc::new(move |request, _, after| {
        if !after {
            let line = request.lines().next().unwrap_or_default();
            log.lock().unwrap().push(line.to_owned());
        }
        false
    });
    let (endpoint, _proxy) = super::boundary::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let counted = super::boundary::proxied(&commit, &endpoint);
    let mut refused = Vec::<String>::new();
    let requests = |refused: &[String], action: &str| {
        seen.lock().unwrap().clear();
        let output = command(&counted, &["writer", action]);
        let seen = seen.lock().unwrap();
        let reads = seen
            .iter()
            .filter(|request| {
                request.starts_with("GET ")
                    && refused
                        .iter()
                        .any(|id| request.contains(&format!("/envelopes/{id}.json")))
            })
            .count();
        (output, (seen.len(), reads))
    };
    let mut costs = Vec::new();
    for n in 0..=12 {
        let idle = requests(&refused, "commit").1;
        let (status, status_cost) = requests(&refused, "status");
        assert_eq!(status["blocked_sources"], blocked, "{status}");
        assert_eq!(status["pending_envelopes"], 0, "{status}");
        let link = change_a(&worker, &root, n as u64 + 3, "r0").await;
        let refusing = requests(&refused, "commit").1;
        assert_eq!(resolved(&commit, &link).await, (false, true));
        refused.push(link);
        if [0, 1, 6, 12].contains(&n) {
            costs.push([refusing, idle, status_cost]);
        }
    }
    assert!(
        costs
            .iter()
            .flatten()
            .zip(budget.iter().flatten())
            .all(|(cost, budget)| cost.0 <= budget.0 && cost.1 <= budget.1),
        "{costs:?}"
    );
    // The commit that applies the next link, past thirteen refused ones.
    let link = change_a(&worker, &root, 20, "r1").await;
    let (_, (_, reads)) = requests(&refused, "commit");
    assert_eq!(resolved(&commit, &link).await, (true, false));
    assert_eq!(reads, 0, "a refused envelope was read again");
    let (_, manifest) = publication(&commit).await;
    assert_eq!(manifest.chains["incremental"][&SyncKind::Content].id, link);
}

/// Of each refused link a commit reads nothing, and a status its envelope and, once,
/// its publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_refused_links_cost_no_envelope_read_on_storage() {
    let budget = [
        [(63, 0), (14, 0), (65, 0)],
        [(63, 0), (14, 0), (67, 1)],
        [(63, 0), (14, 0), (77, 6)],
        [(63, 0), (14, 0), (89, 12)],
    ];
    refused_links_cost(Beside::Nothing, budget).await;
}

/// Once the watermark is at its sequence, the envelope of the dead worker costs
/// a commit nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_refused_links_cost_no_envelope_read_beside_a_dead_worker_on_storage() {
    let budget = [
        [(65, 0), (17, 0), (66, 0)],
        [(63, 0), (14, 0), (68, 1)],
        [(63, 0), (14, 0), (78, 6)],
        [(63, 0), (14, 0), (90, 12)],
    ];
    refused_links_cost(Beside::Unconfirmed, budget).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_refused_links_cost_no_envelope_read_beside_an_unreadable_one_on_storage() {
    let budget = [
        [(83, 0), (22, 0), (69, 0)],
        [(83, 0), (22, 0), (71, 1)],
        [(83, 0), (22, 0), (81, 6)],
        [(83, 0), (22, 0), (93, 12)],
    ];
    refused_links_cost(Beside::Unreadable, budget).await;
}

/// A content cursor put back to a refused link after later links were applied
/// blocks the source, also after cleanup deleted one of their envelopes: its
/// next read is refused, and `writer status` reports it.
async fn cursor_put_back_to_a_refused_link(cleaned: bool) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let cursor = ns.join("cursors").join("incremental-content.json");
    let refused = change_a(&worker, &root, 2, "r0").await;
    publish(&commit);
    assert_eq!(resolved(&commit, &refused).await, (false, true));
    let older = store.get(&cursor).await.unwrap().bytes().await.unwrap();
    let mut applied = Vec::new();
    for (epoch, revision) in [(3, "r3"), (4, "r4")] {
        input(
            &root,
            json!({"epoch":epoch,"content":[[doc("a",revision,"fixture document 2")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
        let link = newest_content(&worker).await.envelope_id;
        assert_eq!(resolved(&commit, &link).await, (true, false));
        applied.push(link);
    }
    if cleaned {
        fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
        command(&commit, &["writer", "maintain"]);
        command(&commit, &["writer", "maintain"]);
    }
    let stored: BTreeSet<_> = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e.envelope_id)
        .collect();
    assert_eq!(!stored.contains(&applied[0]), cleaned);
    healthy(&commit);

    store.put(&cursor, older.into()).await.unwrap();
    blocked(&commit);
    for (epoch, id, revision) in [(5, "b", "r5"), (6, "a", "r6")] {
        input(
            &root,
            json!({"epoch":epoch,"content":[[doc(id,revision,"fixture document 5")]]}),
        );
        let synced = worker_command(&worker)
            .args(["writer", "sync", "incremental", "--kind", "content"])
            .output()
            .unwrap();
        assert!(String::from_utf8_lossy(&synced.stdout).contains("cursor_behind"));
        assert_eq!(
            cursor_of(&worker, SyncKind::Content).await.last.unwrap().id,
            refused
        );
        publish(&commit);
        blocked(&commit);
    }
    let stored = rows(&worker).await;
    assert_eq!(revisions(&stored, "a"), ["r4"]);
    assert_eq!(revisions(&stored, "b"), ["r1"]);
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_cursor_put_back_to_a_refused_link_blocks_its_source_on_storage() {
    cursor_put_back_to_a_refused_link(false).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_cursor_put_back_to_a_refused_link_blocks_after_cleanup_on_storage() {
    cursor_put_back_to_a_refused_link(true).await;
}

/// A content link refused before it was applied (more rows than a commit takes)
/// was taken as any other: the walk of the chain ends at it, and its envelope,
/// truncated or deleted, blocks nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_link_refused_before_apply_blocks_nothing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let text = std::fs::read_to_string(&commit).unwrap().replace_exactly(
        "[reader]",
        "# fyrr-test-group-rows = 3\n[reader]",
        1,
    );
    std::fs::write(&commit, text).unwrap();
    let over: Vec<_> = ["c", "d", "e", "f"]
        .iter()
        .enumerate()
        .map(|(n, id)| doc(id, "r2", &format!("fixture document {}", 10 + n)))
        .collect();
    input(&root, json!({"epoch":2,"content":[over]}));
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let refused = newest_content(&worker).await;
    publish(&commit);
    let manifest = publication(&commit).await.1;
    assert_eq!(
        manifest.chains["incremental"][&SyncKind::Content].id,
        refused.envelope_id
    );

    input(
        &root,
        json!({"epoch":3,"content":[[doc("a","r3","fixture document 3")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let next = newest_content(&worker).await;
    assert_eq!(next.previous.as_ref(), Some(&refused.envelope_id));
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", refused.envelope_id));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    store.delete(&path).await.unwrap();
    let next_before = newest_content(&worker).await;
    publish(&commit);
    assert_eq!(
        resolved(&commit, &next_before.envelope_id).await,
        (true, false)
    );
    assert_eq!(revisions(&rows(&worker).await, "a"), ["r3"]);
    healthy(&commit);
}

/// A content link refused during apply is where the walk of its chain ends, so
/// its envelope, deleted or truncated, blocks nothing, also while the envelope
/// of a worker that died waits: what it held is settled.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_link_refused_during_apply_blocks_nothing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let refused = change_a(&worker, &root, 2, "r0").await;
    publish(&commit);
    let before = cursor_of(&worker, SyncKind::Content).await;
    input(
        &root,
        json!({"epoch":3,"content":[[doc("b","u3","fixture document 3")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let state = fyrr_core::connector::CursorState {
        lease: cursor_of(&worker, SyncKind::Content).await.lease,
        ..before
    };
    store
        .put(
            &ns.clone().join("cursors").join("incremental-content.json"),
            fyrr_core::write_contract(&state).into(),
        )
        .await
        .unwrap();
    let path = ns.join("envelopes").join(format!("{refused}.json"));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    healthy(&commit);
    store.delete(&path).await.unwrap();
    healthy(&commit);
    input(
        &root,
        json!({"epoch":4,"content":[[doc("b","r4","fixture document 4")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    healthy(&commit);
    assert_eq!(revisions(&rows(&worker).await, "b"), ["r4"]);
}

/// A content cursor lost behind refused links confirms the newest one, where
/// the walk ends: the source is not blocked, the next link is applied, and the
/// refused ones never are, also after cleanup.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_refused_links_survive_a_lost_cursor_and_cleanup_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let mut refused = Vec::new();
    let mut prior = "r1".to_owned();
    for (round, epochs) in [(0, 2..=4), (1, 6..=7), (2, 9..=9)] {
        for epoch in epochs {
            let link = change_a(&worker, &root, epoch, "r0").await;
            publish(&commit);
            assert_eq!(resolved(&commit, &link).await, (false, true));
            refused.push(link);
        }
        let applied = publication(&commit).await.1;
        assert_eq!(
            Some(&applied.chains["incremental"][&SyncKind::Content].id),
            refused.last()
        );
        match round {
            0 => lose_content_cursor(&worker).await,
            1 => {
                fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
                command(&commit, &["writer", "maintain"]);
                command(&commit, &["writer", "maintain"]);
            }
            _ => {}
        }
        let epoch = [5, 8, 10][round];
        let next = change_a(&worker, &root, epoch, &prior).await;
        prior = format!("x{epoch}");
        let link = newest_content(&worker).await;
        assert_eq!(link.envelope_id, next);
        assert_eq!(link.previous.as_ref(), refused.last());
        publish(&commit);
        assert_eq!(resolved(&commit, &next).await, (true, false));
        assert_eq!(revisions(&rows(&worker).await, "a"), [prior.as_str()]);
        healthy(&commit);
    }
    let applied = applied_by(&commit).await;
    for id in &refused {
        assert!(!applied.contains_key(id));
        let receipt = host_command(&commit)
            .args(["writer", "commit", "--receipt", id])
            .output()
            .unwrap();
        // Those before the kept history are expired.
        let stderr = String::from_utf8_lossy(&receipt.stderr);
        assert!(stderr.contains("receipt_unpublished") || stderr.contains("receipt_expired"));
    }
}

/// An applied, a refused and an applied link in one group each: every one is
/// resolved once, and a later commit takes none again.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_refused_link_between_applied_ones_in_bounded_groups_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let config = std::fs::read_to_string(&commit).unwrap().replace_exactly(
        "[reader]",
        "# fyrr-test-group-rows = 1\n[reader]",
        1,
    );
    std::fs::write(&commit, config).unwrap();
    let first = change_a(&worker, &root, 2, "r1").await;
    // Expects the revision that the link before it replaced by then.
    let refused = change_a(&worker, &root, 3, "r1").await;
    input(
        &root,
        json!({"epoch":4,"content":[[doc("b","r4","fixture document 3")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let last = newest_content(&worker).await.envelope_id;
    publish(&commit);
    let stored = rows(&worker).await;
    assert_eq!(revisions(&stored, "a"), ["x2"]);
    assert_eq!(revisions(&stored, "b"), ["r4"]);
    assert_eq!(resolved(&commit, &refused).await, (false, true));
    let (settled, manifest) = publication(&commit).await;
    assert_eq!(manifest.chains["incremental"][&SyncKind::Content].id, last);
    let applied = applied_by(&commit).await;
    assert!(!applied.contains_key(&refused));
    assert!(applied[&first] < applied[&last]);
    healthy(&commit);
    publish(&commit);
    assert_eq!(publication(&commit).await.0.content, settled.content);
}

/// A source whose only content link was refused has that one as its watermark: its
/// lost cursor is reported, and heals.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_cursor_of_a_source_with_only_a_refused_link_is_reported_on_storage() {
    let (worker, commit, root) = fixture();
    let refused = change_a(&worker, &root, 1, "r0").await;
    publish(&commit);
    let manifest = publication(&commit).await.1;
    assert_eq!(
        manifest.chains["incremental"][&SyncKind::Content].id,
        refused
    );
    healthy(&commit);
    lose_content_cursor(&worker).await;
    blocked(&commit);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    assert_eq!(
        newest_content(&worker).await.previous.as_ref(),
        Some(&refused)
    );
    publish(&commit);
    assert_eq!(revisions(&rows(&worker).await, "a"), ["r2"]);
    healthy(&commit);
}
