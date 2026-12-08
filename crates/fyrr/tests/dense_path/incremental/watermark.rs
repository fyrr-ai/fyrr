//! The newest envelope that the publication took of each source and kind, its
//! watermark, tells what is taken (#330). A confirmed envelope above it is never
//! lost, and nothing at or below it is ever taken again.
use super::*;

const KINDS: [SyncKind; 4] = [
    SyncKind::Content,
    SyncKind::Permissions,
    SyncKind::Members,
    SyncKind::Reconcile,
];

/// The manifest as it is stored.
async fn stored(config: &Path) -> Value {
    serde_json::to_value(publication(config).await.1).unwrap()
}

/// The watermark of `incremental`: the sequence and the ID.
async fn watermark(config: &Path, kind: SyncKind) -> Option<(u64, String)> {
    let end = &stored(config).await["chains"]["incremental"][kind.as_str()];
    Some((
        end["sequence"].as_u64()?,
        end["id"].as_str().unwrap().to_owned(),
    ))
}

async fn open(config: &Path) -> Vec<String> {
    let manifest = stored(config).await;
    let open = manifest["open_rejections"].as_array().unwrap();
    open.iter().map(|id| id.as_str().unwrap().into()).collect()
}

/// The content of `incremental` of `published`, read again as `revision`.
fn source(root: &Path, epoch: u64, revision: &str) {
    let readers = if epoch.is_multiple_of(2) {
        json!(["grp:group", "grp:child"])
    } else {
        json!(["grp:group"])
    };
    input(
        root,
        json!({"epoch":epoch,
        "content":[[doc("a",revision,"fixture document 0"),doc("b",revision,"fixture document 1")]],
        "permissions":[[{"id":"a","revision":format!("p{epoch}"),"readers":readers}]],
        "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],
            "groups":[{"id":"group","members":["usr:u"]},{"id":format!("g{epoch}"),"members":["usr:u"]}]}],
        "listing":[{"last":false,"complete":false,"roots":["a"]},{"last":true,"complete":true,"roots":["b"]}]}),
    );
}

fn sync(worker: &Path, kind: SyncKind) -> std::process::Output {
    worker_command(worker)
        .args(["writer", "sync", "incremental", "--kind", kind.as_str()])
        .output()
        .unwrap()
}

/// A read of `kind` that must succeed: the cursor's newest envelope after it.
async fn read(
    worker: &Path,
    root: &Path,
    epoch: u64,
    kind: SyncKind,
) -> fyrr_core::connector::LastEnvelope {
    source(root, epoch, &format!("x{epoch}"));
    worker_sync(worker, &["incremental", "--kind", kind.as_str()]);
    cursor_of(worker, kind).await.last.unwrap()
}

/// `incremental` with one publication of every kind.
async fn all_kinds() -> (PathBuf, PathBuf, FixtureRoot) {
    let (worker, commit, root) = listings::published();
    for kind in KINDS {
        read(&worker, &root, 2, kind).await;
    }
    publish(&commit);
    healthy(&commit);
    (worker, commit, root)
}

async fn lose_cursor(config: &Path, kind: SyncKind) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = format!("incremental-{}.json", kind.as_str());
    store.delete(&ns.join("cursors").join(path)).await.unwrap();
}

async fn clean_log(config: &Path) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    for id in envelope_ids(config).await {
        let path = ns.clone().join("envelopes").join(format!("{id}.json"));
        store.delete(&path).await.unwrap();
    }
}

/// Makes every envelope that waits too old, and answers their IDs, oldest first.
async fn expire_all(commit: &Path) -> Vec<String> {
    let waiting = pending_envelopes(commit).await;
    for envelope in &waiting {
        expire(commit, envelope).await;
    }
    waiting.into_iter().map(|e| e.envelope_id).collect()
}

/// Three days pass, and maintenance.
fn aged(commit: &Path) {
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    command(commit, &["writer", "maintain"]);
    command(commit, &["writer", "maintain"]);
}

/// The envelope a worker that lost its lease wrote at the sequence of `link`.
async fn twin(config: &Path, link: &str, generation: impl Fn(u64) -> u64) -> String {
    let (_, mut twin) = envelopes(config)
        .await
        .into_iter()
        .find(|(_, e)| e.envelope_id == link)
        .unwrap();
    twin.lease_generation = generation(twin.lease_generation);
    listings::put_unconfirmed(config, twin).await
}

/// Of the envelopes at one position of a chain only the one that the cursor
/// confirmed is taken, whichever worker wrote the others: they are never
/// published, hold nothing back, and cleanup deletes them, also the ones at the
/// watermark.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_two_envelopes_at_one_position_on_storage() {
    for kind in KINDS {
        let (worker, commit, root) = all_kinds().await;
        let link = read(&worker, &root, 3, kind).await;
        let twins = [
            twin(&worker, &link.id, |g| g - 1).await,
            twin(&worker, &link.id, |g| g + 1).await,
        ];
        publish(&commit);
        assert_eq!(
            watermark(&commit, kind).await,
            Some((link.sequence, link.id.clone())),
            "{kind:?}"
        );
        // One more lands at the watermark.
        let late = twin(&worker, &link.id, |g| g + 2).await;
        publish(&commit);
        assert_eq!(resolved(&commit, &link.id).await, (true, false));
        let next = read(&worker, &root, 4, kind).await;
        assert!(next.sequence > link.sequence);
        publish(&commit);
        assert_eq!(
            watermark(&commit, kind).await,
            Some((next.sequence, next.id.clone()))
        );
        healthy(&commit);
        for id in twins.iter().chain([&late]) {
            assert_eq!(resolved(&commit, id).await, (false, false), "{kind:?}");
        }
        let newest = twin(&worker, &next.id, |g| g + 1).await;
        aged(&commit);
        let log = envelope_ids(&worker).await;
        for id in twins.iter().chain([&late, &newest]) {
            assert!(!log.contains(id), "{kind:?}: {id} is in the log");
        }
        healthy(&commit);
        assert_prefixes(&commit).await;
    }
}

/// A cursor that is lost after the log was cleaned is made again above the
/// watermark: what it writes is published, never taken for what was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_cursor_lost_after_the_log_is_cleaned_starts_above_the_watermark_on_storage()
{
    for kind in [SyncKind::Content, SyncKind::Members, SyncKind::Reconcile] {
        let (worker, commit, root) = all_kinds().await;
        for epoch in [3, 4] {
            read(&worker, &root, epoch, kind).await;
            publish(&commit);
        }
        let (sequence, id) = watermark(&commit, kind).await.unwrap();
        for epoch in [5, 6] {
            clean_log(&worker).await;
            lose_cursor(&worker, kind).await;
            let next = read(&worker, &root, epoch, kind).await;
            assert!(next.sequence > sequence, "{kind:?}: {}", next.sequence);
            assert_ne!(next.id, id);
            publish(&commit);
            assert_eq!(resolved(&commit, &next.id).await, (true, false), "{kind:?}");
            assert_eq!(
                watermark(&commit, kind).await,
                Some((next.sequence, next.id.clone()))
            );
            healthy(&commit);
        }
        if kind == SyncKind::Content {
            assert_eq!(revisions(&rows(&worker).await, "a"), ["x6"]);
        }
    }
}

/// A read from a cursor below the watermark is refused and writes nothing, also
/// when a worker took the lease over meanwhile, and from one at its sequence that
/// confirms another envelope. The cursor that belongs there reads on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_cursor_below_the_watermark_is_refused_on_storage() {
    for kind in KINDS {
        let (worker, commit, root) = all_kinds().await;
        let older = cursor_of(&worker, kind).await;
        read(&worker, &root, 3, kind).await;
        publish(&commit);
        let newest = cursor_of(&worker, kind).await;
        let mut taken_over = older.clone();
        let lease = taken_over.lease.as_mut().unwrap();
        lease.epoch = newest.lease.as_ref().unwrap().epoch + 7;
        lease.expires_at = fyrr_core::clock::now();
        let mut blank = older.clone();
        blank.last = None;
        let mut other = newest.clone();
        other.last.as_mut().unwrap().id =
            twin(&worker, &newest.last.clone().unwrap().id, |g| g + 1).await;
        for back in [older, taken_over, blank, other] {
            put_cursor(&worker, &back).await;
            let before = envelope_ids(&worker).await;
            source(&root, 4, "x4");
            let (observed, requests, _proxy) = observed(&worker);
            let refused = sync(&observed, kind);
            // The lease of the cursor, taken and given back.
            let mut writes = requests.lock().unwrap().clone();
            writes.retain(|request| writes_storage(request));
            let path = format!("/cursors/incremental-{}.json ", kind.as_str());
            assert!(
                writes.len() == 2 && writes.iter().all(|request| request.contains(&path)),
                "{writes:?}"
            );
            let stdout = String::from_utf8_lossy(&refused.stdout);
            assert!(
                !refused.status.success() && stdout.contains("cursor_behind"),
                "{kind:?}: {stdout}"
            );
            assert_eq!(envelope_ids(&worker).await, before, "{kind:?}");
            assert_eq!(cursor_of(&worker, kind).await.last, back.last);
        }
        put_cursor(&worker, &newest).await;
        let next = read(&worker, &root, 5, kind).await;
        publish(&commit);
        assert_eq!(resolved(&commit, &next.id).await, (true, false), "{kind:?}");
        healthy(&commit);
    }
}

/// Before the first content what a commit refused is bounded: the oldest and the
/// newest of a chain's newest generation, however many there were. Nothing that
/// was refused is published later, nothing that waits is lost, and no commit that
/// has nothing new to judge writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_refusals_before_the_first_content_are_bounded_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    let head = async || {
        let loaded = fyrr_core::config::load(&commit).unwrap();
        fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap()
    };
    let mut refused = Vec::new();
    for epoch in (1..=9).step_by(3) {
        // Three reads of one generation wait, and expire together.
        for epoch in epoch..epoch + 3 {
            read(&worker, &root, epoch, SyncKind::Permissions).await;
        }
        let waiting = expire_all(&commit).await;
        assert!(waiting.len() >= 3);
        publish(&commit);
        let kept = head().await.rejected_envelope_ids;
        assert_eq!(
            kept,
            [&waiting[0], waiting.last().unwrap()].map(String::clone)
        );
        refused.extend(waiting);
        assert!(observed_writes(&commit, 1).is_empty());
    }
    // A cursor put back is refused here as well.
    let newest = cursor_of(&worker, SyncKind::Permissions).await;
    let mut back = newest.clone();
    back.last = Some(fyrr_core::connector::LastEnvelope {
        sequence: newest.sequence - 1,
        id: refused[refused.len() - 2].clone(),
    });
    put_cursor(&worker, &back).await;
    let output = sync(&worker, SyncKind::Permissions);
    assert!(String::from_utf8_lossy(&output.stdout).contains("cursor_behind"));
    put_cursor(&worker, &newest).await;
    // A replacement that waits, members, and the content that publishes them.
    let mut waiting = Vec::new();
    for kind in KINDS {
        waiting.push(read(&worker, &root, 20, kind).await.id);
        publish(&commit);
    }
    for _ in 0..2 {
        publish(&commit);
    }
    for id in &waiting {
        assert_eq!(resolved(&commit, id).await, (true, false), "{id}");
    }
    let applied = applied_by(&commit).await;
    for id in &refused {
        assert!(!applied.contains_key(id), "{id}");
    }
    assert!(head().await.rejected_envelope_ids.is_empty());
    assert_eq!(open(&commit).await, [""; 0]);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    healthy(&commit);
    assert_prefixes(&commit).await;
}

/// A content link that waits before the first content, behind others that were
/// refused, is published when it can be, whatever commit died in between.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_work_before_the_first_content_is_never_taken_unpublished_on_storage() {
    for at in ["/rejections/", "/publications/", "/head.json "] {
        let (worker, commit, root) = fixture_host(768, false);
        let first = json!([doc("a", "r1", "fixture document 0")]);
        let [held, refused] = content_before_a_refused_one(&worker, &root, first).await;
        if at != "/rejections/" {
            publish(&commit);
            // The first publication: a later one carries what it took.
        }
        let permissions = read(&worker, &root, 4, SyncKind::Permissions).await.id;
        killed_commit(&commit, at).await;
        assert_prefixes(&commit).await;
        let next = read(&worker, &root, 6, SyncKind::Content).await;
        publish(&commit);
        assert_prefixes(&commit).await;
        for id in [&permissions, &next.id] {
            assert_eq!(resolved(&commit, id).await, (true, false), "{at}");
        }
        let applied = resolved(&commit, &held.envelope_id).await;
        assert!(applied.0 != applied.1, "{at}");
        assert_eq!(
            resolved(&commit, &refused.envelope_id).await,
            (false, true),
            "{at}"
        );
        assert_eq!(revisions(&rows(&worker).await, "a"), ["x6"]);
        healthy(&commit);
    }
}

/// The parts of a listing and of a members snapshot are links of their own: a
/// part that lands after the ones before it were taken is above the watermark.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_late_parts_are_above_the_watermark_on_storage() {
    let (worker, commit, root) = listings::published();
    list_late(
        &worker,
        &root,
        &[vec!["x", "y"], vec!["x", "y"]],
        1,
        async || {
            publish(&commit);
            let first = listing_envelopes(&worker).await;
            let first = &first.last().unwrap().1;
            assert_eq!(
                watermark(&commit, SyncKind::Reconcile).await,
                Some((first.sequence, first.envelope_id.clone()))
            );
            assert_eq!(resolved(&commit, &first.envelope_id).await, (true, false));
        },
    )
    .await;
    let last = cursor_of(&worker, SyncKind::Reconcile).await.last.unwrap();
    publish(&commit);
    assert_eq!(resolved(&commit, &last.id).await, (true, false));
    assert_eq!(
        watermark(&commit, SyncKind::Reconcile).await,
        Some((last.sequence, last.id))
    );
    assert_eq!(source_roots(&worker, "incremental").await, ["a"]);
    // A listing over the rows of a group is taken with its last delete, not before.
    read(&worker, &root, 3, SyncKind::Content).await;
    publish(&commit);
    one_row_groups(&commit);
    list_a_in_parts(&worker, &root, 4, 2);
    publish(&commit);
    let last = cursor_of(&worker, SyncKind::Reconcile).await.last.unwrap();
    assert_eq!(resolved(&commit, &last.id).await, (true, false));
    assert_eq!(source_roots(&worker, "incremental").await, ["a"]);
    healthy(&commit);
    assert_prefixes(&commit).await;
}

/// A retired source takes no read and what waits of it is refused once; a purge
/// removes it, and what a worker of it writes late is discarded, whether it is
/// above the watermark or not. The other sources go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_retired_and_purged_sources_keep_nothing_to_take_on_storage() {
    let (worker, commit, root) = all_kinds().await;
    let mut waiting = Vec::new();
    for kind in KINDS {
        waiting.push(read(&worker, &root, 3, kind).await.id);
    }
    let late: Vec<_> = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e)
        .filter(|e| e.source_id == "incremental" && e.kind == SyncKind::Content)
        .collect();
    command(&commit, &["writer", "source", "retire", "incremental"]);
    publish(&commit);
    for id in &waiting {
        assert_eq!(resolved(&commit, id).await, (false, true), "{id}");
    }
    assert!(pending_envelopes(&commit).await.is_empty());
    let before = publication(&commit).await.0.content;
    publish(&commit);
    assert_eq!(publication(&commit).await.0.content, before);
    command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    for mut envelope in late {
        envelope.lease_generation += 9;
        listings::put_unconfirmed(&worker, envelope.clone()).await;
        envelope.sequence += 50;
        listings::put_unconfirmed(&worker, envelope).await;
    }
    publish(&commit);
    let left = envelopes(&commit).await;
    assert!(left.iter().all(|(_, e)| e.source_id != "incremental"));
    std::fs::write(root.join("sources/0.txt"), "fixture document 3").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    healthy(&commit);
    assert!(source_roots(&worker, "incremental").await.is_empty());
}

/// Before the first content, what a worker of a retired source left of an older
/// rejection generation, above the watermark, is never pending: a tick takes no
/// lease and writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_what_a_retired_source_left_makes_no_tick_write_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    for epoch in [1, 2] {
        read(&worker, &root, epoch, SyncKind::Permissions).await;
        expire_all(&commit).await;
        publish(&commit);
    }
    let last = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    for ahead in [1, 2] {
        let parts = put_permission_envelope(
            &worker,
            last.sequence + ahead,
            Some(last.id.clone()),
            1,
            &[("a", "left")],
        );
        assert_eq!(parts.await.rejection_generation, 0);
    }
    command(&commit, &["writer", "source", "retire", "incremental"]);
    publish(&commit);
    assert_eq!(observed_writes(&commit, 3), [""; 0]);
}

/// A copy has no chain: each source of it reads from its start, and what it
/// writes is published. So is what a namespace that is created again is given.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_copies_and_new_namespaces_start_without_a_watermark_on_storage() {
    let (worker, commit, root) = {
        let setup = setup_sized(Backend::selected(), 8);
        fixture_host_at(8, true, "watermark", setup)
    };
    // A namespace with identity inputs, which members make, is not copied.
    let kinds = [
        SyncKind::Content,
        SyncKind::Permissions,
        SyncKind::Reconcile,
    ];
    for epoch in [1, 2] {
        for kind in kinds {
            read(&worker, &root, epoch, kind).await;
        }
        publish(&commit);
    }
    let to = super::super::namespaces::elsewhere(&worker, "watermark-copy", None);
    super::super::namespaces::copied(&worker, &to);
    assert_eq!(stored(&to).await["chains"], json!({}));
    assert_eq!(open(&to).await, [""; 0]);
    for kind in kinds {
        let (sequence, _) = watermark(&commit, kind).await.unwrap();
        let next = read(&to, &root, 3, kind).await;
        assert!(next.sequence > sequence);
        publish(&to);
        assert_eq!(resolved(&to, &next.id).await, (true, false), "{kind:?}");
        assert_eq!(
            watermark(&to, kind).await,
            Some((next.sequence, next.id.clone()))
        );
    }
    assert_eq!(revisions(&rows(&to).await, "a"), ["x3"]);
    healthy(&to);

    // The log of a worker of the namespace before, put back by a late write.
    let old: Vec<_> = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e)
        // A permissions envelope of another worker holds the first read back.
        .filter(|e| e.source_id == "incremental" && e.kind != SyncKind::Permissions)
        .collect();
    let export = root.join("export");
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    super::super::namespaces::export_namespace(store.as_ref(), &ns, &export).await;
    command(
        &commit,
        &[
            "writer",
            "namespace",
            "delete",
            "--export",
            export.to_str().unwrap(),
        ],
    );
    command(&worker, &["writer", "namespace", "create"]);
    for mut envelope in old {
        envelope.lease_generation += 5;
        listings::put_unconfirmed(&worker, envelope).await;
    }
    let mut lasts = Vec::new();
    for kind in kinds {
        lasts.push(read(&worker, &root, 4, kind).await);
    }
    publish(&commit);
    for last in lasts {
        assert_eq!(resolved(&commit, &last.id).await, (true, false));
    }
    assert_eq!(revisions(&rows(&worker).await, "a"), ["x4"]);
    assert_prefixes(&commit).await;
}

/// Sources whose IDs are prefixes of one another, end in the name of a kind or
/// look like a position have chains of their own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_sources_with_ids_that_look_alike_have_their_own_watermarks_on_storage() {
    let (worker, commit, root) = listings::published();
    let alike = [
        "incremental-content",
        "incremental-content-0000000000000001",
        "incremental_content",
        "increment",
    ];
    for id in alike {
        add_source(&worker, id);
    }
    for epoch in 3..6 {
        source(&root, epoch, &format!("x{epoch}"));
        // The chain of the first one is longer than those of the others.
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
    }
    for id in alike {
        source(&root, 7, "x7");
        worker_sync(&worker, &[id, "--kind", "content"]);
        let waiting = pending_envelopes(&commit).await;
        assert_eq!(waiting.len(), 1, "{id}");
        assert!(waiting[0].source_id == id && waiting[0].sequence <= 3);
        publish(&commit);
        assert_eq!(source_roots(&worker, id).await, ["a", "b"]);
        assert_eq!(
            stored(&commit).await["chains"][id]["content"]["id"],
            waiting[0].envelope_id.as_str()
        );
        healthy(&commit);
    }
}

/// A worker and a commit that storage cuts at any write of theirs, of every kind, of
/// which one is refused in turn: every link is taken once, and nothing that waits
/// is lost.
async fn cut_anywhere(cut: members::Cut) {
    let (worker, commit, root) = all_kinds().await;
    let mut epoch = 10;
    let cut_at = |config: &Path, writes, command: &dyn Fn(&Path) -> std::process::Output| {
        members::cut(config, writes, cut, command).1
    };
    for kind in KINDS {
        for writes in 0.. {
            epoch += 1;
            source(&root, epoch, &format!("x{epoch}"));
            let was = cut_at(&worker, writes, &|config| sync(config, kind));
            publish(&commit);
            assert_prefixes(&commit).await;
            healthy(&commit);
            if !was {
                assert!(writes > 2, "{kind:?}: {writes} writes of a read");
                break;
            }
        }
    }
    for writes in 0.. {
        epoch += 1;
        let mut lasts = Vec::new();
        for kind in KINDS {
            lasts.push((kind, read(&worker, &root, epoch, kind).await));
        }
        let refused = KINDS[writes % 4];
        for envelope in pending_envelopes(&commit).await {
            if envelope.kind == refused {
                expire(&commit, &envelope).await;
            }
        }
        let was = cut_at(&commit, writes, &listings::commit_at);
        assert_prefixes(&commit).await;
        publish(&commit);
        assert_prefixes(&commit).await;
        // The replacement, which the content of a refused authorization waits for.
        epoch += 1;
        let last = read(&worker, &root, epoch, refused).await;
        publish(&commit);
        assert_eq!(resolved(&commit, &last.id).await, (true, false));
        assert_eq!(open(&commit).await, [""; 0], "{refused:?}, {writes} writes");
        for (kind, last) in lasts {
            assert_eq!(
                resolved(&commit, &last.id).await,
                (kind != refused, kind == refused),
                "{kind:?} of {refused:?}, {writes} writes"
            );
        }
        assert_prefixes(&commit).await;
        healthy(&commit);
        if !was {
            assert!(writes > 4, "{writes} writes of a commit");
            break;
        }
    }
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_death_before_any_write_loses_nothing_on_storage() {
    cut_anywhere(members::Cut::Before).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_death_after_any_write_loses_nothing_on_storage() {
    cut_anywhere(members::Cut::After).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_answer_to_any_write_loses_nothing_on_storage() {
    cut_anywhere(members::Cut::Answer).await;
}

/// The same before the first content, where the head holds what is refused: reads
/// are refused, then the content that publishes the rest comes. Each cut has a
/// fixture of its own.
#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn incremental_a_first_publication_cut_at_any_write_loses_nothing_on_storage() {
    use crate::dense_path::sweep::{Position, sweep};
    for cut in [members::Cut::After, members::Cut::Answer] {
        sweep(|writes| async move {
            let setup = setup_sized(Backend::selected(), 8);
            let (worker, commit, root) = fixture_host_at(8, false, "watermark", setup);
            drop_other_sources(&worker).await;
            read(&worker, &root, 1, SyncKind::Permissions).await;
            expire_all(&commit).await;
            let refusing = members::cut(&commit, writes, cut, listings::commit_at).1;
            assert_prefixes(&commit).await;
            publish(&commit);
            assert_prefixes(&commit).await;
            let mut lasts = Vec::new();
            for kind in KINDS {
                lasts.push(read(&worker, &root, 2, kind).await);
            }
            let first = members::cut(&commit, writes, cut, listings::commit_at).1;
            assert_prefixes(&commit).await;
            publish(&commit);
            assert_prefixes(&commit).await;
            for last in lasts {
                assert_eq!(
                    resolved(&commit, &last.id).await,
                    (true, false),
                    "{cut:?}, {writes} writes: {}",
                    last.id
                );
            }
            healthy(&commit);
            if !refusing && !first {
                assert!(writes > 4, "{cut:?}: {writes} writes of a commit");
                return Position::Last(());
            }
            Position::Cut(())
        });
    }
}

/// A rejection is open until a complete read of a newer generation is published,
/// whatever is published meanwhile and after maintenance, and the content of its
/// source waits for that; a replaced one costs a commit nothing. However many
/// reads fail, the list holds two of a chain.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_open_rejections_are_bounded_and_hold_until_replaced_on_storage() {
    let (worker, commit, root) = listings::published();
    let mut open_before = Vec::new();
    for epoch in (2..14).step_by(2) {
        read(&worker, &root, epoch, SyncKind::Permissions).await;
        read(&worker, &root, epoch + 1, SyncKind::Permissions).await;
        let waiting = expire_all(&commit).await;
        publish(&commit);
        let mut found = open(&commit).await;
        found.sort();
        let mut expected = vec![waiting[0].clone(), waiting[waiting.len() - 1].clone()];
        expected.sort();
        assert_eq!(found, expected);
        open_before = expected;
    }
    let held = read(&worker, &root, 20, SyncKind::Content).await;
    for text in 2..6 {
        std::fs::write(
            root.join("sources/0.txt"),
            format!("fixture document {text}"),
        )
        .unwrap();
        worker_sync(&worker, &["allowed", "--kind", "content"]);
        publish(&commit);
        assert_eq!(open(&commit).await, open_before);
    }
    aged(&commit);
    assert_eq!(open(&commit).await, open_before);
    assert_eq!(resolved(&commit, &held.id).await, (false, false));
    assert_eq!(revisions(&rows(&worker).await, "a"), ["r1"]);
    read(&worker, &root, 30, SyncKind::Permissions).await;
    let after = read(&worker, &root, 31, SyncKind::Content).await;
    publish(&commit);
    assert!(
        open(&commit)
            .await
            .iter()
            .all(|id| id.contains("-content-"))
    );
    // The content that expired behind the rejection, and what was read after it,
    // is replaced as well.
    for id in [&held, &after] {
        assert_eq!(resolved(&commit, &id.id).await, (false, true));
    }
    read(&worker, &root, 32, SyncKind::Content).await;
    publish(&commit);
    assert_eq!(open(&commit).await, [""; 0]);
    assert_eq!(revisions(&rows(&worker).await, "a"), ["x32"]);
    healthy(&commit);
}

/// A read that a worker confirmed after a commit rejected the one before it, and
/// before it knew, is of the rejected generation: it is refused, and read again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_read_of_a_rejected_generation_is_refused_on_storage() {
    let (worker, commit, root) = listings::published();
    read(&worker, &root, 2, SyncKind::Permissions).await;
    let rejected = expire_all(&commit).await;
    publish(&commit);
    let mut cursor = cursor_of(&worker, SyncKind::Permissions).await;
    let last = cursor.last.clone().unwrap();
    let late = put_permission_envelope(
        &worker,
        last.sequence + 1,
        Some(last.id),
        cursor.lease.as_ref().unwrap().epoch,
        &[("a", "late")],
    )
    .await;
    cursor.sequence = late.sequence;
    cursor.last = Some(fyrr_core::connector::LastEnvelope {
        sequence: late.sequence,
        id: late.envelope_id.clone(),
    });
    put_cursor(&worker, &cursor).await;
    publish(&commit);
    assert_eq!(resolved(&commit, &late.envelope_id).await, (false, true));
    assert!(!row_readers(&rows(&worker).await, "a").is_empty());
    assert_eq!(open(&commit).await, [rejected[0].clone(), late.envelope_id]);
    read(&worker, &root, 3, SyncKind::Permissions).await;
    publish(&commit);
    assert_eq!(open(&commit).await, [""; 0]);
    healthy(&commit);
}

/// A manifest without watermarks, or without its open rejections, is refused: it is
/// never read as one that took nothing, or rejected nothing, and nothing is deleted.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_manifest_without_watermarks_is_refused_on_storage() {
    use futures::TryStreamExt;
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let manifest = publication(&commit).await.0.content.unwrap().manifest;
    let path = object_store::path::Path::from(format!("{ns}/{manifest}"));
    let whole = stored(&commit).await;
    let objects = async || {
        let mut paths = Vec::new();
        for prefix in ["envelopes", "identity", "policy", "publications"] {
            let listed = store.list(Some(&ns.clone().join(prefix)));
            paths.extend(
                listed
                    .map_ok(|o| o.location)
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            );
        }
        paths.sort();
        paths
    };
    let before = objects().await;
    for field in ["chains", "open_rejections"] {
        let mut older = whole.clone();
        older.as_object_mut().unwrap().remove(field);
        store
            .put(&path, serde_json::to_vec(&older).unwrap().into())
            .await
            .unwrap();
        for action in ["commit", "status", "maintain"] {
            let args = ["writer", action];
            let output = host_command(&commit).args(args).output().unwrap();
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !output.status.success() && stderr.contains("publication_invalid"),
                "{args:?}: {stderr}"
            );
        }
        let output = sync(&worker, SyncKind::Content);
        assert!(String::from_utf8_lossy(&output.stdout).contains("publication_invalid"));
        assert_eq!(objects().await, before);
    }
}

/// What `writer commit --receipt` answers of `id`: the publication, or the code.
fn receipt(commit: &Path, id: &str) -> Result<String, String> {
    let output = host_command(commit)
        .args(["writer", "commit", "--receipt", id])
        .output()
        .unwrap();
    if output.status.success() {
        let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(
            answer["envelope_ids"]
                .as_array()
                .unwrap()
                .contains(&id.into())
        );
        return Ok(answer["publication_id"].as_str().unwrap().into());
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let code = stderr.lines().rfind(|line| line.starts_with("error: "));
    Err(code.unwrap()["error: ".len()..].to_owned())
}

/// Content of another source, published.
fn published_elsewhere(worker: &Path, commit: &Path, root: &Path, text: usize) {
    let file = root.join("sources/0.txt");
    std::fs::write(file, format!("fixture document {text}")).unwrap();
    worker_sync(worker, &["allowed", "--kind", "content"]);
    publish(commit);
}

/// A receipt is of an envelope that a kept publication applied. One that was refused,
/// that is dead or that waits has none, and of one that was taken before the kept
/// history nothing is known, unless its rejection is open.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_receipts_inside_and_outside_the_kept_history_on_storage() {
    let (worker, commit, root) = listings::published();
    // Of the first publication, which took the content of the other sources.
    let (_, first) = (envelopes(&worker).await.into_iter())
        .find(|(_, e)| e.source_id == "allowed" && e.kind == SyncKind::Content)
        .unwrap();
    let dead_first = twin(&worker, &first.envelope_id, |g| g + 1).await;
    let applied = read(&worker, &root, 2, SyncKind::Content).await.id;
    publish(&commit);
    let by = publication(&commit).await.1.publication_id;
    let dead = twin(&worker, &applied, |g| g + 1).await;
    read(&worker, &root, 3, SyncKind::Permissions).await;
    let refused = expire_all(&commit).await;
    publish(&commit);
    read(&worker, &root, 4, SyncKind::Permissions).await;
    publish(&commit);
    let open_one = change_a(&worker, &root, 5, "r0").await;
    publish(&commit);
    assert_eq!(open(&commit).await, std::slice::from_ref(&open_one));
    let unpublished = Err("receipt_unpublished".to_owned());
    let expired = Err("receipt_expired".to_owned());
    let waits = read(&worker, &root, 6, SyncKind::Members).await.id;
    for (id, answer) in [
        (&applied, Ok(by.clone())),
        (&dead, unpublished.clone()),
        (&dead_first, unpublished.clone()),
        (&refused[0], unpublished.clone()),
        (&open_one, unpublished.clone()),
        (&waits, unpublished.clone()),
    ] {
        assert_eq!(receipt(&commit, id), answer, "inside: {id}");
    }
    published_elsewhere(&worker, &commit, &root, 2);
    fyrr_core::clock::advance(std::time::Duration::from_secs(25 * 3600)).unwrap();
    published_elsewhere(&worker, &commit, &root, 3);
    for _ in 0..2 {
        command(&commit, &["writer", "maintain"]);
    }
    let waits = read(&worker, &root, 7, SyncKind::Members).await.id;
    for (id, answer) in [
        (&applied, expired.clone()),
        (&dead, expired.clone()),
        (&dead_first, expired.clone()),
        (&refused[0], expired.clone()),
        (&open_one, unpublished.clone()),
        (&waits, unpublished.clone()),
    ] {
        assert_eq!(receipt(&commit, id), answer, "outside: {id}");
    }
    assert_eq!(
        receipt(&commit, &format!("env-{}", "0".repeat(32))),
        Err("envelope_id_invalid".into())
    );
}

/// A purge deletes the data files of what waits and of what was refused and replaced,
/// also when it is cut at any delete and run again. What a worker of the source puts
/// late goes with its data files, also what is at or below the watermark: a dead one,
/// or one that was refused. The files that a kept version names stay until it goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_purge_deletes_the_files_no_kept_version_names_on_storage() {
    use futures::TryStreamExt;
    // The first publication takes the data files of its envelopes as they are.
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, false, "watermark", setup);
    let applied = read(&worker, &root, 1, SyncKind::Content).await.id;
    publish(&commit);
    let refused = change_a(&worker, &root, 3, "r0").await;
    publish(&commit);
    read(&worker, &root, 4, SyncKind::Content).await;
    publish(&commit);
    assert_eq!(open(&commit).await, [""; 0]);
    let waits = read(&worker, &root, 5, SyncKind::Content).await.id;
    let of = |log: &[(object_store::path::Path, PreparedEnvelope)], id: &str| {
        let found = log.iter().find(|(_, e)| e.envelope_id == id);
        found.unwrap().1.clone()
    };
    let log = envelopes(&worker).await;
    let (taken, rejected) = (of(&log, &applied), of(&log, &refused));
    let waits = of(&log, &waits);
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let data = |name: &str| object_store::path::Path::from(format!("{ns}/dataset.lance/{name}"));
    let file = |e: &PreparedEnvelope| match &e.payload {
        EnvelopePayload::Content(payload) => payload.fragments[0].files[0].path.clone(),
        _ => unreachable!(),
    };
    for envelope in [&taken, &rejected, &waits] {
        store.head(&data(&file(envelope))).await.unwrap();
    }
    let purge = ["writer", "source", "purge", "incremental", "--confirm"];
    let mut cuts = 0;
    for deletes in 0.. {
        let seen = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = seen.clone();
        let hook: crate::dense_path::boundary::BoundaryHook =
            std::sync::Arc::new(move |request, _, after| {
                !after
                    && request.starts_with("DELETE ")
                    && count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= deletes
            });
        let (endpoint, proxy) = crate::dense_path::boundary::proxy_at_boundary(
            std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            hook,
        );
        let config = crate::dense_path::boundary::proxied(&commit, &endpoint);
        let output = host_command(&config).args(purge).output().unwrap();
        drop(proxy);
        fyrr_core::clock::advance(std::time::Duration::from_secs(120)).unwrap();
        if output.status.success() {
            break;
        }
        cuts += 1;
        assert!(cuts < 50, "a purge that never succeeds");
    }
    assert!(cuts > 3, "{cuts} deletes of a purge");
    for envelope in [&rejected, &waits] {
        let name = file(envelope);
        assert!(store.head(&data(&name)).await.is_err(), "{name} is left");
    }
    let kept = file(&taken);
    store.head(&data(&kept)).await.unwrap();
    // Each with a data file of its own, but for the one that was applied.
    let mut gone = Vec::new();
    for (n, (from, sequence, generation)) in [
        (&taken, taken.sequence, 9),
        (&rejected, rejected.sequence, 0),
        (&taken, taken.sequence + 50, 9),
    ]
    .into_iter()
    .enumerate()
    {
        let mut late = from.clone();
        late.sequence = sequence;
        late.lease_generation += generation;
        let EnvelopePayload::Content(payload) = &mut late.payload else {
            unreachable!()
        };
        let path = &mut payload.fragments[0].files[0].path;
        let name = format!("data/late-{n}.lance");
        let bytes = store
            .get(&data(&kept))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        store.put(&data(&name), bytes.into()).await.unwrap();
        path.clone_from(&name);
        gone.push(name);
        listings::put_unconfirmed(&worker, late).await;
    }
    listings::put_unconfirmed(&worker, taken).await;
    publish(&commit);
    for name in &gone {
        assert!(store.head(&data(name)).await.is_err(), "{name} is left");
    }
    store.head(&data(&kept)).await.unwrap();
    let left = envelopes(&commit).await;
    assert!(left.iter().all(|(_, e)| e.source_id != "incremental"));
    fyrr_core::clock::advance(std::time::Duration::from_secs(25 * 3600)).unwrap();
    published_elsewhere(&worker, &commit, &root, 2);
    for _ in 0..3 {
        command(&commit, &["writer", "maintain"]);
    }
    assert!(store.head(&data(&kept)).await.is_err(), "{kept} is left");
    let files: Vec<_> = store
        .list(Some(&ns.clone().join("evidence")))
        .try_collect()
        .await
        .unwrap();
    assert!(files.is_empty());
}

/// After many publications a namespace has no object that grows with them but those
/// that maintenance cuts, the served manifest is as small as before, and a rejected
/// permissions read still holds back the content of its source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_many_publications_leave_no_evidence_on_storage() {
    use futures::TryStreamExt;
    const PUBLICATIONS: u64 = 30;
    let (worker, commit, root) = listings::published();
    read(&worker, &root, 2, SyncKind::Permissions).await;
    expire_all(&commit).await;
    publish(&commit);
    let rejections = open(&commit).await;
    let held = read(&worker, &root, 3, SyncKind::Content).await;
    let before = stored(&commit).await;
    let texts = [&worker, &commit].map(|config| std::fs::read_to_string(config).unwrap());
    one_row_groups(&worker);
    one_row_groups(&commit);
    for n in 0..PUBLICATIONS {
        let file = root.join(format!("sources/new-{n}.txt"));
        std::fs::write(file, "fixture document 7").unwrap();
    }
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    let after = stored(&commit).await;
    let sequence = |manifest: &Value| manifest["sequence"].as_u64().unwrap();
    assert!(
        sequence(&after) >= sequence(&before) + PUBLICATIONS,
        "{after}"
    );
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let evidence: Vec<_> = store
        .list(Some(&ns.join("evidence")))
        .try_collect()
        .await
        .unwrap();
    assert!(evidence.is_empty());
    for field in ["chains", "open_rejections", "envelope_ids"] {
        let size = |manifest: &Value| manifest[field].to_string().len();
        assert!(size(&after) <= size(&before) + 200, "{field}: {after}");
    }
    assert_eq!(open(&commit).await, rejections);
    assert_eq!(resolved(&commit, &held.id).await, (false, false));
    for (config, text) in [&worker, &commit].into_iter().zip(&texts) {
        std::fs::write(config, text).unwrap();
    }
    read(&worker, &root, 4, SyncKind::Permissions).await;
    publish(&commit);
    assert_eq!(resolved(&commit, &held.id).await, (true, false));
    healthy(&commit);
}

/// Over a manifest of a newer minor, which may tell otherwise what is taken, `writer
/// maintain` fails and deletes no envelope, also when all of them are old.
async fn refuses_a_newer_manifest(worker: &Path, commit: &Path) {
    let loaded = fyrr_core::config::load(worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let manifest = publication(commit).await.0.content.unwrap().manifest;
    let path = object_store::path::Path::from(format!("{ns}/{manifest}"));
    let current = stored(commit).await;
    let mut newer = current.clone();
    let version = current["schema_version"].as_str().unwrap();
    let (major, minor) = version.split_once('.').unwrap();
    newer["schema_version"] = format!("{major}.{}", minor.parse::<u16>().unwrap() + 1).into();
    let put = async |manifest: &Value| {
        let bytes = serde_json::to_vec(manifest).unwrap();
        store.put(&path, bytes.into()).await.unwrap();
    };
    put(&newer).await;
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    let log = envelope_ids(worker).await;
    let output = host_command(commit)
        .args(["writer", "maintain"])
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("newer_release_required"), "{stderr}");
    assert_eq!(envelope_ids(worker).await, log);
    put(&current).await;
}

/// Cleanup leaves the envelope at each watermark, whose lease generation a cursor
/// that is lost then follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_cleanup_keeps_the_envelope_at_the_watermark_on_storage() {
    for kind in [SyncKind::Content, SyncKind::Members, SyncKind::Reconcile] {
        let (worker, commit, root) = all_kinds().await;
        for epoch in 3..6 {
            read(&worker, &root, epoch, kind).await;
            publish(&commit);
        }
        let before = cursor_of(&worker, kind).await.lease.unwrap().epoch;
        refuses_a_newer_manifest(&worker, &commit).await;
        aged(&commit);
        let mut kept = BTreeSet::new();
        for kind in KINDS {
            kept.insert(watermark(&commit, kind).await.unwrap().1);
        }
        let log = envelope_ids(&worker).await;
        let own: BTreeSet<_> = log
            .into_iter()
            .filter(|id| id.starts_with("env-incremental-"))
            .collect();
        assert_eq!(own, kept, "{kind:?}");
        lose_cursor(&worker, kind).await;
        read(&worker, &root, 7, kind).await;
        let after = cursor_of(&worker, kind).await.lease.unwrap().epoch;
        assert!(after > before, "{kind:?}: {after} after {before}");
        publish(&commit);
        healthy(&commit);
    }
}

/// The first reads of a new source read no envelope that is taken, and none of
/// another source that waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_the_first_read_of_a_source_reads_none_of_another_on_storage() {
    let (worker, commit, root) = all_kinds().await;
    for kind in KINDS {
        read(&worker, &root, 3, kind).await;
    }
    let others = envelope_ids(&worker).await;
    add_source(&worker, "second");
    for kind in KINDS {
        let (counted, requests, _proxy) = observed(&worker);
        worker_sync(&counted, &["second", "--kind", kind.as_str()]);
        let requests = requests.lock().unwrap().clone();
        let count = |id: &String| {
            let name = format!("/envelopes/{id}.json ");
            let reads = requests
                .iter()
                .filter(|r| r.starts_with("GET ") && r.contains(&name));
            reads.count()
        };
        for id in &others {
            assert_eq!(count(id), 0, "{kind:?}: {id}");
        }
    }
    publish(&commit);
    healthy(&commit);
}

/// A permissions read refused for its lost cursor before the first content reads one
/// envelope, whatever the head took of its chain.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_permissions_cursor_reads_what_waits_first_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    for epoch in 1..=3 {
        read(&worker, &root, epoch, SyncKind::Permissions).await;
    }
    expire_all(&commit).await;
    publish(&commit);
    read(&worker, &root, 4, SyncKind::Permissions).await;
    lose_cursor(&worker, SyncKind::Permissions).await;
    let (counted, requests, _proxy) = observed(&worker);
    let refused = sync(&counted, SyncKind::Permissions);
    assert!(String::from_utf8_lossy(&refused.stdout).contains("permission_cursor_lost"));
    let mut reads = requests.lock().unwrap().clone();
    reads.retain(|r| r.starts_with("GET ") && r.contains("/envelopes/env-"));
    assert_eq!(reads.len(), 1, "{reads:?}");
}

/// A manifest of the build before, which still names its receipt sets, is read as any
/// other, and maintenance deletes nothing of what it names there.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_manifest_with_receipt_sets_is_read_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let manifest = publication(&commit).await.0.content.unwrap().manifest;
    let path = object_store::path::Path::from(format!("{ns}/{manifest}"));
    let sets = ns.clone().join("evidence").join("1-x.json");
    store.put(&sets, "{}".into()).await.unwrap();
    let mut older = stored(&commit).await;
    older["envelope_evidence"] = json!({
        "checkpoint": {"generation": 1, "object": "evidence/1-x.json", "digest": "x"},
        "applied_since": [], "rejected_since": []});
    store
        .put(&path, serde_json::to_vec(&older).unwrap().into())
        .await
        .unwrap();
    healthy(&commit);
    let next = read(&worker, &root, 2, SyncKind::Content).await;
    publish(&commit);
    assert_eq!(resolved(&commit, &next.id).await, (true, false));
    command(&commit, &["writer", "maintain"]);
    store.head(&sets).await.unwrap();
    healthy(&commit);
}
