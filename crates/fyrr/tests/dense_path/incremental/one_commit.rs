//! What one commit of many envelopes publishes: each as it says, also when more
//! arrive or the lease is lost while it reads.
use super::*;

#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn incremental_unchanged_upsert_still_protects_pending_reconciliation_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "presence-fixture", setup);
    input(
        &root,
        json!({"epoch":1,"content":[[doc("present","r1","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content", "--full"]);
    publish(&commit);
    assert_eq!(roots(&rows(&worker).await), ["present"]);
    input(
        &root,
        json!({"epoch":2,"listing":[{"last":true,"complete":true,"roots":[]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "reconcile", "--full"]);
    // The connector observes the document after the listing started, unchanged.
    input(
        &root,
        json!({"epoch":3,"content":[[doc("present","r1","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content", "--full"]);
    publish(&commit);
    assert_eq!(
        roots(&rows(&worker).await),
        ["present"],
        "an unchanged observed root must not be reconciled away"
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// The same commits on main and on a branch give the same publications: an envelope
/// that arrives while a commit reads the log, and a lease that another commit takes over
/// after the log is listed under it. What each publication took, in order, and whether
/// each commit succeeded, are fixed.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_envelopes_arriving_or_a_lease_lost_mid_pass_publish_as_on_main_on_storage() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    sync_envelopes(&worker, &root, "before", 20);
    // Five more arrive at the first envelope read.
    let arrived = Arc::new(AtomicUsize::new(0));
    let (late_worker, late_root, seen) = (worker.clone(), root.to_path_buf(), arrived.clone());
    let (_, first) = listings::counted_with(&commit, listings::commit_at, move |request, _| {
        if request == "GET envelopes" && seen.fetch_add(1, Ordering::SeqCst) == 0 {
            sync_envelopes(&late_worker, &late_root, "during", 5);
        }
    });
    let after_arrival = taken_sequences(&commit).await;
    publish(&commit);
    let after_rest = taken_sequences(&commit).await;
    // Another commit takes the lease over once this one has listed the log under it.
    sync_envelopes(&worker, &root, "contested", 20);
    let lists = Arc::new(AtomicUsize::new(0));
    let (other, seen) = (commit.clone(), lists.clone());
    let (_, contested) = listings::counted_with(&commit, listings::commit_at, move |request, _| {
        if request == "LIST envelopes" && seen.fetch_add(1, Ordering::SeqCst) == 1 {
            fyrr_core::clock::advance(Duration::from_secs(150)).unwrap();
            assert!(listings::commit_at(&other).status.success());
        }
    });
    publish(&commit);
    let probe = json!({
        "first_succeeded": first.status.success(),
        "after_arrival": after_arrival,
        "after_rest": after_rest,
        "contested_succeeded": contested.status.success(),
        "final": taken_sequences(&commit).await,
    });
    // As on main: what arrived before the log was listed under the lease is taken with
    // the rest, in order; the commit that lost its lease publishes nothing, and the one
    // that took it over publishes what waited.
    let (first, contested): (Vec<u64>, Vec<u64>) = ((1..=25).collect(), (26..=45).collect());
    assert_eq!(
        probe,
        json!({
            "first_succeeded": true,
            "after_arrival": [[], first],
            "after_rest": [[], first],
            "contested_succeeded": false,
            "final": [[], first, contested],
        })
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// One commit of many envelopes of two sources: upserts, deletes, a document that a
/// later envelope names again, a refused and a quarantined one, with a permissions
/// read beside them, is served as each envelope says, in its order.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_one_commit_of_mixed_envelopes_is_served_as_each_says_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "mixed-fixture", setup);
    for config in [&worker, &commit] {
        add_source(config, "second");
        let text = std::fs::read_to_string(config).unwrap();
        let bound = "[writer]\ndocument_max_bytes='1KiB'\n[reader]";
        std::fs::write(config, text.replace_exactly("[reader]", bound, 1)).unwrap();
    }
    let (one, two) = ("fixture document 2", "fixture document 3");
    let reads = |readers: &[&str]| -> Vec<Value> {
        ["kept", "gone", "twice", "refused", "long", "narrowed"]
            .iter()
            .map(|id| json!({"id":id,"revision":format!("p{}", readers.len()),"readers":readers}))
            .collect()
    };
    input(
        &root,
        json!({"epoch":1,"permissions":[reads(&["grp:group"])],"content":[
            [doc("kept", "r1", one), doc("gone", "r1", one), doc("twice", "r1", one)],
            [doc("refused", "r1", one), doc("long", "r1", one), doc("narrowed", "r1", one)],
        ]}),
    );
    let sync = |source: &str, kinds: &[&str]| {
        let mut arguments = vec![source];
        arguments.extend(kinds.iter().flat_map(|kind| ["--kind", kind]));
        worker_sync(&worker, &arguments);
    };
    for source in ["incremental", "second"] {
        sync(source, &["content", "permissions"]);
    }
    publish(&commit);

    let ordered = |id, revision, text, order: u32| {
        let mut document = doc(id, revision, text);
        document["revision_order"] = json!(order);
        document
    };
    let mut content = vec![
        json!([doc("kept", "r2", two)]),
        json!([{"id":"gone","delete":true,"revision":"r2"}]),
        json!([ordered("twice", "r2", one, 1)]),
        json!([ordered("twice", "r3", two, 2)]),
        json!([{"id":"new","delete":true,"revision":"r1"}, doc("new-b", "r1", one)]),
        json!([doc("new", "r2", two)]),
        json!([doc("long", "r2", &"x".repeat(2000))]),
        json!([{"id":"narrowed","revision":"r2","texts":[two],"readers":["grp:other"]}]),
    ];
    content.extend((0..20).map(|n| json!([doc(&format!("many-{n}"), "r1", one)])));
    let mut refused = doc("refused", "r2", two);
    refused["expected_prior_revision"] = json!("never");
    content.push(json!([refused]));
    input(
        &root,
        json!({"epoch":2,"content":content,"permissions":[reads(&["grp:group", "usr:u"])]}),
    );
    sync("incremental", &["content", "permissions"]);
    sync("second", &["content"]);
    publish(&commit);

    // The permissions read of the first source alone was published, before its
    // content, which states readers of its own and so narrows what the read stated.
    // Publication 5 is the one commit; what it does not change is of publication 3.
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (_, manifest) = publication(&worker).await;
    let (group, nobody) = (&["grp:group"][..], &[][..]);
    for (source, read) in [
        ("incremental", &["grp:group", "usr:u"][..]),
        ("second", group),
    ] {
        let mut expected: Vec<_> = [
            ("kept", "r2", two, group, 5),
            ("long", "r1", one, read, 3),
            ("narrowed", "r2", two, nobody, 5),
            ("new", "r2", two, nobody, 5),
            ("new-b", "r1", one, group, 5),
            ("refused", "r1", one, read, 3),
            ("twice", "r3", two, group, 5),
        ]
        .map(|(id, revision, text, readers, at)| (id.to_owned(), revision, text, readers, at))
        .to_vec();
        expected.extend((0..20).map(|n| (format!("many-{n}"), "r1", one, group, 5)));
        expected.sort();
        let batch = source_rows(&worker, source).await;
        let column = |name| fyrr_writer::apply::strings(&batch, name).unwrap();
        let mut served: Vec<_> = (0..batch.num_rows()).collect();
        served.sort_by_key(|row| column("root_id").value(*row));
        assert_eq!(served.len(), expected.len(), "{source}");
        for (row, (id, revision, text, readers, at)) in served.into_iter().zip(expected) {
            let readers: Vec<_> = readers.iter().map(|r| (*r).to_owned()).collect();
            let hasher = fyrr_reader::storage::Hasher::new(&loaded.config);
            let rights = fyrr_writer::apply::SourceTokens::new(&loaded.config, &hasher, source)
                .readers(&readers, &[]);
            assert_eq!(column("root_id").value(row), id, "{source}");
            assert_eq!(column("source_revision").value(row), revision, "{id}");
            assert_eq!(column("searchable_text").value(row), text, "{id}");
            let mut tokens = fyrr_writer::apply::tokens(&batch, row).unwrap();
            tokens.sort();
            assert_eq!(tokens, rights.unwrap(), "{id}");
            let state = fyrr_writer::apply::state(&batch, row).unwrap();
            assert_eq!(state.publication_sequence, at, "{id}");
        }
        let deleted = source_rows(&worker, &fyrr_writer::apply::state_source(source)).await;
        assert_eq!(roots(&deleted), ["gone"], "{source}");
        let state = fyrr_writer::apply::state(&deleted, 0).unwrap();
        assert_eq!(
            (state.delete_sequence, state.publication_sequence),
            (Some(4), 5)
        );
        assert_eq!(manifest.chains[source][&SyncKind::Content].sequence, 31);
    }
    // Each source's refused envelope, its last, alone was rejected.
    let rejected: Vec<_> = (manifest.open_rejections.iter())
        .map(|id| fyrr_core::envelope::chain_position(id).unwrap())
        .map(|at| (at.source_id, at.sequence))
        .collect();
    assert_eq!(rejected, [("incremental", 31), ("second", 31)]);
    std::fs::remove_dir_all(root).unwrap();
}
