//! A members read or a listing in parts is rejected or applied whole: a part
//! over age, a part that lands late, and a commit that dies between its
//! publications.
use super::*;

/// A members read in two parts whose first part is over age: the commit rejects
/// it, and the part that ends the read is rejected with it, never applied
/// without it. `permissions`: a fresh permissions read is pending beside it.
async fn members_part_over_age(permissions: bool) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let members = async || {
        let mut found: Vec<_> = envelopes(&worker)
            .await
            .into_iter()
            .map(|(_, e)| e)
            .filter(|e| e.source_id == "incremental" && e.kind == SyncKind::Members)
            .collect();
        found.sort_by_key(|e| e.sequence);
        found
    };
    let known: BTreeSet<_> = members().await.into_iter().map(|e| e.envelope_id).collect();
    let mut read = json!({"epoch":2,"members":[
        {"last":false,"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],
         "groups":[{"id":"child","members":[]}]},
        {"last":true,"groups":[{"id":"group","members":["grp:child"]}]}]});
    if permissions {
        read["permissions"] = json!([[{"id":"b","revision":"p2","readers":["grp:group"]}]]);
    }
    input(&root, read);
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let read: Vec<_> = members()
        .await
        .into_iter()
        .filter(|e| !known.contains(&e.envelope_id))
        .collect();
    assert_eq!(read.len(), 2, "{read:?}");
    age(&worker, &read[0].envelope_id, 4).await;
    let mut beside = Vec::new();
    if permissions {
        let before: BTreeSet<_> = permission_envelopes(&worker)
            .await
            .into_iter()
            .map(|e| e.envelope_id)
            .collect();
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        beside = permission_envelopes(&worker)
            .await
            .into_iter()
            .filter(|e| !before.contains(&e.envelope_id))
            .collect();
        assert!(!beside.is_empty());
    }
    publish(&commit);
    let first = resolved(&commit, &read[0].envelope_id).await;
    let last = resolved(&commit, &read[1].envelope_id).await;
    let mut states = Vec::new();
    for e in &beside {
        states.push(resolved(&commit, &e.envelope_id).await);
    }
    assert_eq!(
        (first, last),
        ((false, true), (false, true)),
        "first part, last part; permissions read {states:?}"
    );
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_part_over_age_rejects_the_rest_of_its_read_on_storage() {
    members_part_over_age(false).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_part_over_age_rejects_the_rest_of_its_read_beside_permissions_on_storage()
 {
    members_part_over_age(true).await;
}

/// A part of a members read that is not there holds the read whole, also when the
/// other is over age: nothing of it is rejected or applied without the rest. Once
/// it is there the read is rejected whole, and its replacement is applied.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_read_waits_for_its_late_part_and_is_rejected_whole_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let members = async || {
        let mut found: Vec<_> = envelopes(&worker)
            .await
            .into_iter()
            .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Members)
            .collect();
        found.sort_by_key(|(_, e)| (e.rejection_generation, e.sequence));
        found
    };
    let known = members().await.len();
    input(
        &root,
        json!({"epoch":2,"members":[
        {"last":false,"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],
         "groups":[{"id":"child","members":[]}]},
        {"last":true,"groups":[{"id":"group","members":["grp:child"]}]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let read = members().await.split_off(known);
    assert_eq!(read.len(), 2, "{read:?}");
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, _) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    age(&worker, &read[0].1.envelope_id, 4).await;
    for (late, _) in &read {
        let bytes = store.get(late).await.unwrap().bytes().await.unwrap();
        store.delete(late).await.unwrap();
        publish(&commit);
        for (_, part) in &read {
            assert_eq!(
                resolved(&commit, &part.envelope_id).await,
                (false, false),
                "{late} is not there"
            );
        }
        let status = command(&commit, &["writer", "status"]);
        assert_eq!(
            status["blocked_sources"],
            json!(["incremental"]),
            "{status}"
        );
        store.put(late, bytes.into()).await.unwrap();
    }
    publish(&commit);
    for (_, part) in &read {
        assert_eq!(resolved(&commit, &part.envelope_id).await, (false, true));
    }
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let replacement = members().await.split_off(known + 2);
    assert!(!replacement.is_empty());
    publish(&commit);
    for (_, part) in &replacement {
        assert!(part.rejection_generation > read[1].1.rejection_generation);
        assert_eq!(resolved(&commit, &part.envelope_id).await, (true, false));
    }
}

/// A listing with a part over age, the first, a middle or the last one, is
/// rejected whole in one commit and deletes nothing. A newer listing of the
/// source that waits beside it, the content and the permissions are applied,
/// and the replacement of the rejected listing deletes what it does not name.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_is_rejected_whole_when_one_of_its_parts_is_on_storage() {
    use futures::TryStreamExt;
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    for (at, epoch) in [(0, 10), (1, 20), (2, 30)] {
        let known = listing_envelopes(&worker).await.len();
        list_a_in_parts(&worker, &root, epoch, 3);
        let parts: Vec<_> = listing_envelopes(&worker).await.split_off(known);
        assert_eq!(parts.len(), 3);
        age(&worker, &parts[at].1.envelope_id, 4).await;
        // One listing more waits, whole, and content and permissions beside it.
        let revision = format!("r{epoch}");
        input(
            &root,
            json!({"epoch":epoch + 1,
                "listing":[{"last":true,"complete":true,"roots":["a","b"]}],
                "content":[[doc("a",&revision,"fixture document 0")]],
                "permissions":[[{"id":"b","revision":format!("p{epoch}"),"readers":["grp:group"]}]]}),
        );
        for kind in ["reconcile", "content", "permissions"] {
            worker_sync(&worker, &["incremental", "--kind", kind]);
        }
        let beside: Vec<_> = pending_envelopes(&worker)
            .await
            .into_iter()
            .map(|e| e.envelope_id)
            .filter(|id| parts.iter().all(|(_, part)| part.envelope_id != *id))
            .collect();
        assert!(beside.len() >= 3, "{beside:?}");
        publish(&commit);
        for (_, part) in &parts {
            assert_eq!(
                resolved(&commit, &part.envelope_id).await,
                (false, true),
                "part {at} over age: {part:?}"
            );
        }
        for id in &beside {
            assert_eq!(resolved(&commit, id).await, (true, false), "{id}");
        }
        assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
        // All parts in the same publication.
        let loaded = fyrr_core::config::load(&worker).unwrap();
        let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let served = publication(&commit).await.0.content.unwrap().manifest;
        let manifests: Vec<_> =
            fyrr_reader::storage::manifest_chain(store, namespace, Some(served))
                .try_collect()
                .await
                .unwrap();
        let before = manifests.iter().find_map(|manifest| {
            let end = manifest.chains["incremental"].get(&SyncKind::Reconcile);
            let end = end.map_or(0, |end| end.sequence);
            (end < parts.last().unwrap().1.sequence).then_some(end)
        });
        assert!(before.unwrap() < parts[0].1.sequence, "part {at} over age");
        // The worker reads the listing again whole, from no cursor, in a newer
        // generation, and that listing is applied.
        let known = listing_envelopes(&worker).await.len();
        list_a_in_parts(&worker, &root, epoch + 2, 2);
        let replacement: Vec<_> = listing_envelopes(&worker).await.split_off(known);
        assert_eq!(replacement.len(), 2);
        assert_eq!(replacement[0].1.cursor.start, None, "part {at} over age");
        assert!(
            replacement[0].1.rejection_generation > parts[0].1.rejection_generation,
            "part {at} over age"
        );
        publish(&commit);
        for (_, part) in &replacement {
            assert_eq!(resolved(&commit, &part.envelope_id).await, (true, false));
        }
        assert_eq!(source_roots(&worker, "incremental").await, ["a"]);
        // `b` is back for the next listing.
        input(
            &root,
            json!({"epoch":epoch + 3,"content":[[doc("b",&revision,"fixture document 1")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
        assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    }
}

/// The last part of a listing lands after the commit that rejected its first one
/// for its age, when `replaced` after the replacement listing too: it is refused
/// and deletes nothing, and the replacement is applied.
async fn late_listing_part(replaced: bool) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    list_late(&worker, &root, &[vec![]], 1, async || {
        let first = listing_envelopes(&worker).await.remove(0).1.envelope_id;
        age(&worker, &first, 4).await;
        publish(&commit);
        assert_eq!(resolved(&commit, &first).await, (false, true));
    })
    .await;
    let late = listing_envelopes(&worker).await.pop().unwrap().1;
    let replace = async || {
        input(
            &root,
            json!({"epoch":3,"listing":[{"last":true,"complete":true,"roots":["a","b"]}]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "reconcile"]);
        listing_envelopes(&worker).await.pop().unwrap().1
    };
    let mut replacement = None;
    if replaced {
        replacement = Some(replace().await);
    }
    publish(&commit);
    assert_eq!(
        resolved(&commit, &late.envelope_id).await,
        (false, true),
        "late part"
    );
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    let replacement = match replacement {
        Some(replacement) => replacement,
        None => {
            let replacement = replace().await;
            publish(&commit);
            replacement
        }
    };
    assert!(replacement.rejection_generation > late.rejection_generation);
    assert_eq!(
        resolved(&commit, &replacement.envelope_id).await,
        (true, false),
        "replacement"
    );
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_late_part_of_a_rejected_listing_deletes_nothing_on_storage() {
    late_listing_part(false).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_late_part_of_a_rejected_listing_spares_its_replacement_on_storage() {
    late_listing_part(true).await;
}

/// The committer of a listing of two parts, whose deletes are over the rows of a
/// group, dies after `at` and the parts are over age when it runs again. With its
/// first part `published` the listing was accepted before the crash and is
/// finished; before that it is rejected whole and deletes nothing.
async fn interrupted_listing(at: &'static str, published: bool) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    one_row_groups(&commit);
    list_a_in_parts(&worker, &root, 3, 2);
    let parts = listing_envelopes(&worker).await;
    killed_commit(&commit, at).await;
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    let served = source_roots(&worker, "incremental").await;
    assert_eq!(served.len(), if published { 2 } else { 3 }, "{served:?}");
    publish(&commit);
    let mut states = Vec::new();
    for (_, part) in &parts {
        states.push(resolved(&commit, &part.envelope_id).await);
    }
    let roots = source_roots(&worker, "incremental").await;
    let expected: (_, &[&str]) = if published {
        ((true, false), &["a"])
    } else {
        ((false, true), &["a", "b", "c"])
    };
    assert_eq!(
        (states, roots),
        (
            vec![expected.0; 2],
            expected.1.iter().map(|id| id.to_string()).collect()
        ),
        "(applied, rejected) of the parts and the documents after {at}"
    );
    list_a_in_parts(&worker, &root, 4, 2);
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a"], "{at}");
}

/// Killed after the first delete, and after the manifest that no head names.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_interrupted_before_its_first_publication_deletes_nothing_on_storage()
{
    interrupted_listing("/_versions/", false).await;
    interrupted_listing("/publications/", false).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_interrupted_between_its_publications_is_finished_on_storage() {
    interrupted_listing("/head.json ", true).await;
}

/// The other parts of a listing land after a commit applied the first one, over
/// age or over the bounds of a group: the listing is finished.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_late_part_of_a_begun_listing_is_finished_on_storage() {
    for aged in [true, false] {
        let (worker, commit, root) = fixture();
        publish_initial(&worker, &commit, &root);
        list_late(
            &worker,
            &root,
            &[vec!["x", "y"], vec!["x", "y"]],
            2,
            async || {
                publish(&commit);
            },
        )
        .await;
        let parts = listing_envelopes(&worker).await;
        for (_, part) in &parts[..2] {
            assert_eq!(resolved(&commit, &part.envelope_id).await, (true, false));
        }
        if aged {
            // Cleanup keeps the parts that are taken, which the last one needs.
            for (_, part) in &parts {
                age(&worker, &part.envelope_id, 4).await;
            }
            command(&commit, &["writer", "maintain"]);
            command(&commit, &["writer", "maintain"]);
        } else {
            one_row_groups(&commit);
        }
        publish(&commit);
        for (_, part) in &parts {
            assert_eq!(
                resolved(&commit, &part.envelope_id).await,
                (true, false),
                "aged: {aged}, {part:?}"
            );
        }
        assert_eq!(source_roots(&worker, "incremental").await, ["a"]);
    }
}
