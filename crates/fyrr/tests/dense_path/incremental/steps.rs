//! A read over the bounds of an envelope or of the committer's group is put in
//! parts and published whole, its rows written in steps.
use super::*;

/// A content read of `a`, two rows with groups of two, and `b` is put as an
/// envelope per group, and the put of its second envelope fails: before storage
/// has it, or once storage has it and the answer is lost
/// (`applied_without_response`). The read fails; its first envelope starts at
/// the cursor, does not move it, and publishes `a` whole. The next read
/// publishes the rest with no envelope over a group, and a permission read of
/// both roots is one envelope, published in one publication.
async fn sub_envelope_cursor_recovery(applied_without_response: bool) {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let (worker, commit, root) = fixture();
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap().replace_exactly(
            "[reader]",
            "# fyrr-test-group-rows = 2\n[reader]",
            1,
        );
        std::fs::write(config, text).unwrap();
    }
    let text = "A".repeat(16384) + &"B".repeat(1000);
    let vector = root.embedding.vector("fixture query");
    for chunk in fyrr_writer::chunk::chunks(&text) {
        root.embedding.insert_both(chunk, vector.clone());
    }

    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2",&text),doc("b","r2","fixture document 2")]]}),
    );
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let hook: super::boundary::BoundaryHook = Arc::new(move |request, body, after| {
        request.starts_with("PUT ")
            && request.contains("/envelopes/")
            && after == applied_without_response
            && serde_json::from_slice::<PreparedEnvelope>(body)
                .ok()
                .is_some_and(|e| {
                    e.source_id == "incremental" && e.kind == SyncKind::Content && e.sequence == 3
                })
    });
    let (proxy, thread) = super::boundary::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let proxied = root.join("fault.toml");
    std::fs::write(
        &proxied,
        std::fs::read_to_string(&worker)
            .unwrap()
            .replace_exactly(&endpoint, &proxy, 1),
    )
    .unwrap();
    let output = super::hosts::worker_command(&proxied)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    stop.store(true, Ordering::SeqCst);
    drop(thread);
    let values = envelopes(&worker).await;
    let first = values
        .iter()
        .find(|(_, e)| {
            e.source_id == "incremental" && e.sequence == 2 && e.kind == SyncKind::Content
        })
        .unwrap();
    assert!(!first.1.advances_cursor);
    assert_eq!(first.1.cursor.start.as_deref(), Some("1-0"));
    publish(&commit);
    let batch = rows(&worker).await;
    assert_eq!(
        roots(&batch).iter().filter(|r| r.as_str() == "a").count(),
        2,
        "the replacement is atomic at each publication"
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let batch = rows(&worker).await;
    assert_eq!(batch.num_rows(), 3);
    assert!(
        batch
            .column_by_name("source_revision")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .all(|r| r == Some("r2"))
    );
    for (_, envelope) in envelopes(&worker).await.into_iter().filter(|(_, e)| {
        e.source_id == "incremental" && e.kind == SyncKind::Content && e.sequence > 1
    }) {
        let EnvelopePayload::Content(p) = envelope.payload else {
            unreachable!()
        };
        let work = p.fragments.iter().map(|f| f.rows).sum::<u64>()
            + p.documents
                .iter()
                .filter(|d| d.intent == fyrr_core::envelope::DocumentIntent::Delete)
                .count() as u64;
        assert!(work <= 2);
    }
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    let mut publications = std::collections::BTreeSet::new();
    for (_, envelope) in envelopes(&worker)
        .await
        .into_iter()
        .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Permissions)
    {
        let EnvelopePayload::Permissions(p) = &envelope.payload else {
            unreachable!()
        };
        if p.documents.is_empty() {
            continue;
        }
        assert_eq!(p.documents.len(), 2, "two roots fit one envelope");
        let receipt = command(
            &commit,
            &["writer", "commit", "--receipt", &envelope.envelope_id],
        );
        publications.insert(receipt["publication_id"].as_str().unwrap().to_owned());
    }
    assert_eq!(
        publications.len(),
        1,
        "two-chunk and one-chunk permission replacements exceed one group, \
         and their read is published whole, its rows written in steps"
    );
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_content_read_whose_envelope_put_fails_resumes_at_its_cursor_on_storage() {
    sub_envelope_cursor_recovery(false).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_content_read_whose_stored_envelope_lost_its_answer_resumes_at_its_cursor_on_storage()
 {
    sub_envelope_cursor_recovery(true).await;
}

/// Publishes once, and checks that `parts`, a whole read, are all applied by
/// that one publication: one head compare-and-swap.
async fn published_in_one(commit: &Path, parts: &[PreparedEnvelope]) {
    let before = publication(commit).await.1.sequence;
    publish(commit);
    let (_, manifest) = publication(commit).await;
    assert_eq!(manifest.sequence, before + 1, "one publication");
    for part in parts {
        assert!(
            manifest.envelope_ids.contains(&part.envelope_id),
            "{} is applied by the same publication",
            part.envelope_id
        );
    }
    // Nothing of the read is left: the next round publishes nothing.
    publish(commit);
    assert_eq!(publication(commit).await.1.sequence, before + 1);
}

/// A permission read of more roots than an envelope holds is put in parts,
/// each within them, chained and confirmed by the cursor only with the envelope
/// that ends the read, and the committer publishes the read whole, in one
/// publication, though it is over the bounds of a group. The rows it rewrites
/// are the committer's to bound: two roots of two rows each, more than a group
/// together, and a root of three rows, more than a group alone, are each
/// published in one publication, written in steps.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_permission_read_over_the_roots_of_an_envelope_publishes_whole_in_one_publication_on_storage()
 {
    let (worker, commit, root) = fixture();
    initial(&root);
    let text = "A".repeat(16384) + &"B".repeat(1000);
    let vector = root.embedding.vector("fixture query");
    // A root of three chunks, more rows than a group of two holds.
    let long = "A".repeat(16384) + &"B".repeat(16384) + &"C".repeat(1000);
    for chunk in fyrr_writer::chunk::chunks(&text)
        .into_iter()
        .chain(fyrr_writer::chunk::chunks(&long))
    {
        root.embedding.insert_both(chunk, vector.clone());
    }
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1",&text),doc("b","r1",&text),doc("c","r1",&long)]],
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]},{"id":"c","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":["usr:u"]},{"id":"group","members":["grp:child"]}]}]}),
    );
    worker_sync(
        &worker,
        &[
            "incremental",
            "--kind",
            "content",
            "--kind",
            "permissions",
            "--kind",
            "members",
        ],
    );
    publish(&commit);
    let granted = row_readers(&rows(&worker).await, "a");
    assert!(!granted.is_empty());

    // Two roots to an envelope, two rows to a group.
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap().replace_exactly(
            "[reader]",
            "# fyrr-test-group-rows = 2\n[reader]",
            1,
        );
        std::fs::write(config, text).unwrap();
    }
    // Five roots of a marker row each are three envelopes.
    let before = permission_envelopes(&worker).await.len();
    let batches: Vec<Value> = (0..5)
        .map(|n| json!([{"id":format!("r{n}"),"revision":"p1","readers":[]}]))
        .collect();
    input(&root, json!({"epoch":2,"permissions":batches}));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(
        part_shape(&parts),
        [
            (2, false, false),
            (2, false, false),
            (1, false, false),
            (0, true, true)
        ]
    );
    assert!(
        parts
            .windows(2)
            .all(|pair| pair[1].previous.as_ref() == Some(&pair[0].envelope_id))
    );
    assert!(
        parts
            .iter()
            .all(|e| e.cursor.start.as_deref() == Some("1-0"))
    );
    assert_eq!(
        cursor_of(&worker, SyncKind::Permissions)
            .await
            .last
            .unwrap()
            .id,
        parts[3].envelope_id
    );
    published_in_one(&commit, &parts).await;

    // `a` and `b` have two rows each: each fits a group, together they do not.
    // One batch revokes both, as one envelope; the revocation is published
    // once, whole, its rows written in two steps.
    let before = permission_envelopes(&worker).await.len();
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(part_shape(&parts), [(2, false, false), (0, true, true)]);
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a"), granted);
    assert_eq!(row_readers(&batch, "b"), granted);
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty() && row_readers(&batch, "b").is_empty());

    // `c` alone has more rows than a group: its rows are written in steps.
    let before = permission_envelopes(&worker).await.len();
    input(
        &root,
        json!({"epoch":4,"permissions":[[{"id":"c","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(part_shape(&parts), [(1, false, false), (0, true, true)]);
    published_in_one(&commit, &parts).await;
    assert!(row_readers(&rows(&worker).await, "c").is_empty());
}

/// Runs a committer that is killed once it wrote its first Lance version, and
/// passes the lease it held: the head is as it was.
async fn crash_after_the_first_version(commit: &Path) {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let before = publication(commit).await.1.sequence;
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let stop = Arc::new(AtomicBool::new(false));
    let (gate, hook) = super::boundary::RequestGate::new(|request, _, after| {
        after && request.starts_with("PUT ") && request.contains("/_versions/")
    });
    let (proxy, guard) = super::boundary::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let gate = gate; // Release a blocked request before joining the proxy on unwind.
    let proxied = commit.parent().unwrap().join("crash.toml");
    std::fs::write(
        &proxied,
        std::fs::read_to_string(commit)
            .unwrap()
            .replace_exactly(&endpoint, &proxy, 1),
    )
    .unwrap();
    let mut process = super::hosts::CommitProcess::spawn_command(
        &proxied,
        &["writer", "commit"],
        Arc::new(AtomicBool::new(false)),
    );
    gate.entered();
    process.child().kill().unwrap();
    let killed = process.finish_bounded();
    gate.release();
    assert!(!killed.status.success(), "the committer was killed");
    stop.store(true, Ordering::SeqCst);
    drop(guard);
    let (head, manifest) = publication(commit).await;
    assert_eq!(manifest.sequence, before, "nothing was published");
    // The killed holder cannot release its lease: pass its deadline.
    let remaining = (head.lease.unwrap().expires_at - fyrr_core::clock::now())
        .to_std()
        .unwrap_or_default();
    fyrr_core::clock::advance(remaining + std::time::Duration::from_millis(50)).unwrap();
}

/// A permission read over the bytes of an envelope (two pages of a root of
/// 1,700 readers each, which fit 256 KiB, an envelope and a group, apart and not
/// together) is put in two parts, and published whole in one publication; each
/// rewritten row, over the bytes of a group with its readers twice, is a step
/// of its own. A read that fails after its first part was put, as a worker that
/// dies between its parts, publishes none of it: the part is not confirmed by
/// the cursor, and the next read publishes the change; a committer that dies
/// after the first Lance version of the read publishes none of it. A root
/// whose readers alone are over the bytes of an envelope refuses its read.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_permission_read_over_the_bytes_of_a_group_publishes_whole_or_none_on_storage()
{
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let granted = row_readers(&rows(&worker).await, "a");
    assert_eq!(granted.len(), 1);
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap().replace_exactly(
            "[reader]",
            "[writer]\ndocument_max_bytes='64KiB'\n[writer.commit]\ngroup_max_bytes='256KiB'\n[reader]",
            1,
        );
        std::fs::write(config, text).unwrap();
    }
    let readers =
        |tag: &str| -> Vec<String> { (0..1700).map(|n| format!("grp:{tag}-{n:04}")).collect() };
    let read = |epoch: u64, fail: Option<u64>| {
        let mut value = json!({"epoch":epoch,"permissions":[
            [{"id":"a","revision":format!("p{epoch}"),"readers":readers("a")}],
            [{"id":"b","revision":format!("p{epoch}"),"readers":readers("b")}],
            []]});
        if let Some(at) = fail {
            value["fail_permissions_at"] = json!(at);
        }
        value
    };
    let before = permission_envelopes(&worker).await.len();
    let cursor = cursor_of(&worker, SyncKind::Permissions).await;
    input(&root, read(2, Some(2)));
    let failed = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "permissions"])
        .output()
        .unwrap();
    assert!(!failed.status.success(), "the read was to fail");
    let put: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(
        part_shape(&put),
        [(1, false, false)],
        "its first part was put"
    );
    let kept = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(
        (&kept.cursor, kept.sequence, &kept.last),
        (&cursor.cursor, cursor.sequence, &cursor.last)
    );
    publish(&commit);
    assert_eq!(resolved(&commit, &put[0].envelope_id).await, (false, false));
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a"), granted);
    assert_eq!(row_readers(&batch, "b"), granted);

    input(&root, read(3, None));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker)
        .await
        .split_off(before + put.len());
    assert_eq!(
        part_shape(&parts),
        [(1, false, false), (1, false, false), (0, true, true)]
    );
    let loaded = fyrr_core::config::load(&commit).unwrap();
    for part in &parts {
        let bytes = write_contract(part).len() as u64;
        assert!(bytes <= loaded.config.writer.commit.group_max_bytes.as_u64());
    }
    // A committer that dies once it wrote the first Lance version of the read
    // publishes none of it: the rights stay, and the next commit publishes the
    // whole read once.
    crash_after_the_first_version(&commit).await;
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a"), granted);
    assert_eq!(row_readers(&batch, "b"), granted);
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a").len(), 1700);
    assert_eq!(row_readers(&batch, "b").len(), 1700);
    assert!(!row_readers(&batch, "a").contains(&granted[0]), "revoked");
    assert_eq!(resolved(&commit, &put[0].envelope_id).await, (false, false));

    // A root of 3,400 readers: its entry alone is over the bytes of an envelope.
    let before = permission_envelopes(&worker).await.len();
    let mut many = readers("a");
    many.extend(readers("c"));
    input(
        &root,
        json!({"epoch":4,"permissions":[[{"id":"a","revision":"p4","readers":many}]]}),
    );
    let refused = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "permissions"])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let said = String::from_utf8_lossy(&refused.stdout).into_owned()
        + &String::from_utf8_lossy(&refused.stderr);
    assert!(said.contains("permission_root_oversized"), "{said}");
    assert_eq!(permission_envelopes(&worker).await.len(), before);
}

/// The rows a read rewrites, text and all, are the committer's to bound: two
/// roots of 150,000 characters each, whose rows fit a 256 KiB group apart, not
/// together, are one part, and the committer writes their rows in steps of one
/// publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_permission_read_whose_rewritten_rows_are_over_a_group_publishes_in_steps_on_storage()
 {
    let (worker, commit, root) = published_large_rows(150_000).await;
    assert!(!row_readers(&rows(&worker).await, "a").is_empty());
    for config in [&worker, &commit] {
        let config_text = std::fs::read_to_string(config).unwrap().replace_exactly(
            "[reader]",
            "[writer]\ndocument_max_bytes='192KiB'\n[writer.commit]\ngroup_max_bytes='256KiB'\n[reader]",
            1,
        );
        std::fs::write(config, config_text).unwrap();
    }
    let before = permission_envelopes(&worker).await.len();
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(part_shape(&parts), [(2, false, false), (0, true, true)]);
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty() && row_readers(&batch, "b").is_empty());
}

/// A content change writes a root over a group in steps too: a replacement of
/// `a` whose rows are over the bytes of the committer's group, its files
/// within them, publishes in one publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_replacement_of_a_root_over_a_group_publishes_in_steps_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    large_documents(&worker);
    small_group(&commit);
    replace_a(&worker, &commit, &root, 2, "r2", 'A').await;
}

/// Lets `config` prepare documents of 400,000 characters, whose files are small
/// (the text is one letter) and whose rows are over 256 KiB.
fn large_documents(config: &Path) {
    let text = std::fs::read_to_string(config).unwrap().replace_exactly(
        "[reader]",
        "[writer]\ndocument_max_bytes='512KiB'\n[writer.commit]\ngroup_max_bytes='1MiB'\n[reader]",
        1,
    );
    std::fs::write(config, text).unwrap();
}

/// Gives the committer of `config` a group of 256 KiB.
fn small_group(config: &Path) {
    let text = std::fs::read_to_string(config).unwrap().replace_exactly(
        "[reader]",
        "[writer]\ndocument_max_bytes='64KiB'\n[writer.commit]\ngroup_max_bytes='256KiB'\n[reader]",
        1,
    );
    std::fs::write(config, text).unwrap();
}

/// Replaces `a` at `revision` with 400,000 `letter`s, 25 records, in one
/// publication; gives its ID.
async fn replace_a(
    worker: &Path,
    commit: &Path,
    root: &FixtureRoot,
    epoch: u64,
    revision: &str,
    letter: char,
) -> String {
    let text = letter.to_string().repeat(400_000);
    let vector = root.embedding.vector("fixture query");
    for chunk in fyrr_writer::chunk::chunks(&text) {
        root.embedding.insert_both(chunk, vector.clone());
    }
    input(
        root,
        json!({"epoch":epoch,"content":[[doc("a",revision,&text)]]}),
    );
    worker_sync(worker, &["incremental", "--kind", "content"]);
    let before = publication(commit).await.1.sequence;
    publish(commit);
    let (_, manifest) = publication(commit).await;
    assert_eq!(manifest.sequence, before + 1, "one publication");
    assert_eq!(revisions(&rows(worker).await, "a"), [revision; 25]);
    manifest.publication_id
}

/// #915: of a provider that declares it states no revision order, one content read
/// finds `a` as published, then gone, then again at the published revision, each in
/// its own batch. The read is committed as the source emitted it last: `a` stays with
/// its rows. Before, the last batch was judged against the revisions pending before
/// the read began, staged as presence only, and the delete before it removed `a`.
/// A change of an order from that provider fails its batch, before it is written.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_document_read_again_after_its_delete_in_one_read_stays_on_storage() {
    let (worker, commit, root) = fixture();
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap();
        assert!(text.contains("type='incremental-test'"));
        std::fs::write(
            config,
            text.replace("type='incremental-test'", "type='incremental-unordered'"),
        )
        .unwrap();
    }
    publish_initial(&worker, &commit, &root);
    assert_eq!(revisions(&rows(&worker).await, "a"), ["r1"]);
    input(
        &root,
        json!({"epoch":2,"content":[
            [doc("a","r1","fixture document 0")],
            [{"id":"a","delete":true}],
            [doc("a","r1","fixture document 0")],
        ]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    assert_eq!(revisions(&rows(&worker).await, "a"), ["r1"]);
    assert_eq!(revisions(&rows(&worker).await, "b"), ["r1"]);

    let mut ordered = doc("a", "r2", "fixture document 0");
    ordered["revision_order"] = json!(7);
    input(&root, json!({"epoch":3,"content":[[ordered]]}));
    let output = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("batch_invalid"),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    publish(&commit);
    assert_eq!(revisions(&rows(&worker).await, "a"), ["r1"]);
}

/// Of a provider that declares it states no revision order, a change quarantined in
/// one batch stages nothing: the next batch of the same read follows what is
/// published. One content read finds `a` too large at r2, then at r3: r3 is
/// published. Had the quarantined r2 been staged, r3 would follow r2, which was
/// never written, and the commit would refuse it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_quarantined_change_stages_nothing_for_the_next_batch_on_storage() {
    let (worker, commit, root) = fixture();
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap();
        assert!(text.contains("type='incremental-test'"));
        std::fs::write(
            config,
            text.replace(
                "type='incremental-test'",
                "type='incremental-unordered'\nrow_error=3",
            ),
        )
        .unwrap();
    }
    let text = std::fs::read_to_string(&worker).unwrap().replace_exactly(
        "[reader]",
        "[writer]\ndocument_max_bytes='64KiB'\n[reader]",
        1,
    );
    std::fs::write(&worker, text).unwrap();
    publish_initial(&worker, &commit, &root);
    assert_eq!(revisions(&rows(&worker).await, "a"), ["r1"]);
    // b's refused two-row revision leaves both the previous revision
    // and the spare row for c intact.
    root.embedding.insert_both(
        "fyrr model verification",
        root.embedding.vector("fixture query"),
    );
    root.embedding
        .state
        .max_input_bytes
        .store(32, std::sync::atomic::Ordering::SeqCst);
    input(
        &root,
        json!({"epoch":2,"content":[
            [doc("a","r2",&"x".repeat(70 * 1024)),doc("b","r2",&"y".repeat(32 * 1024))],
            [doc("c","r1","fixture document 1")],
            [doc("a","r3","fixture document 0"),doc("b","r3","fixture document 1")],
        ]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let published = rows(&worker).await;
    for id in ["a", "b"] {
        assert_eq!(revisions(&published, id), ["r3"]);
    }
    assert_eq!(revisions(&published, "c"), ["r1"]);
}

/// A source of `a` and `b`, one row of `chars` characters each, read by
/// `grp:group`, published once.
async fn published_large_rows(chars: usize) -> (PathBuf, PathBuf, FixtureRoot) {
    let (worker, commit, root) = fixture();
    let vector = root.embedding.vector("fixture query");
    for c in ["A", "B"] {
        for chunk in fyrr_writer::chunk::chunks(&c.repeat(chars)) {
            root.embedding.insert_both(chunk, vector.clone());
        }
    }
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1",&"A".repeat(chars)),doc("b","r1",&"B".repeat(chars))]],
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":["usr:u"]},{"id":"group","members":["grp:child"]}]}]}),
    );
    worker_sync(
        &worker,
        &[
            "incremental",
            "--kind",
            "content",
            "--kind",
            "permissions",
            "--kind",
            "members",
        ],
    );
    publish(&commit);
    (worker, commit, root)
}

/// A root named twice in a split read, back to the revision that is published
/// (`a`: p1, then p2, then p1), with a revocation on `b`, at 256 KiB: the first
/// part sets `a` to p2, the next sets it back and revokes `b`. The committer
/// rewrites what each part changes, in steps, and publishes the read once,
/// the revocation with it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_root_named_twice_in_a_split_read_publishes_with_its_revocation_on_storage() {
    let (worker, commit, root) = published_large_rows(3000).await;
    let granted = row_readers(&rows(&worker).await, "a");
    assert!(!granted.is_empty());
    equal_limits(&[&worker, &commit], "256KiB");
    let others = |tag: &str, count: usize| -> Vec<String> {
        (0..count).map(|n| format!("grp:{tag}-{n:04}")).collect()
    };
    let before = permission_envelopes(&worker).await.len();
    input(
        &root,
        json!({"epoch":2,"permissions":[
            [{"id":"a","revision":"p2","readers":others("a", 2000)}],
            [{"id":"b","revision":"p2","readers":others("b", 1300)}],
            [{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(
        part_shape(&parts),
        [(1, false, false), (2, false, false), (0, true, true)]
    );
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a"), granted, "back to p1");
    let b = row_readers(&batch, "b");
    assert_eq!(b.len(), 1300);
    assert!(!b.contains(&granted[0]), "revoked");
}

/// Before the first publication the committer writes the permissions of the
/// content it publishes in steps too: two documents of 150,000 characters at
/// 256 KiB, with the read that grants them, are one first publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_the_first_publication_writes_the_rows_of_a_permission_read_in_steps_on_storage()
 {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    let vector = root.embedding.vector("fixture query");
    for c in ["A", "B"] {
        for chunk in fyrr_writer::chunk::chunks(&c.repeat(150_000)) {
            root.embedding.insert_both(chunk, vector.clone());
        }
    }
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config)
            .unwrap()
            .replace_exactly(
                "[reader]",
                "[writer]\ndocument_max_bytes='192KiB'\n[writer.commit]\ngroup_max_bytes='256KiB'\n[reader]",
                1,
            );
        std::fs::write(config, text).unwrap();
    }
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1",&"A".repeat(150_000))],[doc("b","r1",&"B".repeat(150_000))]],
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":["usr:u"]},{"id":"group","members":["grp:child"]}]}]}),
    );
    worker_sync(
        &worker,
        &[
            "incremental",
            "--kind",
            "content",
            "--kind",
            "permissions",
            "--kind",
            "members",
        ],
    );
    let read = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    let receipt = publish(&commit);
    assert!(receipt["publication_id"].is_string(), "{receipt}");
    assert_eq!(resolved(&commit, &read.id).await, (true, false));
    let batch = rows(&worker).await;
    let a = row_readers(&batch, "a");
    assert!(!a.is_empty());
    assert_eq!(row_readers(&batch, "b"), a);
}

/// Cursors count: with an envelope and a group of 256 KiB and connector cursors
/// of 16,000 bytes, two roots that fit a part, start cursor and all, apart and
/// not together are two parts, which carry no end cursor; the envelope that
/// ends the read carries both cursors and no root. Each is within the bound as
/// it encodes, and the read is published in one publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_read_with_long_cursors_is_split_as_it_encodes_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    equal_limits(&[&worker, &commit], "256KiB");
    let readers =
        |tag: &str| -> Vec<String> { (0..1500).map(|n| format!("grp:{tag}-{n:04}")).collect() };
    // A read that leaves a long cursor, from which the next one starts.
    input(
        &root,
        json!({"epoch":"x".repeat(15998),"permissions":[[{"id":"a","revision":"p2","readers":readers("x")}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    let before = permission_envelopes(&worker).await.len();
    input(
        &root,
        json!({"epoch":"y".repeat(15998),"permissions":[
            [{"id":"a","revision":"p3","readers":readers("a")}],
            [{"id":"b","revision":"p3","readers":readers("b")}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(
        part_shape(&parts),
        [(1, false, false), (1, false, false), (0, true, true)]
    );
    assert!(
        parts[0].cursor.end.is_empty()
            && parts[1].cursor.end.is_empty()
            && parts[2].cursor.end.len() >= 16000
    );
    let loaded = fyrr_core::config::load(&worker).unwrap();
    for part in &parts {
        assert!(part.cursor.start.as_ref().unwrap().len() >= 16000);
        assert!(
            write_contract(part).len() as u64 <= loaded.config.writer.envelope_max_bytes().as_u64()
        );
    }
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a").len(), 1500);
    assert_eq!(row_readers(&batch, "b").len(), 1500);
}

/// A snapshot whose parts are over the rows of a group is applied whole, in one
/// group.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_snapshot_over_two_groups_is_whole_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    one_row_groups(&commit);
    let parts = json!([
        {"last":false,"users":[{"id":"žofie","email":"zofie@example.test","email_verification":"verified_corporate","active":true}]},
        {"last":true,"users":[{"id":"new","email":"new@example.test","email_verification":"verified_corporate","active":true}]}]);
    input(&root, json!({"epoch":2,"members":parts}));
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let receipt = publish(&commit);
    assert_eq!(
        receipt["envelope_ids"].as_array().map(Vec::len),
        Some(2),
        "{receipt}"
    );
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        0
    );
    // The same read again writes nothing: the published snapshot equals it.
    let read = json!({"epoch":3,"members":parts});
    input(&root, read);
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        0
    );
}

/// The bound of an envelope is the committer's, inclusive, on the envelope as
/// it is put, and a root is judged when it is seen by the largest part of its
/// read: a `previous` and a sequence of the most digits. Two roots seen in one
/// batch, before any part of the read, each fit that bound exactly: the first
/// part has no `previous`, the second has one, and both are put and publish.
/// At one byte less the read is refused when the first root is seen, and
/// nothing is put.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_permission_envelope_of_exactly_the_bound_publishes_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    equal_limits(&[&worker, &commit], "1MiB");
    // Roots of the same size: the same revision, ids and readers of one length.
    let readers = |tag: &str| -> Vec<String> {
        (0..2500)
            .map(|n| format!("grp:exact-{tag}-{n:04}"))
            .collect()
    };
    let entry = |id: &str| json!({"id":id,"revision":"p2","readers":readers(id)});
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let path = |id: &str| ns.clone().join("envelopes").join(format!("{id}.json"));
    let cursor = ns
        .clone()
        .join("cursors")
        .join("incremental-permissions.json");
    // The parts of the read the cursor ends, oldest first, and the ending.
    let read = || async {
        let mut id = cursor_of(&worker, SyncKind::Permissions)
            .await
            .last
            .map(|last| last.id);
        let mut chain = Vec::new();
        while let Some(next) = id {
            let envelope: PreparedEnvelope =
                fyrr_storage::read_contract(store.as_ref(), &path(&next))
                    .await
                    .unwrap();
            id = envelope.previous.clone();
            chain.push(envelope);
        }
        chain.reverse();
        chain
    };
    // The largest part of a read with one root: the part a first read puts,
    // with a `previous` and a sequence of the most digits.
    input(&root, json!({"epoch":2,"permissions":[[entry("a")]]}));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let first = read().await;
    let mut largest = first[0].clone();
    largest.sequence = u64::MAX;
    largest.previous = Some(first[1].envelope_id.clone());
    let bound = write_contract(&largest).len();
    // The read is undone, and made again under bounds of that size.
    for envelope in &first {
        store.delete(&path(&envelope.envelope_id)).await.unwrap();
    }
    store.delete(&cursor).await.unwrap();
    let limit = |limit: usize| {
        for config in [&worker, &commit] {
            let text = std::fs::read_to_string(config).unwrap();
            let text = text
                .lines()
                .map(|line| {
                    if line.starts_with("group_max_bytes=") {
                        format!("group_max_bytes='{limit}B'")
                    } else {
                        line.to_owned()
                    }
                })
                .collect::<Vec<_>>()
                .join("\n");
            std::fs::write(config, text + "\n").unwrap();
        }
    };
    input(
        &root,
        json!({"epoch":3,"permissions":[[entry("a"), entry("b")]]}),
    );
    limit(bound - 1);
    let refused = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "permissions"])
        .output()
        .unwrap();
    assert!(!refused.status.success(), "one byte less refuses the read");
    let said = String::from_utf8_lossy(&refused.stdout).into_owned()
        + &String::from_utf8_lossy(&refused.stderr);
    assert!(said.contains("permission_root_oversized"), "{said}");
    let listed: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(
        object_store::ObjectStore::list(store.as_ref(), Some(&ns.clone().join("envelopes"))),
    )
    .await
    .unwrap();
    for object in listed {
        let envelope: PreparedEnvelope =
            fyrr_storage::read_contract(store.as_ref(), &object.location)
                .await
                .unwrap();
        assert!(
            envelope.source_id != "incremental" || envelope.kind != SyncKind::Permissions,
            "nothing of the refused read is put"
        );
    }
    limit(bound);
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts = read().await;
    assert_eq!(
        part_shape(&parts),
        [(1, false, false), (1, false, false), (0, true, true)]
    );
    assert!(parts[0].previous.is_none() && parts[1].previous.is_some());
    for part in &parts {
        assert!(write_contract(part).len() <= bound);
    }
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a").len(), 2500);
    assert_eq!(row_readers(&batch, "b").len(), 2500);
}
