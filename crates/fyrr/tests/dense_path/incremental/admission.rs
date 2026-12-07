//! A read is admitted or refused before it is prepared: the bounds of what
//! waits of a source, and a frozen namespace, which takes revokes and no
//! content.
use super::*;

/// A content read is refused while 1,000 content envelopes, or 16 GiB of content, of
/// its source wait, and taken again once a publication leaves less. The content of a
/// source whose permissions read was rejected waits, and the other sources go on
/// beside it. Permissions and a full read are never refused.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_is_refused_at_the_pending_bounds_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "bounds-fixture", setup);
    add_source(&worker, "second");
    publish_initial(&worker, &commit, &root);
    let sync = |source: &str, epoch: usize, batches: usize, arguments: &[&str]| {
        let content: Vec<_> = (0..batches)
            .map(|n| json!([doc("c", &format!("r{epoch}-{n}"), "fixture document 2")]))
            .collect();
        input(
            &root,
            json!({"epoch":epoch,"content":content,
                "permissions":[[{"id":"a","revision":format!("p{epoch}"),"readers":["grp:group"]}]]}),
        );
        let output = worker_command(&worker)
            .args(["writer", "sync", source, "--kind"])
            .args(arguments)
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&output.stdout).into_owned();
        assert!(
            output.status.success() || said.contains("content_backpressure"),
            "{said}"
        );
        output.status.success()
    };
    // The read that would replace the rejected one is not run yet.
    assert!(sync("incremental", 2, 0, &["permissions"]));
    let rejected = permission_envelopes(&worker).await.pop().unwrap();
    age(&worker, &rejected.envelope_id, 4).await;
    publish(&commit);
    assert_eq!(
        resolved(&commit, &rejected.envelope_id).await,
        (false, true)
    );
    assert!(sync("incremental", 3, 999, &["content"]));
    publish(&commit);
    assert!(sync("incremental", 4, 1, &["content"]), "999 wait");
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    assert!(!sync("incremental", 5, 1, &["content"]), "1,000 wait");
    assert!(
        sync("second", 6, 1, &["content"]),
        "what waits is another source's"
    );
    publish(&commit);
    assert_eq!(source_roots(&worker, "second").await, ["c"]);
    assert!(!sync("incremental", 7, 1, &["content"]), "1,000 still wait");
    assert!(sync("incremental", 8, 1, &["content", "--full"]));
    assert!(sync("incremental", 9, 0, &["permissions"]));

    assert!(sync("second", 10, 1, &["content"]));
    let (path, stored) = envelopes(&worker)
        .await
        .into_iter()
        .filter(|(_, e)| e.source_id == "second")
        .max_by_key(|(_, e)| e.sequence)
        .unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, _) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    for (bytes, taken) in [
        (Some(16 << 30), false),
        (Some((16 << 30) - 1), true),
        (None, true),
    ] {
        let mut waiting = stored.clone();
        if let (Some(bytes), EnvelopePayload::Content(payload)) = (bytes, &mut waiting.payload) {
            payload.fragments.truncate(1);
            payload.fragments[0].files.truncate(1);
            payload.fragments[0].files[0].size_bytes = bytes;
        }
        store
            .put(&path, write_contract(&waiting).into())
            .await
            .unwrap();
        assert_eq!(sync("second", 11, 0, &["content"]), taken, "{bytes:?}");
    }
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b", "c"]);
    assert!(sync("incremental", 12, 1, &["content"]), "none wait");
    std::fs::remove_dir_all(root).unwrap();
}

/// A frozen namespace takes no content sync, whatever the source, and still
/// commits the envelope that was prepared before the switch; thawed, it syncs
/// again.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_read_only_namespace_refuses_syncs_and_commits_what_was_prepared_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    // An envelope that is prepared and not published when the namespace is frozen.
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    assert_eq!(
        command(&commit, &["writer", "namespace", "read-only", "true"]),
        json!({"read_only":true,"changed":true})
    );
    assert_eq!(
        command(&commit, &["writer", "namespace", "read-only", "true"])["changed"],
        false,
        "freezing twice changes nothing"
    );

    // A content sync of any source is refused with one named error, before the
    // provider reads anything.
    input(
        &root,
        json!({"epoch":3,"content":[[doc("d","r1","fixture document 3")]]}),
    );
    let before = envelopes(&worker).await.len();
    for source in ["incremental", "allowed"] {
        let refused = worker_command(&worker)
            .args(["writer", "sync", source, "--kind", "content", "--full"])
            .output()
            .unwrap();
        assert!(!refused.status.success(), "{source}");
        assert!(
            String::from_utf8_lossy(&refused.stdout).contains("namespace_read_only"),
            "{source}: {}",
            String::from_utf8_lossy(&refused.stdout)
        );
    }
    assert_eq!(envelopes(&worker).await.len(), before, "nothing is written");

    // The envelope prepared before the switch is committed after it, and the
    // frozen namespace stays readable and maintainable.
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b", "c"]);
    command(&commit, &["writer", "maintain"]);
    let (head, _) = publication(&worker).await;
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, namespace_root) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let policy: std::sync::Arc<fyrr_core::publication::PolicyArtifact> =
        fyrr_reader::storage::artifact(
            &loaded.config,
            store.as_ref(),
            &namespace_root,
            &head.incarnation,
            &head.policy,
        )
        .await
        .unwrap();
    assert!(policy.read_only);
    assert_eq!(policy.schema_version.to_string(), "5.0");

    // Thawed, the next sync prepares and commits.
    assert_eq!(
        command(&commit, &["writer", "namespace", "read-only", "false"]),
        json!({"read_only":false,"changed":true})
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    assert_eq!(
        source_roots(&worker, "incremental").await,
        ["a", "b", "c", "d"]
    );
}

/// A frozen namespace still takes a revoke: a permission sync is prepared and
/// committed, and readers no longer see the document; content stays frozen
/// (#163).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_read_only_namespace_publishes_a_revoke_and_refuses_content_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let fetch = |root_id: &str| {
        super::mcp::Mcp::open(&worker).call(
            "fetch",
            json!({"source_id":"incremental","root_id":root_id}),
        )
    };
    let readable = |result: &Value| {
        result["structuredContent"]["documents"]
            .as_array()
            .is_some_and(|d| !d.is_empty())
    };
    assert!(readable(&fetch("a")), "a is readable before the revoke");
    assert_eq!(
        command(&commit, &["writer", "namespace", "read-only", "true"]),
        json!({"read_only":true,"changed":true})
    );
    input(
        &root,
        json!({"epoch":2,
            "content":[[doc("c","r1","fixture document 2")]],
            "permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "the revoke is published"
    );
    assert!(!readable(&fetch("a")), "readers no longer see a");
    assert!(readable(&fetch("b")), "b keeps its readers");
    let refused = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    assert!(
        String::from_utf8_lossy(&refused.stdout).contains("namespace_read_only"),
        "{}",
        String::from_utf8_lossy(&refused.stdout)
    );
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
}
