//! Verified export deletion must not remove a concurrently published head.
use super::hosts::{CommitProcess, publication};
use super::namespaces::{export_namespace, quick_lease};
use super::*;
use fyrr_core::publication::{ContentManifest, ContentPointer};
use object_store::{PutMode, UpdateVersion};
use std::sync::{Arc, atomic::AtomicBool};

#[tokio::test]
#[ignore = "real CLI namespace deletion race on local storage"]
async fn delete_rejects_publication_after_verification_on_local_storage() {
    rejects_publication_after_verification(Backend::Local).await;
}

#[tokio::test]
#[ignore = "real CLI namespace deletion race on owned RustFS"]
async fn delete_rejects_publication_after_verification_on_real_s3() {
    rejects_publication_after_verification(Backend::S3).await;
}

async fn rejects_publication_after_verification(backend: Backend) {
    let setup = setup_sized(backend, 8);
    let (_, commit, root) = incremental_source::fixture_host_at(8, true, "dense-fixture", setup);
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let export = root.join("export");
    export_namespace(store.as_ref(), &namespace, &export).await;
    let (gate, hook) = boundary::RequestGate::new(|request, body, after| {
        !after
            && ((request.starts_with("DELETE ") && request.contains("/head.json"))
                || (request.starts_with("POST ")
                    && request.contains("?delete")
                    && body
                        .windows(b"head.json".len())
                        .any(|part| part == b"head.json")))
    });
    let target = match backend {
        Backend::Local => "local-storage".into(),
        Backend::S3 => std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
    };
    let (endpoint, proxy) =
        boundary::proxy_at_boundary(target, Arc::new(AtomicBool::new(false)), hook);
    // Drop the gate before joining proxy workers, including on assertion failure.
    let deletion_boundary = gate;
    let fault = boundary::proxied(&commit, &endpoint);
    let process = CommitProcess::spawn_command(
        &fault,
        &[
            "writer",
            "namespace",
            "delete",
            "--export",
            export.to_str().unwrap(),
        ],
        Arc::new(AtomicBool::new(false)),
    );
    deletion_boundary.entered();
    let object = store
        .get(&namespace.clone().join("head.json"))
        .await
        .unwrap();
    let expected = UpdateVersion {
        e_tag: object.meta.e_tag.clone(),
        version: object.meta.version.clone(),
    };
    let mut head: ServingHead = fyrr_core::parse_contract(&object.bytes().await.unwrap()).unwrap();
    let mut manifest: ContentManifest = publication(&commit).await.1;
    manifest.previous_publication_id = Some(manifest.publication_id.clone());
    manifest.sequence += 1;
    manifest.publication_id = format!("pub-{:032x}", 9_000_000 + manifest.sequence);
    manifest.committed_at = fyrr_core::clock::now();
    let manifest_path = format!("publications/{}.json", manifest.publication_id);
    fyrr_writer::prepare::put_immutable(
        store.as_ref(),
        &object_store::path::Path::from(format!("{namespace}/{manifest_path}")),
        &manifest,
    )
    .await
    .unwrap();
    head.content = Some(ContentPointer {
        publication_id: manifest.publication_id.clone(),
        sequence: manifest.sequence,
        lance_version: manifest.lance_version,
        manifest: manifest_path,
        committed_at: manifest.committed_at,
    });
    head.lease = None;
    store
        .put_opts(
            &namespace.clone().join("head.json"),
            fyrr_core::write_contract(&head).into(),
            PutMode::Update(expected).into(),
        )
        .await
        .unwrap();
    deletion_boundary.release();
    let output = process.finish_bounded();
    assert!(
        !output.status.success(),
        "deletion accepted a head newer than its verified export"
    );
    let surviving = fyrr_storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        surviving.content.unwrap().publication_id,
        manifest.publication_id
    );
    drop(deletion_boundary);
    drop(proxy);
}

#[tokio::test]
#[ignore = "real CLI deletion excludes source workers"]
async fn delete_blocks_source_workers_during_verification_on_local_storage() {
    let setup = setup_sized(Backend::Local, 8);
    let (_, commit, root) = incremental_source::fixture_host_at(8, true, "dense-fixture", setup);
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let commit = quick_lease(&commit);
    let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
    let export = root.join("export");
    export_namespace(store.as_ref(), &namespace, &export).await;
    let (gate, hook) = boundary::RequestGate::new(|request, _, after| {
        after && request.starts_with("PUT ") && request.contains("/.namespace-delete.json")
    });
    let (endpoint, proxy) = boundary::proxy_at_boundary(
        "local-storage".into(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let deletion_boundary = gate;
    let fault = boundary::proxied(&commit, &endpoint);
    let process = CommitProcess::spawn_command(
        &fault,
        &[
            "writer",
            "namespace",
            "delete",
            "--export",
            export.to_str().unwrap(),
        ],
        Arc::new(AtomicBool::new(false)),
    );
    deletion_boundary.entered();
    let source = fyrr_writer::sync_lease::CursorLease::acquire(
        &config,
        "incremental",
        fyrr_core::connector::SyncKind::Content,
    )
    .await;
    assert!(matches!(source, Err(fyrr_writer::WriterError::SyncBusy)));
    deletion_boundary.release();
    let output = process.finish_bounded();
    assert!(output.status.success(), "{}", report(&output));
    assert!(
        fyrr_storage::optional_head(&config)
            .await
            .unwrap()
            .is_none()
    );
    drop(deletion_boundary);
    drop(proxy);
}

#[tokio::test]
#[ignore = "real CLI stale deletion fence and source recovery"]
async fn stale_delete_fence_advances_head_before_source_write_on_local_storage() {
    let setup = setup_sized(Backend::Local, 8);
    let (_, commit, root) = incremental_source::fixture_host_at(8, true, "dense-fixture", setup);
    let output = hosts::host_command(&commit)
        .args([
            "writer",
            "namespace",
            "delete",
            "--export",
            root.join("missing-export").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
    store
        .head(&namespace.clone().join(".namespace-delete.json"))
        .await
        .unwrap();
    let before = store
        .get(&namespace.clone().join("head.json"))
        .await
        .unwrap();
    let old_version = UpdateVersion {
        e_tag: before.meta.e_tag.clone(),
        version: before.meta.version.clone(),
    };
    let before: ServingHead = fyrr_core::parse_contract(&before.bytes().await.unwrap()).unwrap();
    let source = fyrr_writer::sync_lease::CursorLease::acquire(
        &config,
        "incremental",
        fyrr_core::connector::SyncKind::Content,
    )
    .await
    .unwrap();
    let after = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
    assert!(after.lease.unwrap().epoch > before.lease.unwrap().epoch);
    assert!(matches!(
        fyrr_storage::delete_if_match(&config, "head.json", &old_version).await,
        Err(object_store::Error::Precondition { .. })
    ));
    assert!(
        fyrr_storage::optional_head(&config)
            .await
            .unwrap()
            .is_some()
    );
    source.release().await.unwrap();
}

#[tokio::test]
#[ignore = "real storage namespace deletion refuses an active source"]
async fn delete_refuses_active_source_worker_on_local_storage() {
    let setup = setup_sized(Backend::Local, 8);
    let (_, commit, root) = incremental_source::fixture_host_at(8, true, "dense-fixture", setup);
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
    let export = root.join("export");
    export_namespace(store.as_ref(), &namespace, &export).await;
    let source = fyrr_writer::sync_lease::CursorLease::acquire(
        &config,
        "incremental",
        fyrr_core::connector::SyncKind::Content,
    )
    .await
    .unwrap();
    assert!(matches!(
        fyrr_writer::commit::delete(&config, Some(&export), None).await,
        Err(fyrr_writer::WriterError::SyncBusy)
    ));
    assert!(
        fyrr_storage::optional_head(&config)
            .await
            .unwrap()
            .is_some()
    );
    source.release().await.unwrap();
}

#[tokio::test]
#[ignore = "real CLI detects a late worker PUT after export listing"]
async fn delete_refuses_envelope_arriving_after_export_listing() {
    use futures::TryStreamExt;
    let setup = setup_sized(Backend::Local, 8);
    let (worker, commit, root) =
        incremental_source::fixture_host_at(8, true, "dense-fixture", setup);
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
    let export = root.join("export");
    export_namespace(store.as_ref(), &namespace, &export).await;
    let (gate, hook) = boundary::RequestGate::new(|request, _, after| {
        after && request.starts_with("GET ") && request.contains("/dataset.lance/data/")
    });
    let (endpoint, proxy) = boundary::proxy_at_boundary(
        "local-storage".into(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let fault = boundary::proxied(&commit, &endpoint);
    let process = CommitProcess::spawn_command(
        &fault,
        &[
            "writer",
            "namespace",
            "delete",
            "--export",
            export.to_str().unwrap(),
        ],
        Arc::new(AtomicBool::new(false)),
    );
    gate.entered();
    let mut envelope = incremental_source::envelopes(&worker)
        .await
        .into_iter()
        .next()
        .unwrap()
        .1;
    envelope.sequence += 100;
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
            &namespace
                .clone()
                .join("envelopes")
                .join(format!("{}.json", envelope.envelope_id)),
            write_contract(&envelope).into(),
        )
        .await
        .unwrap();
    gate.release();
    assert!(!process.finish_bounded().status.success());
    assert!(
        fyrr_storage::optional_head(&config)
            .await
            .unwrap()
            .is_some()
    );
    let remaining: Vec<_> = store
        .list(Some(&namespace.join("envelopes")))
        .try_collect()
        .await
        .unwrap();
    assert!(remaining.iter().any(|entry| entry.location.filename()
        == Some(format!("{}.json", envelope.envelope_id).as_str())));
    drop(gate);
    drop(proxy);
}

fn without_sources() -> (PathBuf, PathBuf, FixtureRoot) {
    incremental_source::fixture_host_at(8, true, "dense-fixture", setup_sized(Backend::Local, 8))
}

/// A running `writer serve`, stopped on drop, also when an assertion fails.
struct Service(std::process::Child);
impl Drop for Service {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status();
        let until = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while std::time::Instant::now() < until {
            if self.0.try_wait().unwrap().is_some() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn delete_command(commit: &Path, args: &[&str]) -> Output {
    hosts::host_command(commit)
        .args(["writer", "namespace"])
        .args(args)
        .output()
        .unwrap()
}

#[tokio::test]
#[ignore = "real CLI namespace deletion removes the data on local storage"]
async fn delete_data_removes_every_object_and_the_name_is_created_again_on_local_storage() {
    use futures::TryStreamExt;
    let (_, commit, _root) = without_sources();
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let commit = quick_lease(&commit);
    let name = config.namespace.name.clone();
    let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
    let before = fyrr_storage::optional_head(&config)
        .await
        .unwrap()
        .unwrap()
        .incarnation;
    // Another name than the namespace's confirms nothing.
    let wrong = delete_command(&commit, &["delete", "--delete-data", "not-this-one"]);
    assert!(!wrong.status.success());
    assert!(
        String::from_utf8_lossy(&wrong.stderr).contains("delete_confirmation_invalid"),
        "{}",
        report(&wrong)
    );
    assert!(
        fyrr_storage::optional_head(&config)
            .await
            .unwrap()
            .is_some()
    );
    let deleted = delete_command(&commit, &["delete", "--delete-data", &name]);
    assert!(deleted.status.success(), "{}", report(&deleted));
    assert!(
        fyrr_storage::optional_head(&config)
            .await
            .unwrap()
            .is_none()
    );
    let left: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    assert!(left.is_empty(), "{left:?}");
    // No source writes a cursor into the deleted namespace.
    let source = fyrr_writer::sync_lease::CursorLease::acquire(
        &config,
        "incremental",
        fyrr_core::connector::SyncKind::Content,
    )
    .await;
    assert!(matches!(
        source,
        Err(fyrr_writer::WriterError::NamespaceUnavailable)
    ));
    let left: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    assert!(left.is_empty(), "{left:?}");
    // An object a late writer left under the prefix refuses the creation.
    let stray = namespace.clone().join("stray");
    store.put(&stray, "late".into()).await.unwrap();
    let refused = delete_command(&commit, &["create"]);
    assert!(!refused.status.success());
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("namespace_deleting"),
        "{}",
        report(&refused)
    );
    // With no head and no fence, the deletion still removes what remains.
    let cleaned = delete_command(&commit, &["delete", "--delete-data", &name]);
    assert!(cleaned.status.success(), "{}", report(&cleaned));
    let left: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    assert!(left.is_empty(), "{left:?}");
    let created = delete_command(&commit, &["create"]);
    assert!(created.status.success(), "{}", report(&created));
    let after = fyrr_storage::optional_head(&config)
        .await
        .unwrap()
        .unwrap()
        .incarnation;
    assert_ne!(before, after);
    // A creation interrupted before its head leaves only identity and policy:
    // repeating it succeeds.
    store
        .delete(&namespace.clone().join("head.json"))
        .await
        .unwrap();
    let repeated = delete_command(&commit, &["create"]);
    assert!(repeated.status.success(), "{}", report(&repeated));
    assert!(
        fyrr_storage::optional_head(&config)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
#[ignore = "real CLI interrupted namespace deletion resumes on local storage"]
async fn interrupted_delete_finishes_when_run_again_on_local_storage() {
    use futures::TryStreamExt;
    let (_, commit, root) = without_sources();
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let commit = quick_lease(&commit);
    let name = config.namespace.name.clone();
    let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
    let old = fyrr_storage::optional_head(&config)
        .await
        .unwrap()
        .unwrap()
        .incarnation;
    let fence = namespace.clone().join(".namespace-delete.json");
    let missing = root.join("missing-export");
    let refused = delete_command(&commit, &["delete", "--export", missing.to_str().unwrap()]);
    assert!(!refused.status.success());
    // Pause after storage removed the head, before purge checks ownership.
    // A second command takes over in that gap, then fails export verification.
    let (gate, hook) = boundary::RequestGate::new(|request, _, after| {
        after && request.starts_with("DELETE ") && request.contains("/head.json")
    });
    let stop = Arc::new(AtomicBool::new(false));
    let (endpoint, _proxy) =
        boundary::proxy_at_boundary("local-storage".into(), stop.clone(), hook);
    let unpublish = gate;
    let first = CommitProcess::spawn_command(
        &boundary::proxied(&commit, &endpoint),
        &["writer", "namespace", "delete", "--delete-data", &name],
        stop,
    );
    unpublish.entered();
    let blocked = fyrr_storage::optional_head(&config).await.unwrap();
    // A new head would be removed with the objects of the deletion.
    let created = delete_command(&commit, &["create"]);
    assert!(!created.status.success());
    assert!(
        String::from_utf8_lossy(&created.stderr).contains("namespace_deleting"),
        "{}",
        report(&created)
    );
    // Without a confirmation the command only prints its plan.
    let plan = delete_command(&commit, &["delete"]);
    assert!(plan.status.success(), "{}", report(&plan));
    assert!(String::from_utf8_lossy(&plan.stdout).contains("\"dry_run\":true"));
    let left: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    assert!(left.len() > 1);
    // The resumed deletion asks for the confirmation of a new one: an export
    // that does not hold the remaining objects deletes nothing.
    let refused = delete_command(&commit, &["delete", "--export", missing.to_str().unwrap()]);
    assert!(!refused.status.success());
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("export_invalid"),
        "{}",
        report(&refused)
    );
    let takeover = store.head(&fence).await.unwrap();
    unpublish.release();
    let result = first.finish_bounded();
    let stopped = !result.status.success()
        && String::from_utf8_lossy(&result.stderr).contains("namespace_deleting");
    assert!(stopped, "{}", report(&result));
    let kept: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    let original = left.iter().find(|o| o.location == fence).unwrap();
    assert_ne!(original.e_tag, takeover.e_tag);
    let fenced = |list: &[object_store::ObjectMeta]| match list.iter().find(|o| o.location == fence)
    {
        None => 0,
        Some(object) if object.e_tag == original.e_tag => 1,
        Some(object) if object.e_tag == takeover.e_tag => 2,
        Some(_) => panic!("unexpected deletion fence"),
    };
    assert_eq!(fenced(&kept), 2);
    assert!(
        kept.iter()
            .filter(|o| o.location != fence)
            .eq(left.iter().filter(|o| o.location != fence))
    );
    // The namespace is listed while any object remains under it.
    let listed = |prefix: &str| {
        let output = delete_command(&commit, &["list", "--prefix", prefix]);
        assert!(output.status.success(), "{}", report(&output));
        serde_json::from_slice::<Value>(&output.stdout).unwrap()
    };
    assert_eq!(listed(&name), json!({"namespaces":[name]}));
    assert_eq!(listed(&format!("{name}-")), json!({"namespaces":[]}));
    assert!(
        !delete_command(&commit, &["list", "--prefix", ""])
            .status
            .success()
    );
    let mut trace = vec![
        json!({"state":{"fence":fenced(&left)}}),
        json!({"action":"Unpublish","state":{"head":usize::from(blocked.is_some()),"fence":fenced(&left)}}),
        json!({"action":"Takeover","state":{"fence":fenced(std::slice::from_ref(&takeover))}}),
        json!({"action":"EnterPurge","state":{"checked":1,"stopped":stopped,"fence":fenced(&kept)}}),
    ];
    for attempt in 0..2 {
        let resumed = delete_command(&commit, &["delete", "--delete-data", &name]);
        assert!(resumed.status.success(), "{}", report(&resumed));
        let left: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
        if attempt == 0 {
            trace.push(
                json!({"action":"Release","state":{"head":0,"fence":fenced(&left),
                "objects":if left.is_empty() {vec![]} else {vec!["old"]}}}),
            );
        }
        assert!(left.is_empty(), "{left:?}");
        // No object is left under the name, so it is not listed.
        assert_eq!(listed(&name), json!({"namespaces":[]}));
    }
    let created = delete_command(&commit, &["create"]);
    assert!(created.status.success(), "{}", report(&created));
    let new = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
    trace.push(
        json!({"action":"Recreate","state":{"head":if old == new.incarnation {1} else {2},
        "fence":fenced(&store.list(Some(&namespace)).try_collect::<Vec<_>>().await.unwrap())}}),
    );
    record_trace("Purge", json!(trace));
}

/// A listed key that a delete does not remove, as of the folder marker `marker/` on S3,
/// which is listed as `marker`, ends the deletion with an error. Once it is gone, the
/// deletion run again finishes.
#[tokio::test]
#[ignore = "real CLI namespace deletion on local storage"]
async fn delete_ends_when_a_listed_key_is_not_removed_on_local_storage() {
    use futures::TryStreamExt;
    let (_, commit, _root) = without_sources();
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let commit = quick_lease(&commit);
    let name = config.namespace.name.clone();
    let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
    let marker = namespace.clone().join("marker");
    let listing = format!("list-type=2&prefix={namespace}/ ");
    let listed: boundary::ResponseTransform = Arc::new(move |request, response| {
        if request.contains(&listing) {
            boundary::rewrite_ok_body(response, |body| {
                let mut objects: Vec<Value> = serde_json::from_slice(body).unwrap();
                objects.push(
                    json!({"location": marker.as_ref(), "size": 0, "e_tag": null,
                    "version": null, "last_modified": fyrr_core::clock::now()}),
                );
                *body = serde_json::to_vec(&objects).unwrap();
                true
            });
        }
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (proxy, guard) = boundary::proxy_transform(endpoint, stop.clone(), listed, None);
    let marked = boundary::proxied(&commit, &proxy);
    let args = ["writer", "namespace", "delete", "--delete-data", &name];
    let output = CommitProcess::spawn_command(&marked, &args, stop).finish_bounded();
    assert!(!output.status.success());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(said.contains("namespace_deleting"), "{said}");
    let left: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    assert_eq!(left.len(), 1, "the fence: {left:?}");
    drop(guard);
    let resumed = delete_command(&commit, &["delete", "--delete-data", &name]);
    assert!(resumed.status.success(), "{}", report(&resumed));
    let left: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    assert!(left.is_empty(), "{left:?}");
}

#[tokio::test]
#[ignore = "real writer HTTP namespace deletion on local storage"]
async fn http_delete_needs_an_admin_key_and_the_repeated_name_on_local_storage() {
    use super::boundary::{BoundaryHook, proxied, proxy_at_boundary};
    use super::scim::{OP_TOKEN, SCIM_TOKEN, user};
    use futures::TryStreamExt;
    use std::sync::atomic::Ordering::SeqCst;
    use std::time::Duration;
    let (_, commit, root) = without_sources();
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let name = config.namespace.name.clone();
    let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
    let admin = format!("fyrr_key_{:064}", 1);
    let reader = format!("fyrr_key_{:064}", 2);
    let address = free_address();
    let text = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(
        &commit,
        format!(
            "{text}\n[[identity.api_keys]]\nname='delete-admin-q7x'\nkey={{env='FYRR_TEST_DELETE_ADMIN'}}\nroles=['admin']\n\
             [[identity.api_keys]]\nname='delete-read-q7x'\nkey={{env='FYRR_TEST_DELETE_READ'}}\nreaders=['usr:u0']\n\
             [identity.directory]\nprovider='scim'\nissuer='https://issuer.one'\nverified_domains=['example.test']\n\
             credentials={{env='SCIM_TOKEN'}}\nsync_interval='5m'\n\
             [writer.commit]\ncoalescing_timer='10m'\n# fyrr-test-lease-ttl = 3s\n[writer.serve.admin]\nlisten='{address}'\n\
             operator_token={{env='FYRR_TEST_DELETE_OPERATOR'}}\n"
        ),
    )
    .unwrap();
    let keys = |config: &Path| {
        let published = hosts::host_command(config)
            .args(["writer", "keys"])
            .env("FYRR_TEST_DELETE_ADMIN", &admin)
            .env("FYRR_TEST_DELETE_READ", &reader)
            .env("FYRR_TEST_DELETE_OPERATOR", OP_TOKEN)
            .env("SCIM_TOKEN", SCIM_TOKEN)
            .output()
            .unwrap();
        assert!(published.status.success(), "{}", report(&published));
    };
    keys(&commit);
    // While `hold` is set, the service's reads of the published keys are
    // counted, and each is answered only once `release` is set.
    let (hold, release) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let held = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (holding, released, counted) = (hold.clone(), release.clone(), held.clone());
    let hook: BoundaryHook = Arc::new(move |request, _, after| {
        if after
            && request.starts_with("GET ")
            && request.contains("/api-keys.json ")
            && holding.load(SeqCst)
        {
            counted.fetch_add(1, SeqCst);
            while !released.load(SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        false
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _proxy) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    // A held read is let go before the proxy's workers are joined, also on failure.
    struct Release(Arc<AtomicBool>);
    impl Drop for Release {
        fn drop(&mut self) {
            self.0.store(true, SeqCst);
        }
    }
    let _release = Release(release.clone());
    let served = proxied(&commit, &proxy);
    let stderr = root.join("service.stderr");
    let mut service = Service(
        hosts::worker_command(&served)
            .args(["writer", "serve", "--jobs", "1"])
            .env("FYRR_TEST_DELETE_ADMIN", &admin)
            .env("FYRR_TEST_DELETE_READ", &reader)
            .env("FYRR_TEST_DELETE_OPERATOR", OP_TOKEN)
            .env("SCIM_TOKEN", SCIM_TOKEN)
            .stdout(std::fs::File::create(root.join("service.stdout")).unwrap())
            .stderr(std::fs::File::create(&stderr).unwrap())
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(40))
        .build()
        .unwrap();
    let url = format!("http://{address}/v1/namespaces/{name}");
    wait_until_async(
        "the writer answers HTTP",
        Duration::from_secs(5),
        Duration::from_millis(50),
        async || {
            let probe = client
                .get(format!("http://{address}/admin/status"))
                .bearer_auth(OP_TOKEN);
            let status = ready_request(&mut service.0, &stderr, probe).await;
            status.filter(|status| status.is_success()).ok_or(status)
        },
    )
    .await;
    let body = json!({"namespace": name});
    let status = |request: reqwest::RequestBuilder| async move {
        request.send().await.unwrap().status().as_u16()
    };
    // Every refusal is the standard error shape: `{"error": "<code>"}`.
    let refused = |request: reqwest::RequestBuilder| async move {
        let answer = request.send().await.unwrap();
        let code = answer.status().as_u16();
        (code, answer.json::<serde_json::Value>().await.unwrap())
    };
    assert_eq!(
        refused(client.delete(&url).json(&body)).await,
        (401, json!({"error": "unauthorized"}))
    );
    let unauthorized = client.delete(&url).json(&body).send().await.unwrap();
    assert_eq!(
        unauthorized.headers().get("www-authenticate").unwrap(),
        "Bearer"
    );
    assert_eq!(
        refused(client.delete(&url).bearer_auth(&reader).json(&body)).await,
        (403, json!({"error": "forbidden"}))
    );
    // Requests with an unpublished key take no capacity while waiting for
    // the keys. A SCIM write and an operator request still get through.
    let unknown = format!("fyrr_key_{:064}", 3);
    // Each request goes over a connection of its own, and `written` counts it
    // once all of it is written to the socket; its answer is read after that.
    let written = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let delete = || {
        let content = body.to_string();
        let request = format!(
            "DELETE /v1/namespaces/{name} HTTP/1.1\r\nhost: {address}\r\n\
             authorization: Bearer {unknown}\r\ncontent-type: application/json\r\n\
             content-length: {}\r\nconnection: close\r\n\r\n{content}",
            content.len()
        );
        let written = written.clone();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
            socket.write_all(request.as_bytes()).await.unwrap();
            written.fetch_add(1, SeqCst);
            let mut answer = String::new();
            socket.read_to_string(&mut answer).await.unwrap();
            let status = answer.split(' ').nth(1).unwrap().parse::<u16>().unwrap();
            let json = &answer[answer.find('{').unwrap()..=answer.rfind('}').unwrap()];
            (
                status,
                serde_json::from_str::<serde_json::Value>(json).unwrap(),
            )
        })
    };
    hold.store(true, SeqCst);
    let mut waiting = vec![delete()];
    wait_until_async(
        "a read of the keys is held",
        Duration::from_secs(10),
        Duration::from_millis(10),
        async || match held.load(SeqCst) {
            0 => Err(0),
            reads => Ok(reads),
        },
    )
    .await;
    waiting.extend((1..16).map(|_| delete()));
    wait_until_async(
        "the 16 requests are written to their sockets",
        Duration::from_secs(10),
        Duration::from_millis(10),
        async || match written.load(SeqCst) {
            16 => Ok(()),
            count => Err(count),
        },
    )
    .await;
    let scim = async {
        let answer = client
            .post(format!("http://{address}/scim/v2/Users"))
            .bearer_auth(SCIM_TOKEN)
            .json(&user("held@example.test"))
            .send()
            .await
            .unwrap();
        (answer.status().as_u16(), answer.text().await.unwrap())
    };
    let operator = status(
        client
            .get(format!("http://{address}/admin/status"))
            .bearer_auth(OP_TOKEN),
    );
    let (scim, operator) = tokio::join!(scim, operator);
    assert_eq!(held.load(SeqCst), 1, "the read of the keys is still held");
    release.store(true, SeqCst);
    let mut answers = Vec::new();
    for answer in waiting {
        answers.push(answer.await.unwrap());
    }
    hold.store(false, SeqCst);
    assert_eq!(scim.0, 201, "{}", scim.1);
    assert_eq!(operator, 200);
    let unauthorized = (401, json!({"error": "unauthorized"}));
    assert!(
        answers.iter().all(|answer| *answer == unauthorized),
        "{answers:?}"
    );
    // The held read answered the first request, and the 15 others, all
    // written while it was held, shared the one read after it.
    assert_eq!(held.load(SeqCst), 2, "reads of the keys");
    // The ninth SCIM change is refused once eight wait for the lease.
    // Reads and administration of another namespace must still get through.
    let lease = super::write_service::held_lease(&commit).await;
    let mut changes = tokio::task::JoinSet::new();
    for _ in 0..9 {
        changes.spawn(status(
            client
                .delete(format!("http://{address}/scim/v2/Users/missing"))
                .bearer_auth(SCIM_TOKEN),
        ));
    }
    assert_eq!(changes.join_next().await.unwrap().unwrap(), 503);
    for (path, token) in [
        ("admin/status", OP_TOKEN),
        ("scim/v2/Users", SCIM_TOKEN),
        ("scim/v2/ServiceProviderConfig", SCIM_TOKEN),
    ] {
        assert_eq!(
            status(
                client
                    .get(format!("http://{address}/{path}"))
                    .bearer_auth(token)
            )
            .await,
            200,
            "{path}"
        );
    }
    assert_eq!(
        status(
            client
                .delete(format!("http://{address}/v1/namespaces/another"))
                .bearer_auth(&admin)
                .json(&json!({"namespace": "another"}))
        )
        .await,
        404
    );
    lease.release().await.unwrap();
    while let Some(answer) = changes.join_next().await {
        assert_eq!(answer.unwrap(), 404);
    }
    // A key published keys no longer hold is refused at the next request.
    let without_admin = commit.with_file_name("without-admin.toml");
    std::fs::write(
        &without_admin,
        std::fs::read_to_string(&commit).unwrap().replace_exactly(
            "[[identity.api_keys]]\nname='delete-admin-q7x'\nkey={env='FYRR_TEST_DELETE_ADMIN'}\nroles=['admin']\n",
            "",
            1,
        ),
    )
    .unwrap();
    keys(&without_admin);
    let another = json!({"namespace": "another"});
    assert_eq!(
        refused(client.delete(&url).bearer_auth(&admin).json(&another)).await,
        unauthorized
    );
    keys(&commit);
    assert_eq!(
        refused(client.delete(&url).bearer_auth(&admin)).await,
        (400, json!({"error": "body_invalid"})),
        "no name in the body"
    );
    assert_eq!(
        refused(
            client
                .delete(&url)
                .bearer_auth(&admin)
                .json(&json!({"namespace": "another"}))
        )
        .await,
        (400, json!({"error": "body_invalid"}))
    );
    assert!(
        fyrr_storage::optional_head(&config)
            .await
            .unwrap()
            .is_some()
    );
    // A source worker of the service may hold its cursor for a moment.
    wait_until_async(
        "the namespace is deleted",
        Duration::from_secs(60),
        Duration::from_millis(500),
        async || {
            let code = status(client.delete(&url).bearer_auth(&admin).json(&body)).await;
            match code {
                200 => Ok(()),
                503 => Err(code),
                _ => panic!("answered {code}"),
            }
        },
    )
    .await;
    let left: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    assert!(left.is_empty(), "{left:?}");
}

/// A deletion that stopped right after it removed the fence, before it synced the
/// namespace's directory, leaves that directory without objects. Run again, it
/// finds no head, no fence and no object, and answers the namespace deleted only
/// after it synced the directory, so that the removal of the fence is durable.
#[tokio::test]
#[ignore = "real CLI namespace deletion and fsync recorder on local storage"]
async fn delete_run_again_after_the_fence_was_removed_syncs_the_directory_on_local_storage() {
    let (_, commit, root) = without_sources();
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let commit = quick_lease(&commit);
    let name = config.namespace.name.clone();
    let deleted = delete_command(&commit, &["delete", "--delete-data", &name]);
    assert!(deleted.status.success(), "{}", report(&deleted));
    // The directory the stopped deletion left: its fence unlinked, and the
    // directory neither synced nor removed.
    let storage = PathBuf::from(config.storage.uri.strip_prefix("file://").unwrap());
    let directory = storage.join("namespaces").join(&name);
    std::fs::create_dir_all(&directory).unwrap();
    let log = root.join("delete-again-syncs.jsonl");
    std::fs::write(&log, "").unwrap();
    let again = hosts::host_command(&commit)
        .env("FYRR_TEST_SYNC_LOG", &log)
        .args(["writer", "namespace", "delete", "--delete-data", &name])
        .output()
        .unwrap();
    assert!(again.status.success(), "{}", report(&again));
    assert!(String::from_utf8_lossy(&again.stdout).contains("\"deleted\":true"));
    let synced: Vec<PathBuf> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|event| event["event"] == "sync" && event["directory"] == true)
        .map(|event| PathBuf::from(event["path"].as_str().unwrap()))
        .collect();
    for directory in [format!("namespaces/{name}"), "namespaces".to_owned()] {
        assert!(
            synced.iter().any(|path| path.ends_with(&directory)),
            "{directory} was not synced before the answer: {synced:?}"
        );
    }
}

/// A deletion killed between the unlink of an object in a subdirectory of the
/// namespace, such as `policy/`, and the sync of that directory leaves the
/// directory empty and the unlink unsynced; no listing shows it. Run again, the
/// deletion syncs and removes such a directory before it removes the fence, so
/// that no removed object can come back without the fence that marks the
/// deletion.
#[tokio::test]
#[ignore = "real CLI namespace deletion and fsync recorder on local storage"]
async fn delete_run_again_syncs_an_emptied_subdirectory_before_the_fence_on_local_storage() {
    use futures::TryStreamExt;
    let (_, commit, root) = without_sources();
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let commit = quick_lease(&commit);
    let name = config.namespace.name.clone();
    let (store, namespace) = fyrr_storage::namespace_store(&config).unwrap();
    // A refused export leaves the fence; the objects removed but the fence, and
    // `policy/` made again empty, are what the killed run leaves.
    let missing = root.join("missing-export");
    let refused = delete_command(&commit, &["delete", "--export", missing.to_str().unwrap()]);
    assert!(!refused.status.success());
    let fence = namespace.clone().join(".namespace-delete.json");
    let objects: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    for object in objects.iter().filter(|object| object.location != fence) {
        store.delete(&object.location).await.unwrap();
    }
    let storage = PathBuf::from(config.storage.uri.strip_prefix("file://").unwrap());
    let directory = storage.join("namespaces").join(&name);
    std::fs::create_dir_all(directory.join("policy")).unwrap();
    let log = root.join("delete-subdirectory-syncs.jsonl");
    std::fs::write(&log, "").unwrap();
    let again = hosts::host_command(&commit)
        .env("FYRR_TEST_SYNC_LOG", &log)
        .args(["writer", "namespace", "delete", "--delete-data", &name])
        .output()
        .unwrap();
    assert!(again.status.success(), "{}", report(&again));
    assert!(String::from_utf8_lossy(&again.stdout).contains("\"deleted\":true"));
    let events: Vec<Value> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let at = |wanted: &dyn Fn(&Value) -> bool| events.iter().position(wanted);
    let policy = at(&|event| {
        event["event"] == "sync"
            && PathBuf::from(event["path"].as_str().unwrap())
                .ends_with(format!("namespaces/{name}/policy"))
    });
    let unlinked = at(&|event| {
        event["event"] == "unlink"
            && PathBuf::from(event["path"].as_str().unwrap()).ends_with(".namespace-delete.json")
    });
    assert!(
        matches!((policy, unlinked), (Some(policy), Some(unlinked)) if policy < unlinked),
        "policy/ synced before the fence went: {policy:?} {unlinked:?}"
    );
    assert!(
        !directory.exists(),
        "the namespace's directories are removed"
    );
}
