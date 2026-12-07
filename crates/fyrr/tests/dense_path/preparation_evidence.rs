//! Command-local preparation evidence retains fresh discovery and immutable identity.
use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[allow(clippy::print_stdout)] // Emit request counts for reproducible before/after runs.
#[tokio::test]
#[ignore = "real CLI multi-kind preparation on local storage"]
async fn preparation_reuses_bodies_but_discovers_new_envelopes_on_local_storage() {
    let setup = setup_sized(Backend::Local, 8);
    let (worker, commit, root) =
        incremental_source::fixture_host_at(8, true, "dense-fixture", setup);
    incremental_source::publish_initial(&worker, &commit, &root);
    let config = fyrr_core::config::load(&worker).unwrap().config;
    let (_, namespace) = fyrr_reader::storage::namespace_store(&config).unwrap();
    let template = incremental_source::envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == fyrr_core::connector::SyncKind::Members)
        .unwrap()
        .1;
    let mut seed = Vec::new();
    for n in 0..128 {
        let mut envelope = template.clone();
        envelope.source_id = "other-source".into();
        envelope.sequence = n + 100;
        envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
            &envelope.namespace,
            &envelope.source_id,
            envelope.kind,
            envelope.sequence,
            envelope.rejection_generation,
            envelope.cursor.start.as_deref(),
            envelope.lease_generation,
        );
        seed.push((
            namespace
                .clone()
                .join("envelopes")
                .join(format!("{}.json", envelope.envelope_id)),
            write_contract(&envelope),
        ));
    }
    fyrr_reader::storage::test_store::seed_local_fixture(&config, seed).unwrap();
    let gets = Arc::new(AtomicUsize::new(0));
    let lists = Arc::new(AtomicUsize::new(0));
    let mut late = template.clone();
    late.sequence = 100;
    late.envelope_id = fyrr_core::envelope::leased_envelope_id(
        &late.namespace,
        &late.source_id,
        late.kind,
        late.sequence,
        late.rejection_generation,
        late.cursor.start.as_deref(),
        late.lease_generation,
    );
    let late_id = late.envelope_id.clone();
    let late_path = namespace
        .clone()
        .join("envelopes")
        .join(format!("{late_id}.json"));
    let injected = Arc::new(AtomicBool::new(false));
    let seen_late = Arc::new(AtomicBool::new(false));
    let hook_injected = injected.clone();
    let hook_late = seen_late.clone();
    let seen_gets = gets.clone();
    let seen_lists = lists.clone();
    let hook: boundary::BoundaryHook = Arc::new(move |request, body, after| {
        if after
            && request.starts_with("PUT ")
            && request.contains("/cursors/incremental-content.json")
            && serde_json::from_slice::<fyrr_core::connector::CursorState>(body).is_ok_and(
                |state| {
                    state
                        .lease
                        .is_some_and(|lease| lease.expires_at <= fyrr_core::clock::now())
                },
            )
            && !hook_injected.swap(true, Ordering::SeqCst)
        {
            fyrr_reader::storage::test_store::seed_local_fixture(
                &config,
                vec![(late_path.clone(), write_contract(&late))],
            )
            .unwrap();
        }
        if !after && request.starts_with("GET ") && request.contains(&late_id) {
            hook_late.store(true, Ordering::SeqCst);
        }

        if !after && request.starts_with("GET ") {
            if request.contains("/envelopes/") {
                seen_gets.fetch_add(1, Ordering::SeqCst);
            }
            if request.contains("list-type=2") && request.contains("envelopes") {
                seen_lists.fetch_add(1, Ordering::SeqCst);
            }
        }
        false
    });
    let (endpoint, proxy) = boundary::proxy_at_boundary(
        "local-storage".into(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let proxied = boundary::proxied(&worker, &endpoint);
    let output = hosts::worker_command(&proxied)
        .args([
            "writer",
            "sync",
            "incremental",
            "--kind",
            "content",
            "--kind",
            "permissions",
            "--kind",
            "members",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let gets = gets.load(Ordering::SeqCst);
    let lists = lists.load(Ordering::SeqCst);
    println!("preparation-evidence: envelope_gets={gets}, envelope_lists={lists}");
    // The late envelope of this source and the content of this command, each once.
    assert_eq!(gets - lists, 2, "envelope bodies were read");
    assert_eq!(
        lists, 2,
        "content and permissions discover fresh envelopes, members read no log"
    );
    assert!(
        injected.load(Ordering::SeqCst),
        "late-envelope injection did not execute"
    );
    assert!(
        seen_late.load(Ordering::SeqCst),
        "late envelope was not discovered"
    );
    drop(proxy);
}
