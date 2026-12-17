//! Writer processes that share a namespace: its lease, turns and stops.
use super::*;

/// Waits up to `timeout` until the writer process, sent `TERM`, has exited.
async fn exits(writer: &mut Writer, timeout: Duration) {
    wait_until_async(
        "the writer exits",
        timeout,
        Duration::from_millis(50),
        async || writer.child.try_wait().unwrap().ok_or("running"),
    )
    .await;
}

/// While another process holds the lease of a namespace, its writes wait with
/// nothing written but the rows that no version names, and the other namespaces
/// are served. A caller that goes away does not withdraw its write. A writer
/// that stops withdraws what it has not begun, and says so.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_waits_for_a_lease_that_another_process_holds_on_storage() {
    let _spill = crate::common::park("api-memory");
    let (config, root, mut writer) = started("open = true").await;
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let first = row("first");
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await, one);
    let count = async |id: &str| {
        stored(&config, &format!("root_id = '{id}'"))
            .await
            .num_rows()
    };
    let send = |id: &str| {
        writer
            .documents("dense-fixture")
            .bearer_auth(secret(WRITE_KEY))
            .json(&row(id))
            .send()
    };

    let lease = held_lease(&config).await;
    let written = || {
        let of = |prefix| objects(&config, prefix);
        (of("envelopes"), of("cursors"), of("publications"))
    };
    let before = (written(), objects(&config, "dataset.lance/_versions"));
    let data = objects(&config, "dataset.lance/data").len();
    let waiting = tokio::spawn(send("held"));
    staged(&config, data, 1).await;
    let gone = tokio::spawn(send("gone"));
    staged(&config, data, 2).await;
    gone.abort();
    assert_eq!(writer.post(WRITE_KEY, "shop-a", &row("a")).await, one);
    // Longer than a schema change waits for a foreign lease.
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert!(!waiting.is_finished());
    assert_eq!(
        before,
        (written(), objects(&config, "dataset.lance/_versions"))
    );
    lease.release().await.unwrap();
    let answer = waiting.await.unwrap().unwrap();
    assert_eq!(answer.status(), 200);
    assert_eq!((count("held").await, count("gone").await), (1, 1));

    let lease = held_lease(&config).await;
    let data = objects(&config, "dataset.lance/data").len();
    let waiting = tokio::spawn(send("stopped"));
    staged(&config, data, 1).await;
    let policies = objects(&config, "policy");
    let mut schema = row("schema");
    schema["upserts"][0]["extra"] = json!(1);
    let changing = tokio::spawn(
        writer
            .documents("dense-fixture")
            .bearer_auth(secret(WRITE_KEY))
            .json(&schema)
            .send(),
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!changing.is_finished());
    Command::new("kill")
        .args(["-TERM", &writer.child.id().to_string()])
        .status()
        .unwrap();
    let answer = waiting.await.unwrap().unwrap();
    assert_eq!(answer.status(), 503);
    assert_eq!(
        answer.json::<Value>().await.unwrap(),
        json!({"error": "unavailable"})
    );
    let refused = tokio::time::timeout(Duration::from_secs(3), changing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(refused.status(), 503);
    assert_eq!(
        refused.json::<Value>().await.unwrap(),
        json!({"error":"unavailable"})
    );
    exits(&mut writer, Duration::from_secs(30)).await;
    assert_eq!(objects(&config, "policy"), policies);
    lease.release().await.unwrap();
    drop(writer);
    assert_eq!(objects(&config, "dataset.lance/data").len(), data);
    assert_eq!(count("stopped").await, 0);
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// A Keycloak admin API that holds every request until it is opened, then
/// answers 500: a directory pull that holds the namespace lease while it reads.
struct HeldKeycloak {
    endpoint: String,
    state: std::sync::Arc<(std::sync::Mutex<(usize, bool)>, std::sync::Condvar)>,
}
impl HeldKeycloak {
    fn start() -> Self {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let state =
            std::sync::Arc::new((std::sync::Mutex::new((0, false)), std::sync::Condvar::new()));
        let shared = state.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let shared = shared.clone();
                std::thread::spawn(move || {
                    let mut request = Vec::new();
                    let mut buffer = [0; 1024];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        match stream.read(&mut buffer) {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buffer[..n]),
                        }
                    }
                    let (lock, changed) = &*shared;
                    let mut state = lock.lock().unwrap();
                    state.0 += 1;
                    changed.notify_all();
                    while !state.1 {
                        state = changed.wait(state).unwrap();
                    }
                    drop(state);
                    let _ = stream.write_all(
                        b"HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    );
                });
            }
        });
        Self { endpoint, state }
    }

    /// Waits until `n` requests arrived in all.
    fn arrived(&self, n: usize) {
        let (lock, changed) = &*self.state;
        let state = lock.lock().unwrap();
        let (state, wait) = changed
            .wait_timeout_while(state, Duration::from_secs(120), |state| state.0 < n)
            .unwrap();
        assert!(!wait.timed_out(), "{} Keycloak requests", state.0);
    }

    /// Points the directory of `config` at this Keycloak, its token in
    /// `KEYCLOAK_TOKEN`.
    fn configure(&self, config: &Path) {
        let text = std::fs::read_to_string(config).unwrap()
            + &format!(
                "\n[identity.directory]\nprovider = 'keycloak'\nendpoint = '{}'\nrealm = 'held'\n\
                 verified_domains = ['example.test']\ncredentials = {{ env = 'KEYCLOAK_TOKEN' }}\n\
                 sync_interval = '15m'\n",
                self.endpoint
            );
        std::fs::write(config, text).unwrap();
    }

    fn open(&self, open: bool) {
        let (lock, changed) = &*self.state;
        lock.lock().unwrap().1 = open;
        changed.notify_all();
    }
}

/// A stop of `writer serve` while its directory pull waits for Keycloak ends the
/// pull's read and gives the namespace lease back: the service exits before the
/// read's own HTTP timeout, 15 s after Keycloak got the request it holds. A pull
/// that the stop did not end would keep the service until then.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_a_stop_ends_a_directory_pull_and_frees_the_lease_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let keycloak = HeldKeycloak::start();
    keycloak.configure(&config);
    success(&config, &["writer", "namespace", "create"]);
    let token = [("KEYCLOAK_TOKEN", "held-fixture-token")];
    // The first tick of the directory timer starts a pull, which waits for Keycloak.
    let mut writer = Writer::start_with(&config, &root, address, &token).await;
    keycloak.arrived(1);
    let blocked = std::time::Instant::now();
    // The local queue publishes under the pull's lease while another process stays fenced.
    let update = json!({"upserts":[{"id":"during", "text":"during", "vector":vector(0, 1024)}]});
    let answer = tokio::time::timeout(
        Duration::from_secs(10),
        writer.post(WRITE_KEY, "dense-fixture", &update),
    )
    .await
    .expect("a document write waited for the blocked Keycloak read");
    assert_eq!(answer, (200, json!({"upserted": 1, "deleted": 0})));
    let loaded = fyrr_core::config::load(&config).unwrap();
    assert!(matches!(
        fyrr_writer::lease::LeaseGuard::acquire(&loaded.config).await,
        Err(fyrr_writer::WriterError::CommitterBusy)
    ));
    Command::new("kill")
        .args(["-TERM", &writer.child.id().to_string()])
        .status()
        .unwrap();
    // Include the write in the original deadline, before Keycloak's request timeout.
    exits(
        &mut writer,
        Duration::from_secs(14).saturating_sub(blocked.elapsed()),
    )
    .await;
    let lease = fyrr_writer::lease::LeaseGuard::acquire(&loaded.config)
        .await
        .expect("the stopped pull released the lease");
    assert!(lease.head().await.unwrap().content.is_some());
    lease.release().await.unwrap();
    keycloak.open(true);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A directory pull that Keycloak answers with a 5xx on every try is logged
/// with its code, as a client sees it, and the closed cause: a bad credential
/// or a malformed answer would log the same code.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_a_failed_directory_pull_logs_its_cause_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let keycloak = HeldKeycloak::start();
    keycloak.open(true);
    keycloak.configure(&config);
    success(&config, &["writer", "namespace", "create"]);
    let token = [("KEYCLOAK_TOKEN", "held-fixture-token")];
    // The first tick of the directory timer starts a pull; every try fails.
    let mut writer = Writer::start_with(&config, &root, address, &token).await;
    let expected = "writer_service event=directory_pull_failed code=directory_pull_failed \
                    cause=retries_exhausted\n";
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let log = loop {
        let log = std::fs::read_to_string(root.join("service.stderr")).unwrap_or_default();
        if log.contains(expected) || std::time::Instant::now() > deadline {
            break log;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(log.contains(expected), "{log}");
    assert!(!log.contains("held-fixture-token"), "{log}");
    // The first request and its three retries.
    keycloak.arrived(4);
    Command::new("kill")
        .args(["-TERM", &writer.child.id().to_string()])
        .status()
        .unwrap();
    exits(&mut writer, Duration::from_secs(60)).await;
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A stop of `writer serve` while its directory pull writes the snapshot does
/// not end the publication: storage refusing that write is logged as a failed
/// pull with its code, as without a stop, and the lease is given back.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_a_publication_refused_after_a_stop_is_logged_on_storage() {
    use super::boundary::{RequestGate, proxy_at_boundary};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    success(&config, &["writer", "namespace", "create"]);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let mut directory = super::directory::snapshot(&loaded.config, "snapshot");
    directory.users.push(super::directory::user(
        &loaded.config,
        "fixture@example.test",
    ));
    let file = root.join("directory-snapshot.json");
    std::fs::write(&file, fyrr_core::write_contract(&directory)).unwrap();
    // Storage holds the write of the sealed snapshot, then refuses it.
    let (gate, hook) = RequestGate::rejecting(|request, _, after| {
        !after && request.starts_with("PUT ") && request.contains("/directory/")
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, observer) = proxy_at_boundary(
        endpoint.clone(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hook,
    );
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly(&endpoint, &proxy, 1)
        + &format!(
            "\n[identity.directory]\nprovider = 'snapshot'\nsnapshot_file = '{}'\n\
             sync_interval = '15m'\n",
            file.display()
        );
    std::fs::write(&config, text).unwrap();
    // The first tick of the directory timer pulls the snapshot and writes it.
    let mut writer = Writer::start(&config, &root, address).await;
    gate.entered();
    Command::new("kill")
        .args(["-TERM", &writer.child.id().to_string()])
        .status()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    gate.release();
    exits(&mut writer, Duration::from_secs(60)).await;
    let log = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(
        log.contains(
            "writer_service event=directory_pull_failed code=storage_unavailable \
             cause=permission_denied\n"
        ),
        "{log}"
    );
    let lease = fyrr_writer::lease::LeaseGuard::acquire(&loaded.config)
        .await
        .expect("the pull released the lease");
    lease.release().await.unwrap();
    drop(gate);
    drop(observer);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A process whose clients never pause leaves the lease to another process that
/// waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_two_processes_take_turns_on_storage() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    const CLIENTS: usize = 4;
    const LIMIT: Duration = Duration::from_secs(40);
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let writer = Writer::start(&config, &root, address).await;
    let second = another(&config, &root, address, "second").await;
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let first = row("first");
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await, one);

    // Each client sends its next request as soon as the last is answered, until
    // the other process has had two turns.
    let (begun, turns, sent) = (Instant::now(), AtomicUsize::new(0), AtomicUsize::new(0));
    let busy = || turns.load(Ordering::Relaxed) < 2 && begun.elapsed() < LIMIT;
    let clients = futures::future::join_all((0..CLIENTS).map(|n| {
        let (writer, sent, busy, one, row) = (&writer, &sent, &busy, &one, &row);
        async move {
            for m in 0.. {
                if !busy() {
                    break;
                }
                let body = row(&format!("c{n}-{m}"));
                assert_eq!(&writer.post(WRITE_KEY, "dense-fixture", &body).await, one);
                sent.fetch_add(1, Ordering::Relaxed);
            }
        }
    }));
    let waiting = async {
        let mut bound = 1;
        for n in 0..2 {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let asked = Instant::now();
            let body = row(&format!("second-{n}"));
            assert_eq!(second.post(WRITE_KEY, "dense-fixture", &body).await, one);
            turns.fetch_add(1, Ordering::Relaxed);
            // Each 500 ms, and each 50 ms once another got the lease before: after a
            // turn and two gaps. A busy host may stretch the other's turn beyond them.
            let passed_over = asked
                .elapsed()
                .saturating_sub(Duration::from_millis(11_100));
            bound += asked.elapsed().as_millis() / 250 + passed_over.as_millis() / 50;
        }
        (begun.elapsed(), bound)
    };
    let ((), (waited, bound)) = tokio::join!(async { drop(clients.await) }, waiting);
    assert!(waited < LIMIT, "the other process waited {waited:?}");
    drop((writer, second));
    let log = std::fs::read_to_string(root.join("second/service.stderr")).unwrap();
    let tries = log.matches("writer_busy holder=").count() as u128;
    assert!(tries > 2, "{tries} tries");
    assert!(tries <= bound, "{tries} tries in {waited:?}");
    let rows = async |filter| stored(&config, filter).await.num_rows();
    assert_eq!(
        rows("root_id LIKE 'c%'").await,
        sent.load(Ordering::Relaxed)
    );
    assert_eq!(rows("root_id LIKE 'second-%'").await, 2);
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// Each process writes a namespace of its own without a pause, and one that has a
/// request for the namespace of the process before it waits for that one's lease
/// no longer than when it has nothing else to write. A write to another namespace
/// of the same process waits for no turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_processes_take_turns_beside_their_other_namespaces_on_storage() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    const CLIENTS: usize = 2;
    // The turn of 10 s, the gap, and the publications in progress, on a busy host.
    const LIMIT: Duration = Duration::from_secs(25);
    let names = ["dense-fixture", "shop-b", "shop-c"];
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let mut writers = vec![Arc::new(Writer::start(&config, &root, address).await)];
    for name in names {
        assert_eq!(writers[0].post(WRITE_KEY, name, &row("first")).await, one);
    }
    let (begun, done) = (Instant::now(), AtomicBool::new(false));
    tokio::join!(
        async {
            futures::future::join_all((0..2 * CLIENTS).map(async |n| {
                // Not in step: one always waits as the others are answered.
                tokio::time::sleep(Duration::from_millis(50 * n as u64)).await;
                while !done.load(Ordering::Relaxed) {
                    let body = row(&format!("alone-{n}"));
                    assert_eq!(writers[0].post(WRITE_KEY, names[0], &body).await, one);
                }
            }))
            .await;
        },
        async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let other = writers[0].post(WRITE_KEY, names[1], &row("other")).await;
            assert_eq!(other, one);
            let waited = begun.elapsed();
            assert!(waited < Duration::from_secs(9), "{waited:?}");
            done.store(true, Ordering::Relaxed);
        }
    );
    for name in ["second", "third"] {
        writers.push(Arc::new(another(&config, &root, address, name).await));
        let stop = Arc::new(AtomicBool::new(false));
        let mut clients = Vec::new();
        for (at, writer) in writers.iter().enumerate() {
            for n in 0..CLIENTS {
                let (writer, stop, one) = (writer.clone(), stop.clone(), one.clone());
                clients.push(tokio::spawn(async move {
                    for m in 0.. {
                        if stop.load(Ordering::Relaxed) {
                            break;
                        }
                        let body = row(&format!("c{n}-{m}"));
                        assert_eq!(writer.post(WRITE_KEY, names[at], &body).await, one);
                    }
                }));
            }
            // The processes are not in step.
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        futures::future::join_all((1..writers.len()).map(|at| {
            let (writer, one, body) = (&writers[at], &one, row(&format!("waits-{name}-{at}")));
            async move {
                let answer = writer.post(WRITE_KEY, names[at - 1], &body);
                let answer = tokio::time::timeout(LIMIT, answer).await;
                assert_eq!(answer.as_ref(), Ok(one), "process {at} of {name}");
            }
        }))
        .await;
        stop.store(true, Ordering::Relaxed);
        for client in clients {
            client.await.unwrap();
        }
    }
    drop(writers);
    let waited = stored(&config, "root_id LIKE 'waits-%'").await.num_rows();
    assert_eq!(waited, 2);
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}
