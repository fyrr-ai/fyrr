//! `writer serve` maintains the namespaces of its deployment that nobody writes to.
use super::super::corrections::{BoundaryHook, ProxyGuard, proxy_at_boundary};
use super::super::write_api::{WRITE_KEY, Writer, configure, held_lease, vector};
use super::turns::{LIMIT, history, reached, storage_of, until};
use super::*;
use fyrr_core::limits::VERSION_GRACE;
use std::sync::Mutex;

const SECRET: &str = "xylophonequartz7391";
const DAY: Duration = Duration::from_secs(24 * 3600);
/// Past the grace since the last look at the deployment, and since the last maintenance.
const HOUR: Duration = Duration::from_secs(VERSION_GRACE.as_secs() + 60);

struct Deployment {
    config: PathBuf,
    root: FixtureRoot,
    address: std::net::SocketAddr,
}
impl Deployment {
    fn new() -> Self {
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        let text = std::fs::read_to_string(&config).unwrap().replace(
            "coalescing_timer='10m'",
            "# fyrr-test-lease-ttl = 5s\ncoalescing_timer='1s'",
        );
        std::fs::write(&config, text).unwrap();
        success(&config, &["writer", "namespace", "create"]);
        Self {
            config,
            root,
            address,
        }
    }

    /// The configuration of the namespace `name`.
    fn of(&self, name: &str) -> PathBuf {
        let path = self.config.with_file_name(format!("{name}.toml"));
        let text = std::fs::read_to_string(&self.config).unwrap();
        std::fs::write(&path, text.replace("dense-fixture", name)).unwrap();
        path
    }

    async fn serve(&self) -> Writer {
        Writer::start(&self.config, &self.root, self.address).await
    }

    /// Its writer, with each request to storage shown to `hook`.
    async fn serve_behind(
        &self,
        hook: impl Fn(&str, bool) + Send + Sync + 'static,
    ) -> (ProxyGuard, Writer) {
        let hook: BoundaryHook = Arc::new(move |request, _, after| {
            hook(request.lines().next().unwrap_or_default(), after);
            false
        });
        let (endpoint, guard) = proxy_at_boundary(
            std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
            Arc::new(AtomicBool::new(false)),
            hook,
        );
        let proxied = proxied(&self.config, &endpoint);
        let writer = Writer::start(&proxied, &self.root, self.address).await;
        (guard, writer)
    }

    /// Another process of this deployment, with `from` as `to` in its configuration.
    async fn another(&self, name: &str, from: &str, to: &str) -> Writer {
        let own = free_address();
        let text = std::fs::read_to_string(&self.config).unwrap();
        assert!(text.contains(from));
        let text = text
            .replace(&self.address.to_string(), &own.to_string())
            .replace(from, to);
        let config = self.config.with_file_name(format!("{name}.toml"));
        std::fs::write(&config, text).unwrap();
        let logs = self.root.join(name);
        std::fs::create_dir_all(&logs).unwrap();
        Writer::start(&config, &logs, own).await
    }

    /// A namespace that was maintained, and left alone after a delete of one of its rows.
    async fn forget(&self, writer: &Writer, name: &str) {
        let body = json!({"upserts": [
            {"id": "a", "text": format!("the {SECRET} of {name}"), "vector": vector(1, 1024)},
            {"id": "b", "text": "what stays", "vector": vector(2, 1024)},
        ]});
        post(writer, name, &body).await;
        self.completed(name, None).await;
        post(writer, name, &json!({"deletes": ["a"]})).await;
        self.free(name).await;
    }

    async fn completed(
        &self,
        name: &str,
        before: Option<chrono::DateTime<chrono::Utc>>,
    ) -> chrono::DateTime<chrono::Utc> {
        let config = self.of(name);
        let began = Instant::now();
        loop {
            let at = publication(&config).await.1.maintenance_completed_at;
            if at > before {
                self.free(name).await;
                return at.unwrap();
            }
            assert!(began.elapsed() < LIMIT, "{name}: {}", self.log());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Nobody holds the lease of the namespace.
    async fn free(&self, name: &str) {
        let config = self.of(name);
        let began = Instant::now();
        let now = fyrr_core::clock::now;
        while publication(&config)
            .await
            .0
            .lease
            .is_some_and(|l| l.expires_at > now())
        {
            assert!(began.elapsed() < LIMIT, "{name}: {}", self.log());
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.root.join("service.stderr")).unwrap_or_default()
    }

    /// The files of the namespace that hold the text of the deleted row.
    fn holding(&self, name: &str) -> Vec<PathBuf> {
        let mut held = Vec::new();
        let mut left = vec![storage_of(&self.of(name), name)];
        while let Some(directory) = left.pop() {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    left.push(path);
                } else if std::fs::read(&path)
                    .unwrap_or_default()
                    .windows(SECRET.len())
                    .any(|bytes| bytes == SECRET.as_bytes())
                {
                    held.push(path);
                }
            }
        }
        held
    }
}

async fn post(writer: &Writer, name: &str, body: &Value) {
    let (status, answer) = writer.post(WRITE_KEY, name, body).await;
    assert_eq!(status, 200, "{answer}");
}

fn advance(by: Duration) {
    fyrr_core::clock::advance(by).unwrap();
}

fn reads_head(request: &str, name: &str) -> bool {
    request.starts_with("GET ") && request.contains(&format!("/namespaces/{name}/head.json"))
}

fn reads_manifest(request: &str, name: &str) -> bool {
    request.starts_with("GET ") && request.contains(&format!("/namespaces/{name}/publications/"))
}

/// The last request to a namespace deletes a text: with no further request it leaves the served
/// version after the grace, and every retained one, and the files of the others, after the window.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_of_an_idle_namespace_removes_what_was_deleted_on_storage() {
    let deployment = Deployment::new();
    let writer = deployment.serve().await;
    deployment.forget(&writer, "shop-b").await;
    let config = deployment.of("shop-b");
    let (_, deleted) = publication(&config).await;
    // The files of a version that hold the text.
    let holding = |manifest: &fyrr_core::publication::ContentManifest| {
        let root = storage_of(&config, "shop-b").join("dataset.lance");
        let holds = deployment.holding("shop-b");
        let files = manifest.files.iter().map(|file| root.join(&file.path));
        files
            .filter(|path| holds.contains(path))
            .collect::<Vec<_>>()
    };
    let held = holding(&deleted);
    assert!(!held.is_empty());

    advance(HOUR);
    let first = deployment
        .completed("shop-b", deleted.maintenance_completed_at)
        .await;
    let compacted = publication(&config).await.1;
    assert!(holding(&compacted).is_empty());
    assert_eq!(holding(&deleted), held, "still retained");

    advance(DAY);
    deployment.completed("shop-b", Some(first)).await;
    let retained = history(&config).await;
    for manifest in &retained {
        assert!(manifest.sequence > deleted.sequence);
        assert_eq!(holding(manifest), Vec::<PathBuf>::new());
    }
    assert!(held.iter().all(|path| !path.exists()), "{held:?}");
    let second = publication(&config).await.1;
    advance(DAY);
    deployment
        .completed("shop-b", second.maintenance_completed_at)
        .await;
    let third = publication(&config).await.1;
    // What has nothing to compact or merge is published once.
    assert_eq!(third.sequence, second.sequence + 1);
    // What no version names is the file that the request came with: Lance keeps it for a week.
    let left = deployment.holding("shop-b");
    assert!(left.len() <= 1, "{left:?}");
    let log = deployment.log();
    assert!(!log.contains("sweep_"), "{log}");
    drop(writer);
    assert_eq!(command(&config, &["writer", "verify"])["verified"], true);
}

/// A namespace that is deleted, or deleted and created again, after it was found and before its
/// lease is taken is left alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_of_an_idle_namespace_leaves_one_replaced_meanwhile_on_storage() {
    let deployment = Deployment::new();
    let writer = deployment.serve().await;
    for name in ["shop-b", "shop-c"] {
        deployment.forget(&writer, name).await;
    }
    drop(writer);
    advance(HOUR);
    let heads = Arc::new(Mutex::new(0));
    let [held, go, ahead, taken]: [Arc<AtomicBool>; 4] = Default::default();
    let hook = {
        let (held, go, ahead, taken) = (held.clone(), go.clone(), ahead.clone(), taken.clone());
        move |request: &str, after: bool| {
            if after {
                taken.fetch_or(
                    request.starts_with("PUT ") && request.contains("/shop-b/head.json"),
                    Ordering::SeqCst,
                );
                ahead.fetch_or(reads_manifest(request, "shop-c"), Ordering::SeqCst);
            } else if reads_head(request, "shop-b") {
                let mut read = heads.lock().unwrap();
                *read += 1;
                // The first one is of the look at it, the next one of the lease.
                if *read == 2 {
                    held.store(true, Ordering::SeqCst);
                    until(&go);
                }
            }
        }
    };
    let (_guard, writer) = deployment.serve_behind(hook).await;
    reached(&held).await;
    reached(&ahead).await;
    for name in ["shop-b", "shop-c"] {
        let delete = ["writer", "namespace", "delete", "--delete-data", name];
        success(&deployment.of(name), &delete);
    }
    let other = deployment
        .another(
            "other",
            "[writer.commit]",
            "[writer.serve]\nmaintenance=false\n[writer.commit]",
        )
        .await;
    post(
        &other,
        "shop-b",
        &json!({"upserts": [{"id": "n", "text": "new", "vector": vector(3, 1024)}]}),
    )
    .await;
    drop(other);
    let (_, created) = publication(&deployment.of("shop-b")).await;
    go.store(true, Ordering::SeqCst);
    reached(&taken).await;
    deployment.free("shop-b").await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let (_, now) = publication(&deployment.of("shop-b")).await;
    assert_eq!(now, created);
    assert_eq!(now.maintenance_completed_at, None);
    assert!(
        !storage_of(&deployment.config, "shop-c")
            .join("head.json")
            .exists()
    );
    let log = deployment.log();
    assert!(!log.contains("maintenance_failed"), "{log}");
    // The new one is due the next time.
    advance(HOUR);
    deployment.completed("shop-b", None).await;
    drop(writer);
}

/// A namespace whose lease another process holds is left to it, whether that is so when it is
/// looked at or when its turn comes, and is looked at again the next time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_of_an_idle_namespace_waits_for_no_lease_on_storage() {
    let deployment = Deployment::new();
    let writer = deployment.serve().await;
    deployment.forget(&writer, "shop-b").await;
    drop(writer);
    let before = publication(&deployment.of("shop-b")).await.1;
    advance(HOUR);
    let lease = held_lease(&deployment.of("shop-b")).await;
    // Reads of its head, and all the other requests to it.
    let seen: Arc<Mutex<(usize, Vec<String>)>> = Arc::default();
    let [stop, held, go]: [Arc<AtomicBool>; 3] = Default::default();
    let hook = {
        let (seen, stop, held, go) = (seen.clone(), stop.clone(), held.clone(), go.clone());
        move |request: &str, after: bool| {
            if after || !request.contains("/namespaces/shop-b/") {
                return;
            }
            if !reads_head(request, "shop-b") {
                seen.lock().unwrap().1.push(request.to_owned());
                return;
            }
            let read = {
                let mut seen = seen.lock().unwrap();
                seen.0 += 1;
                seen.0
            };
            if read == 2 && stop.load(Ordering::SeqCst) {
                held.store(true, Ordering::SeqCst);
                until(&go);
            }
        }
    };
    let (_guard, writer) = deployment.serve_behind(hook).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(std::mem::take(&mut *seen.lock().unwrap()), (1, Vec::new()));
    lease.release().await.unwrap();

    stop.store(true, Ordering::SeqCst);
    advance(HOUR);
    reached(&held).await;
    let lease = held_lease(&deployment.of("shop-b")).await;
    go.store(true, Ordering::SeqCst);
    let began = Instant::now();
    while !deployment.log().contains("event=committer_busy") {
        assert!(began.elapsed() < LIMIT, "{}", deployment.log());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let (heads, others) = std::mem::take(&mut *seen.lock().unwrap());
    assert_eq!(heads, 2);
    assert_eq!(others.len(), 1, "{others:?}");
    assert_eq!(deployment.log().matches("event=committer_busy").count(), 1);
    lease.release().await.unwrap();
    assert_eq!(publication(&deployment.of("shop-b")).await.1, before);

    advance(HOUR);
    deployment
        .completed("shop-b", before.maintenance_completed_at)
        .await;
    drop(writer);
}

/// Of two processes that both found a namespace due, one maintains it, and the other leaves the
/// identity and the history as that one published them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_of_an_idle_namespace_is_done_by_one_of_two_processes_on_storage() {
    let deployment = Deployment::new();
    let writer = deployment.serve().await;
    deployment.forget(&writer, "shop-b").await;
    drop(writer);
    let config = deployment.of("shop-b");
    let (head, before) = publication(&config).await;
    advance(HOUR);
    let heads = Arc::new(Mutex::new(0));
    let [held, go, taken]: [Arc<AtomicBool>; 3] = Default::default();
    let hook = {
        let (held, go, taken) = (held.clone(), go.clone(), taken.clone());
        move |request: &str, after: bool| {
            if after {
                taken.fetch_or(
                    request.starts_with("PUT ") && request.contains("/shop-b/head.json"),
                    Ordering::SeqCst,
                );
            } else if reads_head(request, "shop-b") {
                let mut read = heads.lock().unwrap();
                *read += 1;
                if *read == 2 {
                    held.store(true, Ordering::SeqCst);
                    until(&go);
                }
            }
        }
    };
    let (_guard, writer) = deployment.serve_behind(hook).await;
    reached(&held).await;
    // It is configured for another identity, which is not the one of this namespace.
    let other = deployment
        .another(
            "other",
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:other\"]",
        )
        .await;
    deployment
        .completed("shop-b", before.maintenance_completed_at)
        .await;
    let (after, maintained) = publication(&config).await;
    assert_eq!(
        (&after.identity, &after.policy),
        (&head.identity, &head.policy)
    );
    go.store(true, Ordering::SeqCst);
    reached(&taken).await;
    deployment.free("shop-b").await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(publication(&config).await.1, maintained);
    assert_eq!(deployment.log().matches("event=maintained").count(), 0);
    drop((writer, other));
}

/// A namespace of connector sources is maintained by the process that is configured with them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_leaves_an_idle_namespace_of_connector_sources_on_storage() {
    let (worker, commit, root) =
        incremental::fixture_host_at(8, true, "dense-fixture", setup_sized(Backend::Local, 8));
    let before = std::fs::read(storage_of(&commit, "dense-fixture").join("head.json")).unwrap();
    advance(3 * DAY);
    let address = free_address();
    let config = worker.with_file_name("api.toml");
    std::fs::copy(&commit, &config).unwrap();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace("dense-fixture", "shop-primary")
        .replace("coalescing_timer='10m'", "coalescing_timer='1s'");
    std::fs::write(&config, text).unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let looked = Arc::new(AtomicBool::new(false));
    let hook: BoundaryHook = {
        let looked = looked.clone();
        Arc::new(move |request, _, after| {
            let request = request.lines().next().unwrap_or_default();
            looked.fetch_or(
                after && reads_manifest(request, "dense-fixture"),
                Ordering::SeqCst,
            );
            false
        })
    };
    let (endpoint, _guard) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let writer = Writer::start(&proxied(&config, &endpoint), &root, address).await;
    reached(&looked).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    drop(writer);
    let after = std::fs::read(storage_of(&commit, "dense-fixture").join("head.json")).unwrap();
    assert!(before == after, "its head was written");
}

/// A write to another namespace waits behind the step of the idle one that it found, not behind
/// its run, and another idle one does not begin before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_of_idle_namespaces_lets_a_write_pass_after_one_step_on_storage() {
    let deployment = Deployment::new();
    let writer = deployment.serve().await;
    for name in ["shop-b", "shop-c"] {
        deployment.forget(&writer, name).await;
    }
    drop(writer);
    advance(HOUR);
    // The namespaces of the publications, in order: a head that names another manifest.
    let served: Arc<Mutex<Vec<(String, u64)>>> = Arc::default();
    let [held, go]: [Arc<AtomicBool>; 2] = Default::default();
    let hook: BoundaryHook = {
        let (served, held, go) = (served.clone(), held.clone(), go.clone());
        Arc::new(move |request, body, after| {
            let line = request.lines().next().unwrap_or_default();
            if !line.starts_with("PUT ") {
                return false;
            }
            if !after {
                let step = line.contains("/shop-b/") && line.contains("/data/");
                if step && !held.swap(true, Ordering::SeqCst) {
                    until(&go);
                }
            } else if line.contains("/head.json") {
                let head: Value = serde_json::from_slice(body).unwrap_or_default();
                let of = (
                    head["namespace"].as_str(),
                    head["content"]["sequence"].as_u64(),
                );
                if let (Some(name), Some(sequence)) = of {
                    let mut served = served.lock().unwrap();
                    let publication = (name.to_owned(), sequence);
                    if !served.contains(&publication) {
                        served.push(publication);
                    }
                }
            }
            false
        })
    };
    let (endpoint, _guard) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let writer = Writer::start(
        &proxied(&deployment.config, &endpoint),
        &deployment.root,
        deployment.address,
    )
    .await;
    reached(&held).await;
    let before = served.lock().unwrap().len();
    let body = json!({"upserts": [{"id": "w", "text": "w", "vector": vector(4, 1024)}]});
    let (answer, ()) = tokio::join!(writer.post(WRITE_KEY, "shop-d", &body), async {
        let data = storage_of(&deployment.config, "shop-d").join("dataset.lance/data");
        let began = Instant::now();
        while std::fs::read_dir(&data).is_ok_and(|mut files| files.next().is_none())
            || !data.exists()
        {
            assert!(began.elapsed() < LIMIT, "the rows are not written");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Answered after the request before it is handed to the committer.
        assert_eq!(writer.post(WRITE_KEY, "shop-d", &json!({})).await.0, 400);
        go.store(true, Ordering::SeqCst);
    });
    assert_eq!(answer.0, 200, "{}", answer.1);
    let names: Vec<String> = served.lock().unwrap()[before..]
        .iter()
        .map(|(name, _)| name.clone())
        .collect();
    let write = names.iter().position(|name| name == "shop-d");
    assert_eq!(write, Some(1), "{names:?}");
    assert_eq!(names[0], "shop-b");
    for name in ["shop-b", "shop-c"] {
        let before = publication(&deployment.of(name)).await.1;
        if before
            .maintenance_completed_at
            .is_some_and(|at| (fyrr_core::clock::now() - at).to_std().unwrap() < VERSION_GRACE)
        {
            continue;
        }
        deployment
            .completed(name, before.maintenance_completed_at)
            .await;
    }
    drop(writer);
}
