//! `writer serve` maintains the namespaces of its deployment that nobody writes to.
use super::super::boundary::{BoundaryHook, ProxyGuard, proxy_at_boundary};
use super::super::write_service::{WRITE_KEY, Writer, configure, held_lease, vector};
use super::turns::{LIMIT, history, reached, storage_of, until};
use super::*;
use fyrr_core::limits::VERSION_GRACE;
/// How long an idle namespace that is passed over keeps its place.
const TURN: Duration = Duration::from_millis(10_500);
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
        // The namespace of connector sources that this file configures.
        let text = std::fs::read_to_string(&config).unwrap();
        let sources = config.with_file_name("sources.toml");
        std::fs::write(&sources, text.replace_exactly("dense-fixture", "shop-b", 1)).unwrap();
        configure(&config, &address, "open = true");
        let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
            "coalescing_timer='10m'",
            "# fyrr-test-lease-ttl = 5s\ncoalescing_timer='1s'",
            1,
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
        std::fs::write(&path, text.replace_exactly("dense-fixture", name, 1)).unwrap();
        path
    }

    async fn serve(&self) -> Writer {
        Writer::start(&self.config, &self.root, self.address).await
    }

    /// Its writer, with each request to storage and its body shown to `hook`.
    async fn serve_behind(
        &self,
        hook: impl Fn(&str, &[u8], bool) + Send + Sync + 'static,
    ) -> (ProxyGuard, Writer) {
        self.serve_as(&self.config, hook).await
    }

    /// [`Self::serve_behind`] with the configuration `config`.
    async fn serve_as(
        &self,
        config: &Path,
        hook: impl Fn(&str, &[u8], bool) + Send + Sync + 'static,
    ) -> (ProxyGuard, Writer) {
        let hook: BoundaryHook = Arc::new(move |request, body, after| {
            hook(request.lines().next().unwrap_or_default(), body, after);
            false
        });
        let (endpoint, guard) = proxy_at_boundary(
            std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
            Arc::new(AtomicBool::new(false)),
            hook,
        );
        let proxied = proxied(config, &endpoint);
        let writer = Writer::start(&proxied, &self.root, self.address).await;
        (guard, writer)
    }

    /// Its configuration with a lease of the usual length, which outlasts a test's, and `extra`
    /// replacing `from`.
    fn long_lease(&self, from: &str, extra: &str) -> PathBuf {
        let path = self.config.with_file_name("long-lease.toml");
        let text = std::fs::read_to_string(&self.config).unwrap();
        let text = text.replace_exactly("# fyrr-test-lease-ttl = 5s\n", "", 1);
        std::fs::write(&path, text.replace_exactly(from, extra, 1)).unwrap();
        path
    }

    /// Another process of this deployment, with `from` as `to` in its configuration.
    async fn another(&self, name: &str, from: &str, to: &str) -> Writer {
        let own = free_address();
        let text = std::fs::read_to_string(&self.config).unwrap();
        let text = text
            .replace_exactly(&self.address.to_string(), &own.to_string(), 1)
            .replace_exactly(from, to, 1);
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
        let at = wait_until_async(
            &format!("{name} is maintained"),
            LIMIT,
            Duration::from_millis(50),
            async || {
                let at = publication(&config).await.1.maintenance_completed_at;
                if at > before {
                    Ok(at.unwrap())
                } else {
                    Err(self.log())
                }
            },
        )
        .await;
        self.free(name).await;
        at
    }

    /// Nobody holds the lease of the namespace.
    async fn free(&self, name: &str) {
        let config = self.of(name);
        wait_until_async(
            &format!("nobody holds the lease of {name}"),
            LIMIT,
            Duration::from_millis(50),
            async || {
                let lease = publication(&config).await.0.lease;
                match lease.filter(|l| l.expires_at > fyrr_core::clock::now()) {
                    Some(_) => Err(self.log()),
                    None => Ok(()),
                }
            },
        )
        .await
    }

    /// Waits until the service has logged `text`.
    async fn logged(&self, text: &str) {
        wait_until_async(
            &format!("the service logs {text}"),
            LIMIT,
            Duration::from_millis(20),
            async || {
                let log = self.log();
                if log.contains(text) { Ok(()) } else { Err(log) }
            },
        )
        .await
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.root.join("service.stderr")).unwrap_or_default()
    }

    async fn ticks(&self, count: usize) {
        ticks(&self.root.join("service.stderr"), count).await;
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

/// Waits for `count` more rounds of the committer, after each of which a run that waits would
/// have its turn.
async fn ticks(log: &Path, count: usize) {
    let idle = || {
        let log = std::fs::read_to_string(log).unwrap_or_default();
        ["idle", "published", "committer_busy"]
            .iter()
            .map(|event| {
                log.matches(&format!("writer_service event={event}\n"))
                    .count()
            })
            .sum::<usize>()
    };
    let before = idle();
    wait_until_async(
        &format!("the timer ticks {count} times"),
        LIMIT,
        Duration::from_millis(50),
        async || {
            let ticks = idle() - before;
            (ticks >= count).then_some(()).ok_or(ticks)
        },
    )
    .await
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

    // A restart finds the same idle namespace at and beyond the public limit.
    let directory = storage_of(&config, "shop-b").parent().unwrap().to_owned();
    success(&deployment.of("shop"), &["writer", "namespace", "create"]);
    for i in 0..9997 {
        std::fs::create_dir(directory.join(format!("shop-a{i}"))).unwrap();
    }
    let list = ["writer", "namespace", "list"];
    let names = command(&config, &list);
    assert_eq!(names["namespaces"].as_array().unwrap().len(), 10_000);
    sweep_at_limit(&deployment, &directory, "shop-b", 1).await;

    std::fs::create_dir(directory.join("shop-a9997")).unwrap();
    let refused = host_command(&config).args(list).output().unwrap();
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("too_many_namespaces"));
    // Directory order is filesystem-specific. Make the actual last entry
    // due, even when it happens to be the normally configured namespace.
    let last = std::fs::read_dir(&directory)
        .unwrap()
        .last()
        .unwrap()
        .unwrap()
        .file_name();
    let last = last.to_str().unwrap();
    if last != "shop-b" {
        let seed = deployment
            .another(
                "seed",
                "[writer.commit]",
                "[writer.serve]\nmaintenance=false\n[writer.commit]",
            )
            .await;
        post(
            &seed,
            last,
            &json!({"upserts": [{"id":"last", "text":"last", "vector": vector(3, 1024)}]}),
        )
        .await;
        drop(seed);
    }
    sweep_at_limit(&deployment, &directory, last, 2).await;
}

/// Count the deployment LISTs and the one GET of each lightweight entry.
/// A real namespace at the end must complete before the service stops.
async fn sweep_at_limit(deployment: &Deployment, directory: &Path, last: &str, listings: usize) {
    let primary = if last == "dense-fixture" {
        "shop"
    } else {
        "dense-fixture"
    };
    let config = deployment.of(primary);
    let mut due = Vec::new();
    for name in BTreeSet::from(["shop-b", last]) {
        let before = publication(&deployment.of(name))
            .await
            .1
            .maintenance_completed_at;
        due.push((name, before));
    }
    let log = deployment.root.join(format!("sweep-{listings}.jsonl"));
    let diagnostics = [("FYRR_OBJECT_STORE_DIAGNOSTICS", log.to_str().unwrap())];
    advance(DAY);
    let writer =
        Writer::start_with(&config, &deployment.root, deployment.address, &diagnostics).await;
    for (name, before) in due {
        deployment.completed(name, before).await;
    }
    drop(writer);
    assert!(!deployment.log().contains("sweep_"), "{}", deployment.log());

    let key = |path: &Path| {
        let path = object_store::path::Path::from_absolute_path(path).unwrap();
        fyrr_core::limits::digest(path.as_ref().as_bytes())[7..].to_owned()
    };
    let prefix = key(directory);
    let mut heads = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if ![primary, last, "shop-b"]
            .iter()
            .any(|name| path.ends_with(name))
        {
            heads.insert(key(&path.join("head.json")), 0);
        }
    }
    let mut lists = 0;
    for line in std::fs::read_to_string(log).unwrap().lines() {
        let request: Value = serde_json::from_str(line).unwrap();
        if request["method"] == "LIST_DELIMITER" && request["key_sha256"] == prefix {
            lists += 1;
        }
        if let Some(count) = heads.get_mut(request["key_sha256"].as_str().unwrap()) {
            assert_eq!(request["method"], "GET", "idle head must only be read");
            *count += 1;
        }
    }
    assert_eq!(lists, listings);
    assert!(heads.len() >= 9997);
    for (key, count) in heads {
        assert_eq!(count, 1, "GETs of head {key}");
    }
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
        move |request: &str, _: &[u8], after: bool| {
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
    deployment.ticks(2).await;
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
        move |request: &str, _: &[u8], after: bool| {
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
    wait_until_async(
        "the head is looked at",
        LIMIT,
        Duration::from_millis(20),
        async || {
            (seen.lock().unwrap().0 > 0)
                .then_some(())
                .ok_or("not looked at")
        },
    )
    .await;
    deployment.ticks(2).await;
    assert_eq!(std::mem::take(&mut *seen.lock().unwrap()), (1, Vec::new()));
    lease.release().await.unwrap();

    stop.store(true, Ordering::SeqCst);
    advance(HOUR);
    reached(&held).await;
    let lease = held_lease(&deployment.of("shop-b")).await;
    go.store(true, Ordering::SeqCst);
    deployment.logged("event=committer_busy").await;
    deployment.ticks(2).await;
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
        move |request: &str, _: &[u8], after: bool| {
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
    deployment.ticks(2).await;
    assert_eq!(publication(&config).await.1, maintained);
    assert_eq!(deployment.log().matches("event=maintained").count(), 0);
    drop((writer, other));
}

/// A namespace of connector sources is maintained by the process that is configured with them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_leaves_an_idle_namespace_of_connector_sources_on_storage() {
    let (worker, commit, root) = incremental_source::fixture_host_at(
        8,
        true,
        "dense-fixture",
        setup_sized(Backend::Local, 8),
    );
    let before = std::fs::read(storage_of(&commit, "dense-fixture").join("head.json")).unwrap();
    advance(3 * DAY);
    let address = free_address();
    let config = worker.with_file_name("api.toml");
    std::fs::copy(&commit, &config).unwrap();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("dense-fixture", "shop-primary", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1);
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
    ticks(&root.join("service.stderr"), 2).await;
    drop(writer);
    let after = std::fs::read(storage_of(&commit, "dense-fixture").join("head.json")).unwrap();
    assert!(before == after, "its head was written");
}

/// A write to another namespace waits for none of the step of the idle one that it found (#892:
/// one task per namespace), and another idle one does not begin before that step is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_of_idle_namespaces_does_not_hold_a_write_on_storage() {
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
        let fail_listing = AtomicBool::new(true);
        let (served, held, go) = (served.clone(), held.clone(), go.clone());
        Arc::new(move |request, body, after| {
            let line = request.lines().next().unwrap_or_default();
            if !after && line.starts_with("LISTDIR ") && line.contains("/namespaces ") {
                return fail_listing.swap(false, Ordering::SeqCst);
            }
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
    // A transient listing failure costs one pass. Retry on the next timer
    // in the same process, then hold the first maintenance step.
    deployment
        .logged("event=sweep_failed code=storage_unavailable")
        .await;
    advance(HOUR);
    reached(&held).await;
    let before = served.lock().unwrap().len();
    let body = json!({"upserts": [{"id": "w", "text": "w", "vector": vector(4, 1024)}]});
    // Published while the step is held.
    let answer = tokio::time::timeout(LIMIT, writer.post(WRITE_KEY, "shop-d", &body)).await;
    let answer = answer.expect("the write waits for the step");
    assert_eq!(answer.0, 200, "{}", answer.1);
    go.store(true, Ordering::SeqCst);
    deployment.free("shop-b").await;
    let names: Vec<String> = served.lock().unwrap()[before..]
        .iter()
        .map(|(name, _)| name.clone())
        .collect();
    assert_eq!(
        names.first().map(String::as_str),
        Some("shop-d"),
        "{names:?}"
    );
    let step = names.iter().position(|name| name == "shop-b");
    let other = names.iter().position(|name| name == "shop-c");
    assert!(
        step.is_some() && other.is_none_or(|other| Some(other) > step),
        "{names:?}"
    );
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

/// A run is of one incarnation of its namespace. One begun by a write ends when the namespace is
/// replaced by one of connector sources: their identity and policy stay as that one published them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_of_a_namespace_replaced_by_one_of_connector_sources_ends_on_storage() {
    let deployment = Deployment::new();
    // `armed` once the write gave the lease back: the next read of the head is of the turn.
    let [armed, held, go]: [Arc<AtomicBool>; 3] = Default::default();
    // Writes of the head after the replacement: the lease taken, and given back.
    let taken = Arc::new(Mutex::new(0));
    let hook = {
        let (armed, held, go, taken) = (armed.clone(), held.clone(), go.clone(), taken.clone());
        move |request: &str, body: &[u8], after: bool| {
            let replaced = go.load(Ordering::SeqCst);
            let put = request.starts_with("PUT ") && request.contains("/shop-b/head.json");
            if after && put {
                *taken.lock().unwrap() += usize::from(replaced);
                let head: Value = serde_json::from_slice(body).unwrap_or_default();
                let free = head["lease"]["expires_at"].as_str();
                if !head["content"].is_null() && free.is_some_and(|at| at.starts_with("1970")) {
                    armed.store(true, Ordering::SeqCst);
                }
            } else if !after
                && reads_head(request, "shop-b")
                && armed.load(Ordering::SeqCst)
                && !held.swap(true, Ordering::SeqCst)
            {
                until(&go);
            }
        }
    };
    let (_guard, writer) = deployment.serve_behind(hook).await;
    // Never maintained: its run waits for the pause after the write.
    let body = json!({"upserts": [{"id": "a", "text": "a", "vector": vector(1, 1024)}]});
    post(&writer, "shop-b", &body).await;
    reached(&held).await;
    let delete = ["writer", "namespace", "delete", "--delete-data", "shop-b"];
    success(&deployment.of("shop-b"), &delete);
    let sources = deployment.config.with_file_name("sources.toml");
    success(&sources, &["writer", "namespace", "create"]);
    let path = storage_of(&deployment.config, "shop-b");
    let objects = |prefix: &str| std::fs::read_dir(path.join(prefix)).unwrap().count();
    let created: Value =
        serde_json::from_slice(&std::fs::read(path.join("head.json")).unwrap()).unwrap();
    let generations = (objects("policy"), objects("identity"));
    go.store(true, Ordering::SeqCst);
    wait_until_async(
        "two leases are taken",
        LIMIT,
        Duration::from_millis(20),
        async || {
            let count = *taken.lock().unwrap();
            (count >= 2)
                .then_some(())
                .ok_or_else(|| (count, deployment.log()))
        },
    )
    .await;
    deployment.ticks(2).await;
    let now: Value =
        serde_json::from_slice(&std::fs::read(path.join("head.json")).unwrap()).unwrap();
    for pointer in ["policy", "identity", "incarnation", "content"] {
        assert_eq!(now[pointer], created[pointer], "{pointer}");
    }
    assert_eq!((objects("policy"), objects("identity")), generations);
    drop(writer);
}

/// An idle namespace that gets no turn for a while, here while schema changes wait for a lease
/// that another process holds, gives its place up, so that the look at the deployment goes on:
/// it reads at most two namespaces ahead of the one in the place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_of_an_idle_namespace_gives_its_place_up_on_storage() {
    let deployment = Deployment::new();
    let writer = deployment.serve().await;
    for name in ["shop-b", "shop-c", "shop-d", "shop-e"] {
        deployment.forget(&writer, name).await;
    }
    drop(writer);
    let mut before = Vec::new();
    for name in ["shop-b", "shop-c", "shop-d", "shop-e"] {
        let at = publication(&deployment.of(name))
            .await
            .1
            .maintenance_completed_at;
        before.push((name, at));
    }
    advance(HOUR);
    let [found, go, looked]: [Arc<AtomicBool>; 3] = Default::default();
    let hook = {
        let (found, go, looked) = (found.clone(), go.clone(), looked.clone());
        move |request: &str, _: &[u8], after: bool| {
            looked.fetch_or(after && reads_manifest(request, "shop-e"), Ordering::SeqCst);
            // Capture the unleased head before acquiring the competing lease.
            // A sweep skips a namespace whose head already shows a live lease.
            if after && reads_head(request, "shop-b") && !found.swap(true, Ordering::SeqCst) {
                until(&go);
            } else if !after && reads_head(request, "shop-b") && go.load(Ordering::SeqCst) {
                // Hold the schema retry so the waiter spans a full turn.
                until(&looked);
            }
        }
    };
    let (_guard, writer) = deployment.serve_behind(hook).await;
    reached(&found).await;
    let long = deployment.long_lease("dense-fixture", "shop-b");
    let lease = held_lease(&long).await;
    // Only a schema change in shop-b can cause shop-b to yield its place.
    let body = json!({"settings": {"attributes": {"n": "int"}}});
    let watch = async {
        deployment.logged("writer_busy holder=").await;
        let began = std::time::Instant::now();
        go.store(true, Ordering::SeqCst);
        // shop-b has the place, shop-c waits to be taken and shop-d to be handed over.
        // Reading shop-e requires the sweep to have moved past shop-b.
        wait_until_async(
            "the look goes on",
            Duration::from_secs(40),
            Duration::from_millis(20),
            async || looked.load(Ordering::SeqCst).then_some(()).ok_or("stopped"),
        )
        .await;
        assert!(began.elapsed() >= Duration::from_secs(10));
        assert_eq!(
            publication(&long).await.1.maintenance_completed_at,
            before[0].1
        );
    };
    let ((status, answer), ()) = tokio::join!(writer.post(WRITE_KEY, "shop-b", &body), watch);
    assert_eq!(status, 503, "{answer}");
    lease.release().await.unwrap();
    // Between two turns: a turn under way would lose its lease to the moved clock halfway.
    let parked = crate::common::park("maintenance");
    parked.reached().await;
    advance(HOUR);
    drop(parked);
    for (name, at) in before {
        deployment.completed(name, at).await;
    }
    drop(writer);
}

/// The turns of other runs do not count against an idle run: one whose turn ended, behind which
/// another run takes long turns while nothing else waits, keeps its place to the end of its run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_of_an_idle_namespace_keeps_its_place_behind_long_turns_on_storage() {
    let deployment = Deployment::new();
    let writer = deployment.serve().await;
    for name in ["shop-b", "shop-c"] {
        deployment.forget(&writer, name).await;
    }
    drop(writer);
    let completed = async |name: &str| {
        let config = deployment.of(name);
        publication(&config).await.1.maintenance_completed_at
    };
    let (before_b, before_c) = (completed("shop-b").await, completed("shop-c").await);
    advance(HOUR);
    // The first step of shop-b, and the turn of shop-d after it, each take longer than a turn.
    let [slow_b, b_done, d_done]: [Arc<AtomicBool>; 3] = Default::default();
    let hook = {
        let (slow_b, b_done, d_done) = (slow_b.clone(), b_done.clone(), d_done.clone());
        let slow_d = AtomicBool::new(false);
        move |request: &str, _: &[u8], after: bool| {
            if after {
                return;
            }
            let put = request.starts_with("PUT ");
            let data = put && request.contains("/data/");
            if data && request.contains("/shop-b/") && !slow_b.swap(true, Ordering::SeqCst) {
                std::thread::sleep(TURN);
                b_done.store(true, Ordering::SeqCst);
            }
            if put
                && request.contains("/shop-d/")
                && b_done.load(Ordering::SeqCst)
                && !slow_d.swap(true, Ordering::SeqCst)
            {
                std::thread::sleep(TURN);
                d_done.store(true, Ordering::SeqCst);
            }
        }
    };
    // One maintenance slot puts shop-d behind shop-b while publication remains independent.
    // No tick of the timer comes between the turns.
    let long = deployment.long_lease(
        "threads=2\n[writer.commit]\ncoalescing_timer='1s'",
        "threads=1\n[writer.commit]\ncoalescing_timer='10m'",
    );
    let (_guard, writer) = deployment.serve_as(&long, hook).await;
    reached(&slow_b).await;
    let body = json!({"upserts": [{"id": "w", "text": "w", "vector": vector(4, 1024)}]});
    post(&writer, "shop-d", &body).await;
    assert!(!b_done.load(Ordering::SeqCst));
    reached(&d_done).await;
    deployment.completed("shop-b", before_b).await;
    deployment.completed("shop-c", before_c).await;
    drop(writer);
}

/// Once an idle run is passed over, the turns of other runs still do not count: here a schema
/// change passes it over, and then a late run that a write began takes a turn longer than `TURN`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_of_an_idle_namespace_passed_over_keeps_its_place_behind_long_turns_on_storage()
{
    let deployment = Deployment::new();
    let writer = deployment.serve().await;
    for name in ["shop-b", "shop-c"] {
        deployment.forget(&writer, name).await;
    }
    drop(writer);
    // Never maintained, so late an hour after: its run takes a turn after each round of writes.
    let other = deployment
        .another(
            "other",
            "[writer.commit]",
            "[writer.serve]\nmaintenance=false\n[writer.commit]",
        )
        .await;
    let body = json!({"upserts": [{"id": "e", "text": "e", "vector": vector(5, 1024)}]});
    post(&other, "shop-e", &body).await;
    drop(other);
    let completed = async |name: &str| {
        let config = deployment.of(name);
        publication(&config).await.1.maintenance_completed_at
    };
    let (before_b, before_c) = (completed("shop-b").await, completed("shop-c").await);
    advance(HOUR);
    // `armed` once the write to shop-e gave its lease back: the next request of shop-e but its
    // head is of the turn, and takes longer than a turn.
    let [go, armed, slow, done]: [Arc<AtomicBool>; 4] = Default::default();
    let hook = {
        let (go, armed, slow, done) = (go.clone(), armed.clone(), slow.clone(), done.clone());
        move |request: &str, body: &[u8], after: bool| {
            if !after && reads_head(request, "shop-b") {
                until(&go);
            }
            let put = request.starts_with("PUT ") && request.contains("/shop-e/");
            let head = request.contains("/head.json");
            if after && put && head {
                let head: Value = serde_json::from_slice(body).unwrap_or_default();
                let free = head["lease"]["expires_at"].as_str();
                let published = head["content"]["sequence"].as_u64() > Some(1);
                if published && free.is_some_and(|at| at.starts_with("1970")) {
                    armed.store(true, Ordering::SeqCst);
                }
            } else if !after
                && put
                && !head
                && armed.load(Ordering::SeqCst)
                && !slow.swap(true, Ordering::SeqCst)
            {
                std::thread::sleep(TURN);
                done.store(true, Ordering::SeqCst);
            }
        }
    };
    let long = deployment.long_lease("coalescing_timer='1s'", "coalescing_timer='1s'");
    let lease = held_lease(&long).await;
    let (_guard, writer) = deployment.serve_behind(hook).await;
    // A schema change waits 5 s for the lease the test holds: shop-b, found meanwhile, is passed
    // over; the write to shop-e then begins the late run, whose turn comes first.
    let change = async {
        let body = json!({"settings": {"attributes": {"n0": "int"}}});
        writer.post(WRITE_KEY, "dense-fixture", &body).await.0
    };
    let rest = async {
        deployment.logged("writer_busy holder=").await;
        go.store(true, Ordering::SeqCst);
        let body = json!({"upserts": [{"id": "w", "text": "w", "vector": vector(6, 1024)}]});
        post(&writer, "shop-e", &body).await;
    };
    let (status, ()) = tokio::join!(change, rest);
    assert_eq!(status, 503);
    lease.release().await.unwrap();
    reached(&done).await;
    deployment.completed("shop-b", before_b).await;
    deployment.completed("shop-c", before_c).await;
    drop(writer);
}

/// A stop during a turn of maintenance, here of an idle namespace, ends the turn at its next step
/// boundary: the service exits, and the namespace's lease is free at once, before its expiry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_a_stop_during_a_turn_frees_the_lease_on_storage() {
    let deployment = Deployment::new();
    let writer = deployment.serve().await;
    deployment.forget(&writer, "shop-b").await;
    drop(writer);
    advance(HOUR);
    let [held, go]: [Arc<AtomicBool>; 2] = Default::default();
    let hook = {
        let (held, go) = (held.clone(), go.clone());
        move |request: &str, _: &[u8], after: bool| {
            let step = request.starts_with("PUT ")
                && request.contains("/shop-b/")
                && request.contains("/data/");
            if !after && step && !held.swap(true, Ordering::SeqCst) {
                until(&go);
            }
        }
    };
    let (_guard, mut writer) = deployment.serve_behind(hook).await;
    reached(&held).await;
    let pid = writer.child.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    go.store(true, Ordering::SeqCst);
    let stopping = Instant::now();
    while writer.child.try_wait().unwrap().is_none() {
        assert!(stopping.elapsed() < LIMIT, "{}", deployment.log());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let loaded = fyrr_core::config::load(&deployment.of("shop-b")).unwrap();
    let lease = fyrr_writer::lease::LeaseGuard::acquire(&loaded.config).await;
    lease
        .expect("the turn gave the lease back")
        .release()
        .await
        .unwrap();
    drop(writer);
}
