//! `writer serve` runs one task per namespace (#892): the writes of the API to different
//! namespaces are published one at a time, oldest accepted first, and a stop settles every task.
use super::boundary::{BoundaryHook, ProxyGuard, RequestGate, proxied, proxy_at_boundary};
use super::write_service::{WRITE_KEY, Writer, configure, vector};
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn row(id: &str) -> Value {
    json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]})
}

/// The configuration of the namespace `name`, beside `config`.
fn of(config: &Path, name: &str) -> PathBuf {
    let path = config.with_file_name(format!("{name}.toml"));
    let text = std::fs::read_to_string(config).unwrap();
    std::fs::write(&path, text.replace("dense-fixture", name)).unwrap();
    path
}

/// A service whose next publication to `shop-x`, once `armed`, waits at the write of its manifest
/// until the gate lets it; `order` has the namespaces in the order their heads are first written after `armed`.
struct Held {
    config: PathBuf,
    root: FixtureRoot,
    armed: Arc<AtomicBool>,
    order: Arc<Mutex<Vec<String>>>,
    gate: RequestGate,
    writer: Writer,
    _proxy: ProxyGuard,
}

async fn held() -> Held {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let armed = Arc::new(AtomicBool::new(false));
    let order: Arc<Mutex<Vec<String>>> = Arc::default();
    let (gate, hold) = RequestGate::new({
        let armed = armed.clone();
        move |request, _, after| {
            !after
                && armed.load(Ordering::SeqCst)
                && request.starts_with("PUT ")
                && request.contains("/namespaces/shop-x/publications/")
        }
    });
    let hook: BoundaryHook = {
        let (armed, order) = (armed.clone(), order.clone());
        Arc::new(move |request, body, after| {
            let line = request.lines().next().unwrap_or_default();
            if after && armed.load(Ordering::SeqCst) && line.starts_with("PUT ") {
                let name = line
                    .split("/namespaces/")
                    .nth(1)
                    .and_then(|rest| rest.split_once("/head.json"))
                    .map(|(name, _)| name.to_owned());
                let mut order = order.lock().unwrap();
                if let Some(name) = name.filter(|name| !order.contains(name)) {
                    order.push(name);
                }
            }
            hold(request, body, after)
        })
    };
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    for name in ["shop-x", "shop-c", "shop-a", "shop-b"] {
        let (status, answer) = writer.post(WRITE_KEY, name, &row("first")).await;
        assert_eq!(status, 200, "{answer}");
    }
    armed.store(true, Ordering::SeqCst);
    Held {
        config,
        root,
        armed,
        order,
        gate,
        writer,
        _proxy: guard,
    }
}

/// While a publication of one namespace is under way, writes to three others are accepted one
/// after the other: they are published in that order, one at a time, as main's one queue served
/// the oldest write first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn serve_tasks_publish_in_the_order_the_writes_were_accepted_on_storage() {
    let held = held().await;
    let writer = &held.writer;
    let gate = &held.gate;
    let later = async {
        tokio::task::block_in_place(|| gate.entered());
        let names = ["shop-c", "shop-a", "shop-b"].into_iter().enumerate();
        let posts = futures::future::join_all(names.map(async |(n, name)| {
            // Each is handed to the committer before the next comes.
            tokio::time::sleep(Duration::from_millis(600 * n as u64)).await;
            writer.post(WRITE_KEY, name, &row("later")).await
        }));
        let release = async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            gate.release();
        };
        tokio::join!(posts, release).0
    };
    let body = row("held");
    let (first, rest) = tokio::join!(writer.post(WRITE_KEY, "shop-x", &body), later);
    assert_eq!(first.0, 200, "{}", first.1);
    for (status, answer) in rest {
        assert_eq!(status, 200, "{answer}");
    }
    held.armed.store(false, Ordering::SeqCst);
    let order = held.order.lock().unwrap().clone();
    assert_eq!(order, ["shop-x", "shop-c", "shop-a", "shop-b"]);
    drop(held);
}

/// A stop while one namespace's publication is blocked in storage and another's write waits for
/// its turn: the blocked publication ends whole, the waiting write is answered without being
/// published, the service exits, and every lease is free at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn serve_tasks_a_stop_settles_every_namespace_on_storage() {
    let mut held = held().await;
    let waiting = async {
        tokio::task::block_in_place(|| held.gate.entered());
        let stop = async {
            tokio::time::sleep(Duration::from_millis(800)).await;
            Command::new("kill")
                .args(["-TERM", &held.writer.child.id().to_string()])
                .status()
                .unwrap();
            tokio::time::sleep(Duration::from_secs(1)).await;
            held.gate.release();
        };
        let body = row("waiting");
        let waits = held.writer.post(WRITE_KEY, "shop-a", &body);
        tokio::join!(waits, stop).0
    };
    let body = row("blocked");
    let blocked = held.writer.post(WRITE_KEY, "shop-x", &body);
    let (blocked, waiting) = tokio::join!(blocked, waiting);
    assert!(
        blocked.0 == 200 || blocked.1 == json!({"error": "outcome_unknown"}),
        "{blocked:?}"
    );
    assert_eq!(waiting, (503, json!({"error": "unavailable"})));
    let stopping = Instant::now();
    while held.writer.child.try_wait().unwrap().is_none() {
        assert!(stopping.elapsed() < Duration::from_secs(20), "it stops");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for name in ["shop-x", "shop-a"] {
        let loaded = fyrr_core::config::load(&of(&held.config, name)).unwrap();
        let lease = fyrr_writer::lease::LeaseGuard::acquire(&loaded.config).await;
        let lease = lease.unwrap_or_else(|error| panic!("{name}: {error:?}"));
        lease.release().await.unwrap();
    }
    let root = held.root.to_path_buf();
    drop(held);
    std::fs::remove_dir_all(root).unwrap();
}
