//! The storage boundary of a host: a proxy in front of S3 or the local store's
//! observer, with the hooks that hold, fail or rewrite one request.
use super::*;
use base64::Engine;
use fyrr_storage::test_store::boundary::{Event, Reply};
use std::io::Read;
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};
use std::time::Duration;

// Count head requests observed by the proxy.
#[derive(Default)]
pub(super) struct HeadReads {
    started: AtomicUsize,
}

impl HeadReads {
    pub(super) fn started(&self) -> usize {
        self.started.load(Ordering::SeqCst)
    }

    fn start(&self) {
        self.started.fetch_add(1, Ordering::SeqCst);
    }
}

// A test-only HTTP fault boundary. Requests still reach the owned real S3
// fixture; selected cursor, head or admitted retrieval reads can be faulted.
pub(super) fn proxy(
    target: String,
    reject_cursor: Arc<AtomicBool>,
    revoke_on_head: Arc<AtomicUsize>,
    revoke_config: PathBuf,
    stop: Arc<AtomicBool>,
    retrieval_fault: Option<(Arc<HeadReads>, Arc<Mutex<usize>>)>,
    heads: Option<Arc<HeadReads>>,
) -> (String, ProxyGuard) {
    proxy_with_hook(
        target,
        reject_cursor,
        revoke_on_head,
        revoke_config,
        stop,
        retrieval_fault,
        heads,
        None,
        None,
    )
}

// A request hook runs before dispatch and after the real RustFS response. It
// may pause the boundary or replace a response with a nonretryable failure.
// After a GET, bytes contain the real HTTP response for read-cost measurements;
// write hooks retain the request body on both sides of their mutation boundary.
pub(super) struct ProxyGuard {
    pub(super) wake: Option<Wake>,
    pub(super) stop: Arc<AtomicBool>,
    pub(super) resume: Arc<AtomicBool>,
    pub(super) thread: Option<std::thread::JoinHandle<()>>,
}

pub(super) enum Wake {
    Tcp(std::net::SocketAddr),
    Local(PathBuf),
}

impl Drop for ProxyGuard {
    fn drop(&mut self) {
        self.resume.store(true, Ordering::SeqCst);
        self.stop.store(true, Ordering::SeqCst);
        match &self.wake {
            Some(Wake::Tcp(address)) => {
                let _ = TcpStream::connect_timeout(address, Duration::from_secs(5));
            }
            Some(Wake::Local(path)) => {
                let _ = std::os::unix::net::UnixStream::connect(path);
            }
            None => {}
        }
        let panic = self.thread.take().and_then(|thread| thread.join().err());
        if let Some(Wake::Local(path)) = &self.wake {
            let _ = std::fs::remove_file(path);
            let _ = std::fs::remove_dir(path.parent().unwrap());
        }
        if let Some(panic) = panic
            && !std::thread::panicking()
        {
            std::panic::resume_unwind(panic);
        }
    }
}

pub(super) type BoundaryHook = Arc<dyn Fn(&str, &[u8], bool) -> bool + Send + Sync>;

struct GateEntered {
    body: Mutex<Option<Vec<u8>>>,
    sync: std::sync::Condvar,
    async_wait: tokio::sync::Notify,
}

/// One acknowledged request, with a watchdog on both sides of the boundary.
/// Drop this guard before the proxy so a failed assertion releases its worker.
pub(super) struct RequestGate {
    entered: Arc<GateEntered>,
    release: std::sync::mpsc::SyncSender<()>,
}

impl RequestGate {
    pub(super) fn new(
        matches: impl Fn(&str, &[u8], bool) -> bool + Send + Sync + 'static,
    ) -> (Self, BoundaryHook) {
        Self::with_response(matches, false)
    }

    pub(super) fn rejecting(
        matches: impl Fn(&str, &[u8], bool) -> bool + Send + Sync + 'static,
    ) -> (Self, BoundaryHook) {
        Self::with_response(matches, true)
    }

    fn with_response(
        matches: impl Fn(&str, &[u8], bool) -> bool + Send + Sync + 'static,
        reject: bool,
    ) -> (Self, BoundaryHook) {
        let entered = Arc::new(GateEntered {
            body: Mutex::new(None),
            sync: std::sync::Condvar::new(),
            async_wait: tokio::sync::Notify::new(),
        });
        let entered_hook = entered.clone();
        let (release, release_rx) = std::sync::mpsc::sync_channel(1);
        let release_rx = Mutex::new(release_rx);
        let fired = AtomicBool::new(false);
        let hook = Arc::new(move |request: &str, body: &[u8], after: bool| {
            if matches(request, body, after) && !fired.swap(true, Ordering::SeqCst) {
                {
                    let mut slot = entered_hook.body.lock().unwrap();
                    *slot = Some(body.to_vec());
                    entered_hook.sync.notify_one();
                    entered_hook.async_wait.notify_one();
                }
                release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(120))
                    .expect("request gate release watchdog");
                return reject;
            }
            false
        });
        (Self { entered, release }, hook)
    }

    pub(super) fn entered(&self) -> Vec<u8> {
        let deadline = std::time::Instant::now() + Duration::from_secs(120);
        let mut slot = self.entered.body.lock().unwrap();
        loop {
            if let Some(body) = slot.take() {
                return body;
            }
            let remaining = deadline
                .checked_duration_since(std::time::Instant::now())
                .expect("request gate entry watchdog");
            let (guard, timeout) = self.entered.sync.wait_timeout(slot, remaining).unwrap();
            slot = guard;
            if timeout.timed_out() && slot.is_none() {
                panic!("request gate entry watchdog: Timeout");
            }
        }
    }

    /// Async wait for [`Self::entered`]: safe inside `tokio::join!` alongside a
    /// sibling future on the same task (unlike `block_in_place`).
    pub(super) async fn entered_async(&self) -> Vec<u8> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        loop {
            let notified = self.entered.async_wait.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(body) = self.entered.body.lock().unwrap().take() {
                return body;
            }
            tokio::time::timeout_at(deadline, notified)
                .await
                .expect("request gate entry watchdog");
        }
    }

    pub(super) fn release(&self) {
        let _ = self.release.try_send(());
    }
}

/// Pauses matching operations before dispatch or after storage has answered.
#[derive(Clone, Default)]
pub(super) struct Hold(Arc<Mutex<Option<Held>>>);

struct Held {
    text: String,
    after: bool,
    once: bool,
    entered: bool,
}

impl Hold {
    /// `next`, and then the hold.
    pub(super) fn hook(&self, next: BoundaryHook) -> BoundaryHook {
        let hold = self.clone();
        Arc::new(move |request: &str, body: &[u8], after: bool| {
            let verdict = next(request, body, after);
            let matches = |held: &Held| held.after == after && request.contains(&held.text);
            let pause = hold.0.lock().unwrap().as_mut().is_some_and(|held| {
                if !matches(held) || (held.once && held.entered) {
                    return false;
                }
                held.entered = true;
                true
            });
            if pause {
                wait_until(
                    &format!("the hold on {request} is released"),
                    Duration::from_secs(120),
                    Duration::from_millis(10),
                    || {
                        (!hold.0.lock().unwrap().as_ref().is_some_and(matches))
                            .then_some(())
                            .ok_or("held")
                    },
                );
            }
            verdict
        })
    }
    pub(super) fn set(&self, text: &str) {
        self.hold(text, false, false);
    }
    /// Holds only the first request that names `text`; later ones pass.
    pub(super) fn set_once(&self, text: &str) {
        self.hold(text, false, true);
    }
    /// The first matching read has taken its snapshot but has not delivered it.
    pub(super) fn set_answer_once(&self, text: &str) {
        self.hold(text, true, true);
    }
    fn hold(&self, text: &str, after: bool, once: bool) {
        *self.0.lock().unwrap() = Some(Held {
            text: text.to_owned(),
            after,
            once,
            entered: false,
        });
    }
    /// Waits until a request is held.
    pub(super) async fn entered(&self) {
        wait_until_async(
            "a request is held",
            Duration::from_secs(120),
            Duration::from_millis(10),
            async || {
                self.0
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|held| held.entered)
                    .then_some(())
                    .ok_or("nothing held")
            },
        )
        .await
    }
    pub(super) fn release(&self) {
        *self.0.lock().unwrap() = None;
    }
}

impl Drop for RequestGate {
    fn drop(&mut self) {
        self.release();
    }
}

pub(super) fn proxy_at_boundary(
    target: String,
    stop: Arc<AtomicBool>,
    hook: BoundaryHook,
) -> (String, ProxyGuard) {
    proxy_with_hook(
        target,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
        PathBuf::new(),
        stop.clone(),
        None,
        None,
        Some(hook),
        None,
    )
}

/// Time-compressed storage observations; no RustFS object is changed in place.
pub(super) type ResponseTransform = Arc<dyn Fn(&str, &mut Vec<u8>) + Send + Sync>;

pub(super) fn proxy_transform(
    target: String,
    stop: Arc<AtomicBool>,
    transform: ResponseTransform,
    hook: Option<BoundaryHook>,
) -> (String, ProxyGuard) {
    proxy_with_hook(
        target,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
        PathBuf::new(),
        stop.clone(),
        None,
        None,
        hook,
        Some(transform),
    )
}

struct BoundaryState {
    reject_cursor: Arc<AtomicBool>,
    revoke_on_head: Arc<AtomicUsize>,
    revoke_config: PathBuf,
    retrieval_fault: Option<(Arc<HeadReads>, Arc<Mutex<usize>>)>,
    heads: Option<Arc<HeadReads>>,
    hook: Option<BoundaryHook>,
    transform: Option<ResponseTransform>,
    cursor_sequence: AtomicU64,
}

impl BoundaryState {
    fn before(&self, request: &str, body: &[u8]) -> bool {
        if self
            .hook
            .as_ref()
            .is_some_and(|hook| hook(request, body, false))
        {
            return true;
        }
        if request.starts_with("PUT ")
            && request.contains("/cursors/allowed-content.json")
            && self.reject_cursor.load(Ordering::Relaxed)
            && serde_json::from_slice::<Value>(body)
                .ok()
                .and_then(|v| v["sequence"].as_u64())
                .is_some_and(|sequence| sequence > self.cursor_sequence.load(Ordering::SeqCst))
        {
            return true;
        }
        if request.starts_with("GET ") && request.contains("/head.json ") {
            if let Some(heads) = &self.heads {
                heads.start();
            }
            if let Some((heads, _)) = &self.retrieval_fault {
                heads.start();
            }
            if self.revoke_on_head.load(Ordering::Relaxed) != 0
                && self.revoke_on_head.fetch_sub(1, Ordering::Relaxed) == 1
            {
                success(&self.revoke_config, &["writer", "commit"]);
            }
        }
        if let Some((heads, failures)) = &self.retrieval_fault
            && (request.starts_with("GET ") || request.starts_with("HEAD "))
            && request.contains("/dataset.lance/")
            && heads.started() >= 3
        {
            let mut failures = failures.lock().unwrap();
            if *failures == 0 {
                success(&self.revoke_config, &["writer", "commit"]);
            }
            *failures += 1;
            return true;
        }
        false
    }
    fn after(&self, request: &str, body: &[u8], response: &mut Vec<u8>) -> bool {
        if request.starts_with("GET ")
            && request.contains("/cursors/allowed-content.json")
            && let Some(position) = response.windows(4).position(|b| b == b"\r\n\r\n")
            && let Ok(value) = serde_json::from_slice::<Value>(&response[position + 4..])
            && let Some(sequence) = value["sequence"].as_u64()
        {
            self.cursor_sequence.store(sequence, Ordering::SeqCst);
        }
        if self.hook.as_ref().is_some_and(|hook| {
            hook(
                request,
                if request.starts_with("GET ") {
                    response
                } else {
                    body
                },
                true,
            )
        }) {
            return true;
        }
        if let Some(transform) = &self.transform {
            transform(request, response);
        }
        false
    }
}

#[allow(clippy::too_many_arguments)]
fn proxy_with_hook(
    target: String,
    reject_cursor: Arc<AtomicBool>,
    revoke_on_head: Arc<AtomicUsize>,
    revoke_config: PathBuf,
    stop: Arc<AtomicBool>,
    retrieval_fault: Option<(Arc<HeadReads>, Arc<Mutex<usize>>)>,
    heads: Option<Arc<HeadReads>>,
    hook: Option<BoundaryHook>,
    transform: Option<ResponseTransform>,
) -> (String, ProxyGuard) {
    let state = Arc::new(BoundaryState {
        reject_cursor,
        revoke_on_head,
        revoke_config,
        retrieval_fault,
        heads,
        hook,
        transform,
        cursor_sequence: AtomicU64::new(0),
    });
    if target == "local-storage" {
        return boundary::controller(state, stop);
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let endpoint = format!("http://{address}");
    let worker_stop = stop.clone();
    let thread = std::thread::spawn(move || {
        let mut workers = Vec::new();
        loop {
            let (socket, _) = listener.accept().expect("proxy accept");
            if worker_stop.load(Ordering::SeqCst) {
                break;
            }
            let target = target.clone();
            let state = state.clone();
            workers.push(std::thread::spawn(move || {
                socket.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
                let mut client = BufReader::new(socket);
                let mut headers = Vec::new();
                let mut length = 0usize;
                loop {
                    let mut line = String::new();
                    match client.read_line(&mut line) {
                        Ok(0) => return,
                        Ok(_) => {},
                        // HTTP clients can preconnect without issuing a request.
                        // Expire that idle connection with the existing watchdog;
                        // partial request headers remain an actual proxy failure.
                        Err(error) if headers.is_empty() && line.is_empty() && matches!(error.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => return,
                        Err(error) => panic!("proxy request headers: {error}"),
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") { length = value.trim().parse().unwrap(); }
                    let end = line == "\r\n";
                    headers.push(line);
                    if end { break; }
                }
                let request = &headers[0];
                let mut body = vec![0; length];
                std::io::Read::read_exact(&mut client, &mut body).unwrap();
                // GET hooks inspect request headers before dispatch and the real
                // response afterwards; write hooks retain their request body.
                let observation = if request.starts_with("GET ") {
                    headers.concat().into_bytes()
                } else {
                    body.clone()
                };
                if state.before(request, &observation) {
                    let _ = client.get_mut().write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                    return;
                }
                let mut upstream = TcpStream::connect(target.trim_start_matches("http://")).unwrap();
                upstream.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
                for header in &headers { if !header.to_ascii_lowercase().starts_with("connection:") && header != "\r\n" { upstream.write_all(header.as_bytes()).unwrap(); } }
                upstream.write_all(b"Connection: close\r\n\r\n").unwrap();
                upstream.write_all(&body).unwrap();
                if state.transform.is_some() || state.hook.is_some() || (request.starts_with("GET ") && request.contains("/cursors/allowed-content.json")) {
                    let mut response = Vec::new();
                    std::io::Read::read_to_end(&mut upstream, &mut response).unwrap();
                    let received = response.len();
                    if state.after(request, &body, &mut response) {
                        let _ = client.get_mut().write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                    } else {
                        let _ = client.get_mut().write_all(&response);
                        // A response that a transform cut short goes silent: the
                        // connection stays open until the client gives it up.
                        if response.len() < received { let _ = client.read(&mut [0]); }
                    }
                } else { let _ = std::io::copy(&mut upstream, client.get_mut()); }
            }));
        }
        for worker in workers {
            worker.join().unwrap();
        }
    });
    (
        endpoint,
        ProxyGuard {
            wake: Some(Wake::Tcp(address)),
            stop,
            resume: Arc::new(AtomicBool::new(false)),
            thread: Some(thread),
        },
    )
}

pub(super) fn proxied(config: &Path, endpoint: &str) -> PathBuf {
    let path = config.parent().unwrap().join("fault.toml");
    std::fs::write(
        &path,
        std::fs::read_to_string(config).unwrap().replace_exactly(
            &std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
            endpoint,
            1,
        ),
    )
    .unwrap();
    path
}

pub(super) fn rewrite_ok_body(response: &mut Vec<u8>, rewrite: impl FnOnce(&mut Vec<u8>) -> bool) {
    let Some(split) = response.windows(4).position(|p| p == b"\r\n\r\n") else {
        return;
    };
    let header = String::from_utf8_lossy(&response[..split]).to_string();
    if !header.starts_with("HTTP/1.1 200") {
        return;
    }
    let mut body = response[split + 4..].to_vec();
    if header
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        let mut plain = Vec::new();
        let mut position = 0;
        loop {
            let end = body[position..]
                .windows(2)
                .position(|p| p == b"\r\n")
                .unwrap()
                + position;
            let size = usize::from_str_radix(
                std::str::from_utf8(&body[position..end])
                    .unwrap()
                    .split(';')
                    .next()
                    .unwrap(),
                16,
            )
            .unwrap();
            if size == 0 {
                break;
            }
            position = end + 2;
            plain.extend_from_slice(&body[position..position + size]);
            position += size + 2;
        }
        body = plain;
    }
    if rewrite(&mut body) {
        let mut next = header
            .split("\r\n")
            .filter(|line| {
                let lower = line.to_ascii_lowercase();
                !lower.starts_with("content-length:")
                    && !lower.starts_with("transfer-encoding:")
                    && !lower.starts_with("trailer:")
            })
            .collect::<Vec<_>>()
            .join("\r\n");
        next.push_str(&format!("\r\nContent-Length: {}\r\n\r\n", body.len()));
        *response = next.into_bytes();
        response.extend_from_slice(&body);
    }
}

fn controller(state: Arc<BoundaryState>, stop: Arc<AtomicBool>) -> (String, ProxyGuard) {
    use std::os::unix::fs::DirBuilderExt;
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let directory = std::env::temp_dir().join(format!(
        "fyrr-observe-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed),
    ));
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&directory)
        .unwrap();
    let path = directory.join("socket");
    let listener = UnixListener::bind(&path).unwrap();
    let endpoint = format!("local-store:{}", path.display());
    let stopped = stop.clone();
    let thread = std::thread::spawn(move || {
        let mut workers = Vec::new();
        loop {
            let (stream, _) = listener.accept().unwrap();
            if stopped.load(Ordering::SeqCst) {
                break;
            }
            let state = state.clone();
            workers.push(std::thread::spawn(move || serve(stream, &state)));
        }
        for worker in workers {
            worker.join().unwrap();
        }
    });
    (
        endpoint,
        ProxyGuard {
            wake: Some(Wake::Local(path)),
            stop,
            resume: Arc::new(AtomicBool::new(false)),
            thread: Some(thread),
        },
    )
}

fn read_event(stream: &mut UnixStream) -> std::io::Result<Option<Event>> {
    let mut length = [0; 4];
    if stream.read_exact(&mut length).is_err() {
        return Ok(None);
    }
    let length = u32::from_be_bytes(length) as usize;
    assert!(
        length <= 64 * 1024 * 1024,
        "oversized operation observation"
    );
    let mut bytes = vec![0; length];
    if let Err(error) = stream.read_exact(&mut bytes) {
        // A killed process or a cancelled operation ends within a frame as well
        // as between two.
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            return Ok(None);
        }
        return Err(error);
    }
    serde_json::from_slice(&bytes)
        .map(Some)
        .map_err(std::io::Error::other)
}

fn serve(mut stream: UnixStream, state: &BoundaryState) {
    stream
        .set_read_timeout(Some(Duration::from_secs(120)))
        .unwrap();
    loop {
        let Some(event) = read_event(&mut stream).unwrap() else {
            return;
        };
        // These are operation labels, not evidence of an S3 HTTP exchange. A local
        // enumeration has one completion event and never invents continuation pages.
        let request = if event.method == "LIST" {
            format!("GET /local?list-type=2&prefix={}/ HTTP/1.1\r\n", event.path)
        } else {
            format!("{} /local/{} HTTP/1.1\r\n", event.method, event.path)
        };
        let body = base64::engine::general_purpose::STANDARD
            .decode(&event.body)
            .unwrap();
        let mut reply = Reply::default();
        if !event.after {
            reply.fail = state.before(&request, &body);
            reply.capture_objects = event.method == "LIST" && state.transform.is_some();
        } else {
            let observed = match &event.objects {
                Some(objects) => serde_json::to_vec(objects).unwrap(),
                None => body.clone(),
            };
            let status = match event.status {
                200 => "200 OK",
                304 => "304 Not Modified",
                404 => "404 Not Found",
                412 => "412 Precondition Failed",
                403 => "403 Forbidden",
                _ => "500 Internal Server Error",
            };
            let mut response = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                observed.len(),
            )
            .into_bytes();
            response.extend_from_slice(&observed);
            reply.fail = state.after(&request, &body, &mut response);
            let start = response.windows(4).position(|b| b == b"\r\n\r\n").unwrap() + 4;
            let changed = &response[start..];
            if changed != observed {
                if event.objects.is_some() {
                    reply.objects = Some(serde_json::from_slice(changed).unwrap());
                } else {
                    reply.body = Some(base64::engine::general_purpose::STANDARD.encode(changed));
                }
            }
        }
        let bytes = serde_json::to_vec(&reply).unwrap();
        // A cancelled/killed CLI can disconnect while a gate is held.
        if stream
            .write_all(&(bytes.len() as u32).to_be_bytes())
            .is_err()
            || stream.write_all(&bytes).is_err()
            || event.after
        {
            return;
        }
    }
}

/// Whether a request changes storage: an idle service takes no lease and
/// writes nothing, not even the head.
pub(super) fn writes_storage(request: &str) -> bool {
    !["GET ", "HEAD ", "LIST ", "LISTDIR "]
        .iter()
        .any(|read| request.starts_with(read))
}

/// Prints the report of a budget; CI keeps the report of a passing run too.
#[allow(clippy::print_stderr)]
pub(super) fn keep(report: &str) {
    eprint!("{report}");
    if let Some(directory) = std::env::var_os("FYRR_CI_LOG_DIR") {
        use std::io::Write;
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(Path::new(&directory).join("storage-budget.txt"))
            .and_then(|mut file| file.write_all(report.as_bytes()))
            .unwrap();
    }
}

/// The text of `config` with a lease that lives an hour: no renewal (a third
/// of it) falls inside a measured window, however slow the host, and the
/// exact writes of `as_measured` stay exact.
pub(super) fn unrenewed(config: &Path) -> String {
    let text = std::fs::read_to_string(config).unwrap();
    format!("{text}\n# fyrr-test-lease-ttl = 1h\n")
}

/// Asserts the requests of `what` by method and kind (`by_kind`) against what
/// was measured: each write exactly, each read at most, and no kind that
/// `measured` does not name.
pub(super) fn as_measured(what: &str, requests: &[String], measured: &[(&str, usize)]) {
    let kinds = by_kind(requests);
    let report = format!("budget {what}: {kinds:?}\n{}\n", requests.join("\n"));
    keep(&report);
    let named = measured.iter().map(|(kind, _)| *kind);
    for kind in kinds.keys().map(String::as_str).chain(named) {
        let made = kinds.get(kind).copied().unwrap_or(0);
        let budget = measured.iter().find(|(k, _)| *k == kind).map_or(0, |k| k.1);
        assert!(
            made == budget || (made < budget && !writes_storage(kind)),
            "{what} made {made} {kind}, {budget} measured\n{report}"
        );
    }
}

/// Requests by method and the first part of the object key: `GET policy`,
/// `GET head.json`.
pub(super) fn by_kind(requests: &[String]) -> std::collections::BTreeMap<String, usize> {
    let mut kinds = std::collections::BTreeMap::new();
    for request in requests {
        let (method, path) = request.split_once(' ').unwrap();
        let kind = path.split('/').next().unwrap();
        *kinds.entry(format!("{method} {kind}")).or_insert(0) += 1;
    }
    kinds
}
