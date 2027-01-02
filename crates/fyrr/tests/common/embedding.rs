//! Owned loopback embedding service. Inputs are keyed by role and exact UTF-8 bytes.
use axum::response::IntoResponse;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Default)]
pub struct State {
    pub models: AtomicUsize,
    pub requests: Mutex<Vec<Value>>,
    pub mode: AtomicUsize,
    pub max_input_bytes: AtomicUsize,
    pub fail_after: AtomicUsize,
    /// While set, every embedding call waits for [`Provider::release`].
    holding: std::sync::atomic::AtomicBool,
    held: AtomicUsize,
    released: tokio::sync::Notify,
    vectors: Mutex<BTreeMap<(String, String), Vec<f32>>>,
    rejected: Mutex<BTreeSet<String>>,
    /// Texts the provider refuses with `401`, as for a key it does not take.
    refused: Mutex<BTreeSet<String>>,
    /// The client ends of the connections that sent a request.
    peers: Mutex<BTreeSet<std::net::SocketAddr>>,
}

#[derive(Debug)]
pub struct Provider {
    pub endpoint: String,
    pub state: Arc<State>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Provider {
    pub async fn open() -> Self {
        Self::start("BAAI/bge-m3", false)
    }

    pub fn start(model: &str, registered_only: bool) -> Self {
        let state = Arc::new(State::default());
        let shared = state.clone();
        let model = model.to_owned();
        let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        socket.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}/v1", socket.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let app = axum::Router::new()
                    .route("/v1/embeddings/models", axum::routing::get(models))
                    .route("/v1/embeddings", axum::routing::post(embeddings))
                    .layer(axum::middleware::from_fn_with_state(shared.clone(), peer))
                    .with_state(Arc::new(Service {
                        state: shared,
                        model,
                        registered_only,
                    }));
                let socket = tokio::net::TcpListener::from_std(socket).unwrap();
                let app = app.into_make_service_with_connect_info::<std::net::SocketAddr>();
                tokio::select! {
                    result = axum::serve(socket, app).into_future() => result.unwrap(),
                    _ = stopped => {},
                }
            });
        });
        Self {
            endpoint,
            state,
            stop: Some(stop),
            thread: Some(thread),
        }
    }

    /// The model catalog calls.
    pub fn catalog_calls(&self) -> usize {
        self.state.models.load(Ordering::SeqCst)
    }

    /// The connections that sent a request.
    pub fn connections(&self) -> usize {
        self.state.peers.lock().unwrap().len()
    }

    pub fn calls(&self) -> usize {
        self.state.models.load(Ordering::SeqCst) + self.state.requests.lock().unwrap().len()
    }

    pub fn reject(&self, text: &str) {
        self.state.rejected.lock().unwrap().insert(text.into());
    }

    /// The provider answers `401` to a call that embeds `text`.
    pub fn refuse(&self, text: &str) {
        self.state.refused.lock().unwrap().insert(text.into());
    }

    pub fn insert(&self, role: &str, text: &str, vector: Vec<f32>) {
        self.state
            .vectors
            .lock()
            .unwrap()
            .insert((role.into(), text.into()), vector);
    }

    pub fn insert_both(&self, text: &str, vector: Vec<f32>) {
        for role in ["", "document", "query"] {
            self.insert(role, text, vector.clone());
        }
    }

    /// Embedding calls wait from now on, until [`Self::release`].
    pub fn hold(&self) {
        self.state.holding.store(true, Ordering::SeqCst);
    }

    /// The embedding calls that waited, or wait, while held.
    pub fn held(&self) -> usize {
        self.state.held.load(Ordering::SeqCst)
    }

    /// Answers the calls that wait, and the ones after them at once.
    pub fn release(&self) {
        self.state.holding.store(false, Ordering::SeqCst);
        self.state.released.notify_waiters();
    }

    pub fn vector(&self, text: &str) -> Vec<f32> {
        self.state.vectors.lock().unwrap()[&(String::new(), text.into())].clone()
    }
}

impl Drop for Provider {
    fn drop(&mut self) {
        let _ = self.stop.take().unwrap().send(());
        self.thread.take().unwrap().join().unwrap();
    }
}

/// Keeps the client end of the connection of each request.
async fn peer(
    axum::extract::State(state): axum::extract::State<Arc<State>>,
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<std::net::SocketAddr>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    state.peers.lock().unwrap().insert(peer);
    next.run(request).await
}

struct Service {
    state: Arc<State>,
    model: String,
    registered_only: bool,
}

/// The fixture's configured credential: the S3 fixture's or, for local
/// storage, `FYRR_TEST_LOCAL_SECRET`.
fn bearer(headers: &axum::http::HeaderMap) {
    let sent = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok());
    assert!(
        [
            "FYRR_TEST_SECRET",
            "FYRR_TEST_S3_SECRET_ACCESS_KEY",
            "FYRR_TEST_LOCAL_SECRET"
        ]
        .into_iter()
        .filter_map(|variable| std::env::var(variable).ok())
        .any(|secret| sent == Some(format!("Bearer {secret}").as_str())),
        "embedding credential mismatch"
    );
}

async fn models(
    axum::extract::State(service): axum::extract::State<Arc<Service>>,
    headers: axum::http::HeaderMap,
) -> axum::Json<Value> {
    bearer(&headers);
    service.state.models.fetch_add(1, Ordering::SeqCst);
    let model = if service.state.mode.load(Ordering::SeqCst) == 1 {
        "other-model"
    } else {
        &service.model
    };
    axum::Json(json!({"data":[{"id":model}]}))
}

async fn embeddings(
    axum::extract::State(service): axum::extract::State<Arc<Service>>,
    headers: axum::http::HeaderMap,
    axum::Json(request): axum::Json<Value>,
) -> axum::response::Response {
    bearer(&headers);
    assert_eq!(request["model"], service.model);
    let inputs = request["input"].as_array().unwrap();
    let role = request
        .get("input_type")
        .and_then(Value::as_str)
        .unwrap_or("");
    assert!(matches!(role, "" | "document" | "query"));
    let requested_dimension = request["dimensions"].as_u64().unwrap_or(1024) as usize;
    service.state.requests.lock().unwrap().push(request.clone());
    if service.state.holding.load(Ordering::SeqCst) {
        service.state.held.fetch_add(1, Ordering::SeqCst);
        loop {
            let released = service.state.released.notified();
            if !service.state.holding.load(Ordering::SeqCst) {
                break;
            }
            released.await;
        }
    }
    let fail_after = service.state.fail_after.load(Ordering::SeqCst);
    let mode = service.state.mode.load(Ordering::SeqCst);
    if mode == 3 || (fail_after > 0 && service.state.requests.lock().unwrap().len() > fail_after) {
        return (
            axum::http::StatusCode::BAD_GATEWAY,
            "PRIVATE_EMBEDDING_RESPONSE",
        )
            .into_response();
    }
    if mode == 4 {
        return axum::response::Response::builder()
            .header("Content-Type", "application/json")
            .body(axum::body::Body::from_stream(futures::stream::pending::<
                Result<String, std::io::Error>,
            >()))
            .unwrap();
    }
    if mode == 7 && inputs[0] != "fyrr model verification" {
        return axum::http::StatusCode::UNPROCESSABLE_ENTITY.into_response();
    }
    let limit = service.state.max_input_bytes.load(Ordering::SeqCst);
    if limit > 0
        && inputs
            .iter()
            .map(|text| text.as_str().unwrap())
            .any(|text| text.len() > limit || text.trim().is_empty())
    {
        return axum::http::StatusCode::PAYLOAD_TOO_LARGE.into_response();
    }
    let dimension = if mode == 2 { 512 } else { requested_dimension };
    let refused = service.state.refused.lock().unwrap().clone();
    if inputs
        .iter()
        .any(|input| input.as_str().is_some_and(|text| refused.contains(text)))
    {
        return (
            axum::http::StatusCode::UNAUTHORIZED,
            "fixture_input_refused",
        )
            .into_response();
    }
    let mut rows = Vec::new();
    for index in (0..inputs.len()).rev() {
        let text = inputs[index].as_str().unwrap();
        if service.state.rejected.lock().unwrap().contains(text) {
            return (
                axum::http::StatusCode::BAD_GATEWAY,
                "fixture_input_rejected",
            )
                .into_response();
        }
        let registered = service
            .state
            .vectors
            .lock()
            .unwrap()
            .get(&(role.into(), text.into()))
            .cloned();
        let embedding = match registered {
            Some(vector) => vector,
            None if service.registered_only => {
                return (
                    axum::http::StatusCode::BAD_GATEWAY,
                    "fixture_input_unregistered",
                )
                    .into_response();
            }
            None if requested_dimension == 512 => {
                let hash = fyrr_reader::embedding::digest(text.as_bytes());
                let mut seed = u32::from_str_radix(&hash[7..15], 16).unwrap();
                (0..dimension)
                    .map(|_| {
                        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                        (seed >> 8) as f32 / 16777216.0 * 2.0 - 1.0
                    })
                    .collect()
            }
            None => (0..dimension).map(|d| ((d + 7) as f32).sin()).collect(),
        };
        rows.push(json!({"index":index,"embedding":embedding}));
    }
    // One vector fewer than the inputs.
    if mode == 5 {
        rows.pop();
    }
    // Numbers within a 32-bit vector's bound, beyond a 16-bit one's.
    if mode == 6 {
        for row in &mut rows {
            row["embedding"] = json!(vec![70_000.0_f32; dimension]);
        }
    }
    axum::Json(json!({"model":service.model,"data":rows})).into_response()
}

/// The root owns the service so child CLIs can use it until the test releases its fixture.
#[derive(Debug)]
pub struct FixtureRoot {
    path: PathBuf,
    pub embedding: Provider,
}
impl FixtureRoot {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            embedding: Provider::start("BAAI/bge-m3", true),
        }
    }
}
impl std::ops::Deref for FixtureRoot {
    type Target = Path;
    fn deref(&self) -> &Self::Target {
        &self.path
    }
}
impl AsRef<Path> for FixtureRoot {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}
impl Drop for FixtureRoot {
    fn drop(&mut self) {
        if !std::thread::panicking()
            && std::env::var_os("FYRR_CI_KEEP_FIXTURES").as_deref()
                != Some(std::ffi::OsStr::new("1"))
        {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}

/// Replace only the embedding section, preserving the fixture's other configuration.
pub fn configure(text: &str, settings: &str) -> String {
    let (before, embedding) = text.split_once("[embedding]\n").unwrap();
    let (_, after) = embedding.split_once("\n[").unwrap();
    format!("{before}[embedding]\n{settings}\n[{after}")
}
