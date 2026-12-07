//! A rerank provider the tests own.
use super::*;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Default)]
pub(super) struct State {
    pub(super) requests: Mutex<Vec<Value>>,
    pub(super) mode: AtomicUsize,
}

pub(super) struct Provider {
    pub(super) endpoint: String,
    pub(super) state: Arc<State>,
    task: tokio::task::JoinHandle<()>,
}

impl Provider {
    pub(super) async fn open() -> Self {
        let state = Arc::new(State::default());
        let app = axum::Router::new()
            .route("/rerank", axum::routing::post(provider))
            .with_state(state.clone());
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/rerank", socket.local_addr().unwrap());
        let task = tokio::spawn(async move {
            axum::serve(socket, app).await.unwrap();
        });
        Self {
            endpoint,
            state,
            task,
        }
    }
    pub(super) fn calls(&self) -> usize {
        self.state.requests.lock().unwrap().len()
    }
}

impl Drop for Provider {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) async fn provider(
    axum::extract::State(state): axum::extract::State<Arc<State>>,
    headers: axum::http::HeaderMap,
    axum::Json(request): axum::Json<Value>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    assert!(
        headers
            .get(axum::http::header::AUTHORIZATION)
            .unwrap()
            .to_str()
            .unwrap()
            == format!("Bearer {}", std::env::var("FYRR_TEST_SECRET").unwrap()),
        "expected test bearer authorization"
    );
    let count = request["documents"].as_array().unwrap().len();
    state.requests.lock().unwrap().push(request);
    let mode = state.mode.load(Ordering::SeqCst);
    let rows: Vec<_> = (0..count)
        .rev()
        .map(|index| json!({"index":index,"relevance_score":index as f64}))
        .collect();
    if mode == 4 {
        axum::Json(json!({"results": rows})).into_response()
    } else {
        axum::Json(json!({"data": rows})).into_response()
    }
}
