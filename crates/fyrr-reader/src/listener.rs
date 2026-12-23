//! The one accept loop of every HTTP listener: the reader's, its metrics and
//! the writer's administration.

use axum::Router;
use axum::body::{Body, HttpBody};
use axum::extract::Request;
use futures::StreamExt;
use std::io::ErrorKind;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// A connection is HTTP/1 and serves one request at a time, so this also
/// bounds the requests in flight on admin and metrics listeners.
const MAX_CONNECTIONS: usize = 64;
/// Reader HTTP listener connection cap: accommodates `CONCURRENCY_MAX = 64`
/// (`128` admitted + `64` namespace waiters = `192`) while leaving headroom
/// for `/readyz`, `notifications/cancelled`, and other namespaces.
pub(crate) const READER_MAX_CONNECTIONS: usize = 256;
pub(crate) const MAX_HEADERS: usize = 64;
pub(crate) const MAX_HEADER_BYTES: usize = 32 * 1024;
pub(crate) const IO_TIMEOUT: Duration = Duration::from_secs(5);

/// How long the rest of a body is read once its request is answered: as nginx
/// does (`lingering_time`), with [`IO_TIMEOUT`] as its `lingering_timeout`.
const REST_TIMEOUT: Duration = Duration::from_secs(30);

/// The pause after an accept error that is not one peer's.
#[cfg(not(test))]
pub(crate) const ACCEPT_BACKOFF: Duration = Duration::from_secs(1);
/// Tests pause longer: a stop that waited for the pause then stands out from
/// a loaded host, on which a stop and a drain can take a second (#399 N130).
#[cfg(test)]
pub(crate) const ACCEPT_BACKOFF: Duration = Duration::from_secs(5);
/// How long a listener's connections in flight may finish once it stops.
pub const DRAIN_TIMEOUT: Duration = Duration::from_secs(302);
/// Static headers-only `HEAD` response written when a listener's connection cap
/// is already active.
const BUSY_HEAD_RESPONSE: &[u8] = concat!(
    "HTTP/1.1 503 Service Unavailable\r\n",
    "Content-Type: application/json\r\n",
    "Retry-After: 1\r\n",
    "Connection: close\r\n",
    "Content-Length: 16\r\n",
    "\r\n",
)
.as_bytes();
/// Static response written when a listener's connection cap is already active.
const BUSY_RESPONSE: &[u8] = concat!(
    "HTTP/1.1 503 Service Unavailable\r\n",
    "Content-Type: application/json\r\n",
    "Retry-After: 1\r\n",
    "Connection: close\r\n",
    "Content-Length: 16\r\n",
    "\r\n",
    "{\"error\":\"busy\"}"
)
.as_bytes();
const _: () = assert!(b"{\"error\":\"busy\"}".len() == 16);
/// How long a saturated listener waits for a request line and to send a busy
/// response before dropping the excess socket.
const BUSY_REJECT_TIMEOUT: Duration = Duration::from_millis(200);

/// Serves `router` on `listener` until `stop` is cancelled, using bounded
/// HTTP/1 connections with header limits, a header read timeout, at most
/// `MAX_CONNECTIONS` active handlers (plus up to `MAX_CONNECTIONS` short-lived
/// `503` rejection writers), and at most [`DRAIN_TIMEOUT`] to finish once
/// stopped. A failed accept never ends it: a peer that left before its accept
/// is skipped, and any other error is logged with `name` and retried after
/// [`ACCEPT_BACKOFF`], which `stop` cuts short. Once `stop` is cancelled the
/// listener closes and the connections in flight end gracefully.
pub async fn serve(
    name: &'static str,
    listener: tokio::net::TcpListener,
    router: Router,
    stop: CancellationToken,
) {
    serve_with_limit(name, listener, router, stop, MAX_CONNECTIONS).await;
}

/// [`serve`] with an explicit active-connection limit.
pub(crate) async fn serve_with_limit(
    name: &'static str,
    listener: tokio::net::TcpListener,
    router: Router,
    stop: CancellationToken,
    max_connections: usize,
) {
    serve_bounded(
        name,
        move |cx| listener.poll_accept(cx).map_ok(|(socket, _)| socket),
        router,
        stop,
        max_connections,
        DRAIN_TIMEOUT,
    )
    .await;
}

/// [`serve`] on the sockets `accept` yields.
pub(crate) async fn serve_from(
    name: &'static str,
    accept: impl FnMut(&mut Context<'_>) -> Poll<std::io::Result<tokio::net::TcpStream>>,
    router: Router,
    stop: CancellationToken,
) {
    serve_bounded(name, accept, router, stop, MAX_CONNECTIONS, DRAIN_TIMEOUT).await;
}

async fn serve_bounded(
    name: &'static str,
    mut accept: impl FnMut(&mut Context<'_>) -> Poll<std::io::Result<tokio::net::TcpStream>>,
    router: Router,
    stop: CancellationToken,
    max_connections: usize,
    drain_timeout: Duration,
) {
    let sockets = std::sync::Arc::new(tokio::sync::Semaphore::new(max_connections));
    let busy_writers = std::sync::Arc::new(tokio::sync::Semaphore::new(max_connections));
    let mut connections = tokio::task::JoinSet::new();
    loop {
        let accepted = tokio::select! {
            biased;
            () = stop.cancelled() => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => continue,
            accepted = std::future::poll_fn(&mut accept) => accepted,
        };
        let socket = match accepted {
            Ok(socket) => socket,
            // A peer that left before its accept; the next one is unaffected.
            Err(error)
                if matches!(
                    error.kind(),
                    ErrorKind::ConnectionAborted
                        | ErrorKind::ConnectionReset
                        | ErrorKind::ConnectionRefused
                ) =>
            {
                continue;
            }
            // Out of descriptors or memory, or a network error the kernel
            // reports at accept. The socket stays bound and its waiting peers
            // queued; retry after a pause instead of spinning on an error that
            // persists, and stop at once when asked to. One line per pause, so
            // a descriptor leak shows in the log.
            Err(error) => {
                crate::telemetry::emit(format_args!(
                    "telemetry listener=accept_failed name={name} kind={:?} os_error={} \
                        retry_ms={}",
                    error.kind(),
                    error.raw_os_error().unwrap_or(0),
                    ACCEPT_BACKOFF.as_millis()
                ));
                tokio::select! {
                    biased;
                    () = stop.cancelled() => break,
                    () = tokio::time::sleep(ACCEPT_BACKOFF) => continue,
                }
            }
        };
        let Ok(permit) = sockets.clone().try_acquire_owned() else {
            if let Ok(busy_permit) = busy_writers.clone().try_acquire_owned() {
                connections.spawn(reject_busy(socket, stop.clone(), busy_permit));
            }
            continue;
        };
        connections.spawn(serve_connection(
            socket,
            router.clone(),
            stop.clone(),
            permit,
        ));
    }
    // The listener closes before the drain: no new connection waits on it.
    drop(accept);
    let finish = async { while connections.join_next().await.is_some() {} };
    if tokio::time::timeout(drain_timeout, finish).await.is_err() {
        connections.abort_all();
    }
}

async fn serve_connection(
    socket: tokio::net::TcpStream,
    router: Router,
    drain: CancellationToken,
    permit: tokio::sync::OwnedSemaphorePermit,
) {
    let _permit = permit;
    let _ = socket.set_nodelay(true);
    let io = hyper_util::rt::TokioIo::new(WriteStall::new(socket));
    let router = hyper_util::service::TowerToHyperService::new(router);
    let rest = Arc::new(tokio::sync::Mutex::new(()));
    let service = hyper::service::service_fn(|request: hyper::Request<_>| {
        answer(router.clone(), request.map(Body::new), rest.clone())
    });
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder
        .max_buf_size(MAX_HEADER_BYTES)
        .max_headers(MAX_HEADERS)
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(IO_TIMEOUT);
    let connection = builder.serve_connection(io, service);
    tokio::pin!(connection);
    tokio::select! {
        _ = &mut connection => return,
        () = drain.cancelled() => {},
    }
    // hyper would close a connection at once whose last answer is sent, also
    // while the rest of the body arrives. Any other takes no further request,
    // so the lock comes first: one more poll of the connection could take one.
    tokio::select! {
        biased;
        _ = rest.lock() => {},
        _ = &mut connection => return,
    }
    connection.as_mut().graceful_shutdown();
    let _ = connection.await;
}

/// A request's body, which [`answer`] takes back once the handler has
/// dropped it, and whether the handler has asked for any of it.
struct Lent(Arc<Mutex<(Body, bool)>>);

impl Lent {
    fn lock(&self) -> std::sync::MutexGuard<'_, (Body, bool)> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl HttpBody for Lent {
    type Data = axum::body::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        let mut lent = self.lock();
        lent.1 = true;
        Pin::new(&mut lent.0).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.lock().0.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.lock().0.size_hint()
    }
}

/// Whether hyper closes the connection after a message of this `version` with
/// these `headers`.
fn ends(version: axum::http::Version, headers: &axum::http::HeaderMap) -> bool {
    let has = |token| {
        let values = headers.get_all(axum::http::header::CONNECTION).iter();
        values
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(','))
            .any(|value| value.trim().eq_ignore_ascii_case(token))
    };
    has("close") || version == axum::http::Version::HTTP_10 && !has("keep-alive")
}

/// Answers `request`, and leaves what the handler did not read of its body to
/// a task that reads and drops it: hyper closes a connection with an unread
/// body, and a client that is still sending would get a reset instead of the
/// answer. The task holds `rest` if this is the last answer of the connection,
/// so nothing else asks for it. It ends with the body, with the connection,
/// after [`REST_TIMEOUT`] or after [`IO_TIMEOUT`] without data. Once the answer
/// is sent, hyper may not tell the end of the body: of a connection that is
/// kept, the task then ends with one of the others. A client that waits for
/// `100 Continue` sends nothing unless asked, so nothing is asked of it if the
/// handler did not ask.
async fn answer(
    router: hyper_util::service::TowerToHyperService<Router>,
    request: Request,
    rest: Arc<tokio::sync::Mutex<()>>,
) -> Result<axum::response::Response, std::convert::Infallible> {
    use hyper::service::Service;

    if request.body().is_end_stream() {
        return router.call(request).await;
    }
    let waits = request.headers().contains_key(axum::http::header::EXPECT);
    let last = ends(request.version(), request.headers());
    let (parts, body) = request.into_parts();
    let body = Arc::new(Mutex::new((body, false)));
    let lent = Body::new(Lent(body.clone()));
    let response = router.call(Request::from_parts(parts, lent)).await?;
    // None: a task of the handler, or the response, still reads it.
    if let Some(body) = Arc::into_inner(body) {
        let (body, asked) = body.into_inner().unwrap_or_else(PoisonError::into_inner);
        if !body.is_end_stream() && (asked || !waits) {
            let last = last || ends(response.version(), response.headers());
            let reading = last.then(|| rest.try_lock_owned());
            tokio::spawn(async move {
                let _reading = reading;
                let mut body = body.into_data_stream();
                let _ = tokio::time::timeout(REST_TIMEOUT, async {
                    while let Ok(Some(Ok(_))) = tokio::time::timeout(IO_TIMEOUT, body.next()).await
                    {
                    }
                })
                .await;
            });
        }
    }
    Ok(response)
}

/// A connection whose writes fail with `TimedOut` once one makes no progress
/// for `IO_TIMEOUT`: a peer that stops reading its response cannot hold the
/// response's claims (admission slot, memory) or the connection permit past
/// that, as hyper bounds only the header read.
struct WriteStall<S> {
    socket: S,
    stalled: Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
}

impl<S> WriteStall<S> {
    fn new(socket: S) -> Self {
        Self {
            socket,
            stalled: None,
        }
    }

    /// `poll`, or `TimedOut` once writes have been pending for `IO_TIMEOUT`.
    fn progress<T>(
        &mut self,
        cx: &mut Context<'_>,
        poll: Poll<std::io::Result<T>>,
    ) -> Poll<std::io::Result<T>> {
        if poll.is_ready() {
            self.stalled = None;
            return poll;
        }
        let stalled = self
            .stalled
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(IO_TIMEOUT)));
        match stalled.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(ErrorKind::TimedOut.into())),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for WriteStall<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.socket).poll_read(cx, buf)
    }
}

impl<S: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for WriteStall<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let poll = std::pin::Pin::new(&mut self.socket).poll_write(cx, buf);
        self.progress(cx, poll)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let poll = std::pin::Pin::new(&mut self.socket).poll_write_vectored(cx, bufs);
        self.progress(cx, poll)
    }

    fn is_write_vectored(&self) -> bool {
        self.socket.is_write_vectored()
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        let poll = std::pin::Pin::new(&mut self.socket).poll_flush(cx);
        self.progress(cx, poll)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        let poll = std::pin::Pin::new(&mut self.socket).poll_shutdown(cx);
        self.progress(cx, poll)
    }
}

/// Writes a bounded static `503 Service Unavailable` response for a connection
/// accepted while a listener's connection cap is already active.
async fn reject_busy(
    mut socket: tokio::net::TcpStream,
    stop: CancellationToken,
    _permit: tokio::sync::OwnedSemaphorePermit,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let reject = async {
        // Wait for the client to start its request line so HTTP/1.1 clients do
        // not reject an unsolicited response, and read up to the first space or
        // 5 bytes so `HEAD ` is detected even across split TCP reads.
        let mut prefix = [0u8; 8];
        let mut filled = 0;
        while filled < 5
            && !prefix[..filled]
                .iter()
                .any(|b| matches!(b, b' ' | b'\r' | b'\n'))
        {
            match socket.read(&mut prefix[filled..]).await {
                Ok(0) if filled == 0 => return,
                Ok(0) => break,
                Ok(n) => filled += n,
                Err(_) => return,
            }
        }
        // Drain already-buffered request bytes without blocking so closing the
        // socket sends a clean FIN rather than RST without letting a keep-alive
        // peer pin `_permit` for `BUSY_REJECT_TIMEOUT`.
        let mut drain = [0u8; 1024];
        for _ in 0..64 {
            if !matches!(socket.try_read(&mut drain), Ok(1..)) {
                break;
            }
        }
        let response = if prefix[..filled].starts_with(b"HEAD ") {
            BUSY_HEAD_RESPONSE
        } else {
            BUSY_RESPONSE
        };
        if socket.write_all(response).await.is_err() {
            return;
        }
        let _ = socket.shutdown().await;
        for _ in 0..8 {
            if !matches!(socket.try_read(&mut drain), Ok(1..)) {
                break;
            }
        }
    };
    tokio::select! {
        biased;
        () = stop.cancelled() => {},
        _ = tokio::time::timeout(BUSY_REJECT_TIMEOUT, reject) => {},
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;

    /// A listener whose accept yields the errors sent on its channel first,
    /// and says on `yielded` each time it has yielded one.
    fn faulty(
        listener: tokio::net::TcpListener,
        yielded: tokio::sync::mpsc::UnboundedSender<()>,
    ) -> (
        tokio::sync::mpsc::UnboundedSender<std::io::Error>,
        impl FnMut(&mut Context<'_>) -> Poll<std::io::Result<tokio::net::TcpStream>>,
    ) {
        let (fault, mut faults) = tokio::sync::mpsc::unbounded_channel::<std::io::Error>();
        let accept = move |cx: &mut Context<'_>| match faults.poll_recv(cx) {
            Poll::Ready(Some(error)) => {
                let _ = yielded.send(());
                Poll::Ready(Err(error))
            }
            _ => listener.poll_accept(cx).map_ok(|(socket, _)| socket),
        };
        (fault, accept)
    }

    #[tokio::test]
    async fn served_connections_disable_nagle() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _client = tokio::net::TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let socket = listener.accept().await.unwrap().0.into_std().unwrap();
        let probe = socket.try_clone().unwrap();
        let permit = std::sync::Arc::new(tokio::sync::Semaphore::new(1))
            .acquire_owned()
            .await
            .unwrap();
        let connection = serve_connection(
            tokio::net::TcpStream::from_std(socket).unwrap(),
            Router::new(),
            CancellationToken::new(),
            permit,
        );
        tokio::pin!(connection);
        assert!(futures::poll!(connection).is_pending());
        assert!(probe.nodelay().unwrap());
    }

    /// One accept error between two requests leaves the listener serving: a
    /// peer's error at once, any other after the pause. Stopping it closes
    /// the port.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_request_after_an_accept_error_is_answered() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let (fault, accept) = faulty(listener, tokio::sync::mpsc::unbounded_channel().0);
        let stop = CancellationToken::new();
        let task = tokio::spawn(serve_from(
            "test",
            accept,
            Router::new().route("/", get(|| async { "ok" })),
            stop.clone(),
        ));
        // No idle connection, so every request needs a new accept.
        let client = reqwest::Client::builder()
            .no_proxy()
            .pool_max_idle_per_host(0)
            .build()
            .unwrap();
        let ask = || async { client.get(&url).send().await?.error_for_status() };
        ask().await.unwrap();
        // ECONNABORTED: a peer that left; no pause.
        let began = std::time::Instant::now();
        fault.send(std::io::Error::from_raw_os_error(103)).unwrap();
        ask().await.unwrap();
        assert!(
            began.elapsed() < ACCEPT_BACKOFF,
            "paused after a peer's error"
        );
        // EMFILE: the process is out of file descriptors. Start the clock
        // before the fault: another worker may begin the pause before this
        // one runs again, and a sleep never ends early.
        let began = std::time::Instant::now();
        fault.send(std::io::Error::from_raw_os_error(24)).unwrap();
        ask().await.unwrap();
        assert!(began.elapsed() >= ACCEPT_BACKOFF, "retried without a pause");
        stop.cancel();
        task.await.unwrap();
        assert!(ask().await.unwrap_err().is_connect());
    }

    /// A stop during the pause after an accept error closes the listener at
    /// once, and the loop still waits for the request in flight.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stop_during_the_pause_drains_the_connection_in_flight() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}/");
        let (yielded, mut yielded_rx) = tokio::sync::mpsc::unbounded_channel();
        let (fault, accept) = faulty(listener, yielded);
        let stop = CancellationToken::new();
        let (entered, mut entered_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let release = std::sync::Arc::new(tokio::sync::Notify::new());
        let held = release.clone();
        let router = Router::new().route(
            "/",
            get(move || {
                let (entered, held) = (entered.clone(), held.clone());
                async move {
                    entered.send(()).unwrap();
                    held.notified().await;
                    "ok"
                }
            }),
        );
        let task = tokio::spawn(serve_from("test", accept, router, stop.clone()));
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = tokio::spawn({
            let (client, url) = (client.clone(), url.clone());
            async move { client.get(&url).send().await?.text().await }
        });
        entered_rx.recv().await.unwrap();
        fault.send(std::io::Error::from_raw_os_error(24)).unwrap();
        // The loop has the error: it is in the pause or about to enter it.
        yielded_rx.recv().await.unwrap();
        let stopped = std::time::Instant::now();
        stop.cancel();
        // The listener closes although a request is in flight...
        while tokio::net::TcpStream::connect(addr).await.is_ok() {
            assert!(
                stopped.elapsed() < ACCEPT_BACKOFF,
                "the stop waited for the pause"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // ...and the loop waits for that request.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !task.is_finished(),
            "the request in flight was not waited for"
        );
        release.notify_one();
        assert_eq!(request.await.unwrap().unwrap(), "ok");
        task.await.unwrap();
        assert!(
            stopped.elapsed() < ACCEPT_BACKOFF,
            "the stop waited for the pause"
        );
    }

    /// Connections past the bound receive 503 busy, a hung request is aborted at
    /// the drain timeout, and incomplete HTTP/1 headers time out.
    #[tokio::test(flavor = "multi_thread")]
    async fn connections_and_shutdown_drain_and_slow_headers_are_bounded() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}/");
        let stop = CancellationToken::new();
        let (entered, mut entered_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let release = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
        let held = release.clone();
        let router = Router::new().route(
            "/",
            get(move || {
                let (entered, held) = (entered.clone(), held.clone());
                async move {
                    entered.send(()).unwrap();
                    if let Ok(permit) = held.acquire().await {
                        permit.forget();
                    }
                    "ok"
                }
            }),
        );
        let task = tokio::spawn(serve_bounded(
            "test",
            move |cx| listener.poll_accept(cx).map_ok(|(socket, _)| socket),
            router,
            stop.clone(),
            2,
            Duration::from_millis(100),
        ));
        let client = reqwest::Client::builder()
            .no_proxy()
            .pool_max_idle_per_host(0)
            .build()
            .unwrap();
        // Fill both connection slots.
        let r1 = tokio::spawn({
            let (client, url) = (client.clone(), url.clone());
            async move { client.get(&url).send().await?.text().await }
        });
        let r2 = tokio::spawn({
            let (client, url) = (client.clone(), url.clone());
            async move { client.get(&url).send().await?.text().await }
        });
        entered_rx.recv().await.unwrap();
        entered_rx.recv().await.unwrap();
        // A third connection exceeds the cap and receives 503 busy without entering the handler.
        let busy = tokio::time::timeout(Duration::from_secs(10), client.get(&url).send())
            .await
            .expect("third connection entered the handler instead of being rejected")
            .expect("third connection was dropped instead of receiving 503 busy");
        assert_eq!(busy.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            busy.headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
        assert_eq!(
            busy.headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(busy.text().await.unwrap(), r#"{"error":"busy"}"#);
        assert!(entered_rx.try_recv().is_err());

        // A `HEAD` request over the cap (even split across TCP writes) receives
        // 503 with `Content-Length: 16` and zero body bytes on the wire.
        let mut head = tokio::net::TcpStream::connect(addr).await.unwrap();
        head.set_nodelay(true).unwrap();
        head.write_all(b"HE").await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        head.write_all(b"AD / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut raw = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), head.read_to_end(&mut raw))
            .await
            .expect("HEAD over cap timed out")
            .unwrap();
        assert_eq!(
            raw.as_slice(),
            BUSY_HEAD_RESPONSE,
            "HEAD over cap must receive headers with Content-Length: 16 and zero body bytes"
        );
        assert!(entered_rx.try_recv().is_err());

        // A silent client over the cap times out cleanly at `BUSY_REJECT_TIMEOUT`
        // without hanging `stop` or entering the handler.
        let silent_began = std::time::Instant::now();
        let mut silent = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut silent_buf = [0u8; 16];
        let silent_n = tokio::time::timeout(Duration::from_secs(5), silent.read(&mut silent_buf))
            .await
            .expect("silent client over cap did not time out")
            .unwrap();
        assert_eq!(silent_n, 0, "silent client over cap must be closed cleanly");
        assert!(
            silent_began.elapsed() >= BUSY_REJECT_TIMEOUT / 2,
            "silent client closed before BUSY_REJECT_TIMEOUT ({:?})",
            silent_began.elapsed()
        );
        assert!(entered_rx.try_recv().is_err());

        release.add_permits(2);
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), r1)
                .await
                .expect("first connection timed out")
                .unwrap()
                .unwrap(),
            "ok"
        );
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(10), r2)
                .await
                .expect("second connection timed out")
                .unwrap()
                .unwrap(),
            "ok"
        );
        // Let the closed sockets finish tearing down before opening the slow-header test.
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Partial HTTP/1 headers are closed by the 5 s header read timeout, not
        // dropped immediately at the connection cap.
        let began = std::time::Instant::now();
        let mut slow = tokio::net::TcpStream::connect(addr).await.unwrap();
        slow.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
        let mut buf = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(10), slow.read(&mut buf))
            .await
            .expect("header read timeout did not fire")
            .unwrap();
        assert_eq!(n, 0, "slow header connection was not closed");
        assert!(
            began.elapsed() >= Duration::from_secs(4),
            "slow header connection closed before header timeout ({:?})",
            began.elapsed()
        );

        // A hung request in flight is aborted once `drain_timeout` elapses.
        let _hung = tokio::spawn({
            let (client, url) = (client.clone(), url.clone());
            async move { client.get(&url).send().await }
        });
        entered_rx.recv().await.unwrap();
        stop.cancel();
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("shutdown hung past drain timeout")
            .unwrap();
    }

    /// A client that is still sending a large body gets the answer of a handler
    /// that refused without reading, and can send the rest, also when the
    /// listener stops meanwhile. The stop waits for no more than that, and a
    /// request behind the body gets no answer.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refusal_reaches_a_client_that_is_still_sending() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let half = vec![b' '; 8 << 20];
        for (connection, body, end) in [
            ("close", "Content-Length: 16777216\r\n\r\n", ""),
            (
                "keep-alive",
                "Content-Length: 16777216\r\n\r\n",
                "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n",
            ),
            (
                "keep-alive",
                "Transfer-Encoding: chunked\r\n\r\n1000000\r\n",
                "\r\n0\r\nTrailer: x\r\n\r\n",
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
            let stop = CancellationToken::new();
            let router = Router::new().fallback(|| async { axum::http::StatusCode::FORBIDDEN });
            let task = tokio::spawn(serve("test", listener, router, stop.clone()));
            let head =
                format!("POST / HTTP/1.1\r\nHost: localhost\r\nConnection: {connection}\r\n{body}");
            client.write_all(head.as_bytes()).await.unwrap();
            client.write_all(&half).await.unwrap();
            let mut status = [0; 13];
            client.read_exact(&mut status).await.unwrap();
            assert_eq!(&status, b"HTTP/1.1 403 ");
            stop.cancel();
            let stopped = std::time::Instant::now();
            while tokio::net::TcpStream::connect(addr).await.is_ok() {}
            client.write_all(&half).await.unwrap();
            client.write_all(end.as_bytes()).await.unwrap();
            // A reset if the request behind the body was not read.
            let mut answer = Vec::new();
            let _ = client.read_to_end(&mut answer).await;
            let answer = String::from_utf8(answer).unwrap();
            assert!(!answer.contains("HTTP/1.1"), "answered after the stop");
            task.await.unwrap();
            assert!(stopped.elapsed() < IO_TIMEOUT, "{body}: the stop waited");
        }
    }

    /// An answer never waits for a body that does not end, and the body is
    /// read, and held, only within the bounds.
    #[tokio::test(start_paused = true)]
    async fn the_rest_of_a_body_is_read_within_bounds() {
        // The handler drops the body, asks for a part of it, or leaves it to a task.
        let router = Router::new()
            .route("/drop", get(|| async {}))
            .route(
                "/ask",
                get(|request: Request| async {
                    let mut body = request.into_body().into_data_stream();
                    assert!(futures::poll!(body.next()).is_pending());
                }),
            )
            .route(
                "/task",
                get(|request: Request| async {
                    tokio::spawn(async move {
                        let _body = request;
                        tokio::time::sleep(2 * REST_TIMEOUT).await;
                    });
                }),
            );
        let router = hyper_util::service::TowerToHyperService::new(router);
        let (silent, trickle) = (Duration::MAX, Duration::from_secs(4));
        for (path, header, pause, held) in [
            ("/drop", "x", silent, IO_TIMEOUT),
            ("/drop", "x", trickle, REST_TIMEOUT),
            ("/drop", "expect", silent, Duration::ZERO),
            ("/ask", "expect", silent, IO_TIMEOUT),
            ("/task", "x", silent, 2 * REST_TIMEOUT),
        ] {
            let dropped = CancellationToken::new();
            let chunks =
                futures::stream::unfold(dropped.clone().drop_guard(), move |guard| async move {
                    tokio::time::sleep(pause).await;
                    Some((Ok::<_, std::io::Error>("x"), guard))
                });
            let request = Request::builder()
                .uri(path)
                .header(header, "100-continue")
                .body(Body::from_stream(chunks))
                .unwrap();
            let began = tokio::time::Instant::now();
            let response = answer(router.clone(), request, Arc::default()).await;
            assert_eq!(response.unwrap().status(), 200);
            assert_eq!(began.elapsed(), Duration::ZERO, "{path} {header} {pause:?}");
            dropped.cancelled().await;
            assert_eq!(began.elapsed(), held, "{path} {header} {pause:?}");
        }
    }

    /// A peer that sends a request and never reads the response loses the
    /// connection once a write makes no progress for 5 s: the response body,
    /// and the claims it holds, are dropped and the connection slot is free.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_peer_that_stops_reading_releases_its_response_and_slot() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        /// Says on its channel when the response body holding it is dropped.
        struct Dropped(tokio::sync::mpsc::UnboundedSender<()>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                let _ = self.0.send(());
            }
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (dropped, mut dropped_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
        let router = Router::new().route("/ok", get(|| async { "ok" })).route(
            "/",
            get(move || {
                let guard = Dropped(dropped.clone());
                // An endless body: only the peer's reading could end it.
                let chunks = futures::stream::unfold(guard, |guard| async move {
                    Some((
                        Ok::<_, std::io::Error>(axum::body::Bytes::from_static(&[0; 64 * 1024])),
                        guard,
                    ))
                });
                async move { axum::body::Body::from_stream(chunks) }
            }),
        );
        let stop = CancellationToken::new();
        let task = tokio::spawn(serve_bounded(
            "test",
            move |cx| listener.poll_accept(cx).map_ok(|(socket, _)| socket),
            router,
            stop.clone(),
            1,
            Duration::from_millis(100),
        ));
        let began = std::time::Instant::now();
        let mut stalled = tokio::net::TcpStream::connect(addr).await.unwrap();
        stalled
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(30), dropped_rx.recv())
            .await
            .expect("a stalled response was held past the write timeout")
            .unwrap();
        assert!(
            began.elapsed() >= Duration::from_secs(4),
            "the stalled response was dropped before the write timeout ({:?})",
            began.elapsed()
        );
        // The one connection slot is free again (its permit drops just after
        // the body, so a request that raced it is told busy).
        let mut raw = Vec::new();
        for _ in 0..20 {
            let mut next = tokio::net::TcpStream::connect(addr).await.unwrap();
            next.write_all(b"GET /ok HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            raw.clear();
            tokio::time::timeout(Duration::from_secs(10), next.read_to_end(&mut raw))
                .await
                .expect("the next connection was not served")
                .unwrap();
            if !raw.starts_with(b"HTTP/1.1 503") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            raw.starts_with(b"HTTP/1.1 200 OK"),
            "{}",
            String::from_utf8_lossy(&raw)
        );
        drop(stalled);
        stop.cancel();
        task.await.unwrap();
    }
}
