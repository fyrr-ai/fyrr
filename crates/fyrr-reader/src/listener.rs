//! The one accept loop of every HTTP listener: the reader's, its metrics and
//! the writer's administration.

use axum::Router;
use std::io::ErrorKind;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// The pause after an accept error that is not one peer's.
pub(crate) const ACCEPT_BACKOFF: Duration = Duration::from_secs(1);
/// How long the reader's connections in flight may finish once it stops.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(302);

/// How a listener serves the connections it accepts.
#[derive(Clone, Copy, Debug)]
pub enum Connections {
    /// The reader's: HTTP/1 with its header bounds, at most `MAX_CONNECTIONS`
    /// at a time, and at most [`DRAIN_TIMEOUT`] to finish once stopped.
    Reader,
    /// As `axum::serve` serves them: hyper's automatic builder with its
    /// defaults, any number at a time, each finishing once stopped however
    /// long it takes.
    Axum,
}

/// Serves `router` on `listener` until `stop` is cancelled, its connections
/// as `connections` says. A failed accept never ends it: a peer that left
/// before its accept is skipped, and any other error is retried after
/// [`ACCEPT_BACKOFF`], which `stop` cuts short. Once `stop` is cancelled the
/// listener closes and the connections in flight end gracefully.
pub async fn serve(
    listener: tokio::net::TcpListener,
    router: Router,
    connections: Connections,
    stop: CancellationToken,
) {
    serve_from(
        move |cx| listener.poll_accept(cx).map_ok(|(socket, _)| socket),
        router,
        connections,
        stop,
    )
    .await;
}

/// [`serve`] on the sockets `accept` yields.
pub(crate) async fn serve_from(
    mut accept: impl FnMut(&mut Context<'_>) -> Poll<std::io::Result<tokio::net::TcpStream>>,
    router: Router,
    kind: Connections,
    stop: CancellationToken,
) {
    let sockets = std::sync::Arc::new(tokio::sync::Semaphore::new(crate::http::MAX_CONNECTIONS));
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
            // persists, and stop at once when asked to.
            Err(_) => {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => break,
                    () = tokio::time::sleep(ACCEPT_BACKOFF) => continue,
                }
            }
        };
        match kind {
            Connections::Reader => {
                let Ok(permit) = sockets.clone().try_acquire_owned() else {
                    continue;
                };
                connections.spawn(crate::http::serve_connection(
                    socket,
                    router.clone(),
                    stop.clone(),
                    permit,
                ));
            }
            Connections::Axum => {
                connections.spawn(serve_axum_connection(socket, router.clone(), stop.clone()));
            }
        }
    }
    // The listener closes before the drain: no new connection waits on it.
    drop(accept);
    let finish = async { while connections.join_next().await.is_some() {} };
    match kind {
        Connections::Reader => {
            if tokio::time::timeout(DRAIN_TIMEOUT, finish).await.is_err() {
                connections.abort_all();
            }
        }
        Connections::Axum => finish.await,
    }
}

/// One connection as `axum::serve` serves it, ending gracefully once `stop`
/// is cancelled.
async fn serve_axum_connection(
    socket: tokio::net::TcpStream,
    router: Router,
    stop: CancellationToken,
) {
    let builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    let connection = builder.serve_connection_with_upgrades(
        hyper_util::rt::TokioIo::new(socket),
        hyper_util::service::TowerToHyperService::new(router),
    );
    tokio::pin!(connection);
    tokio::select! {
        _ = connection.as_mut() => return,
        () = stop.cancelled() => {},
    }
    connection.as_mut().graceful_shutdown();
    let _ = connection.await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;

    /// A listener whose accept yields the errors sent on its channel first.
    fn faulty(
        listener: tokio::net::TcpListener,
    ) -> (
        tokio::sync::mpsc::UnboundedSender<std::io::Error>,
        impl FnMut(&mut Context<'_>) -> Poll<std::io::Result<tokio::net::TcpStream>>,
    ) {
        let (fault, mut faults) = tokio::sync::mpsc::unbounded_channel::<std::io::Error>();
        let accept = move |cx: &mut Context<'_>| match faults.poll_recv(cx) {
            Poll::Ready(Some(error)) => Poll::Ready(Err(error)),
            _ => listener.poll_accept(cx).map_ok(|(socket, _)| socket),
        };
        (fault, accept)
    }

    /// One accept error between two requests leaves the listener serving: a
    /// peer's error at once, any other after the pause. Stopping it closes
    /// the port.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_request_after_an_accept_error_is_answered() {
        for kind in [Connections::Reader, Connections::Axum] {
            answered_after_an_accept_error(kind).await;
        }
    }
    async fn answered_after_an_accept_error(kind: Connections) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let (fault, accept) = faulty(listener);
        let stop = CancellationToken::new();
        let task = tokio::spawn(serve_from(
            accept,
            Router::new().route("/", get(|| async { "ok" })),
            kind,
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
        fault.send(std::io::Error::from_raw_os_error(103)).unwrap();
        ask().await.unwrap();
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

    /// A stop during the pause after an accept error ends the loop at once,
    /// and a connection in flight finishes its request.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stop_during_the_pause_drains_the_connection_in_flight() {
        for kind in [Connections::Reader, Connections::Axum] {
            stop_during_the_pause(kind).await;
        }
    }
    async fn stop_during_the_pause(kind: Connections) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let (fault, accept) = faulty(listener);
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
        let task = tokio::spawn(serve_from(accept, router, kind, stop.clone()));
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let request = tokio::spawn({
            let (client, url) = (client.clone(), url.clone());
            async move { client.get(&url).send().await?.text().await }
        });
        entered_rx.recv().await.unwrap();
        fault.send(std::io::Error::from_raw_os_error(24)).unwrap();
        tokio::task::yield_now().await;
        let stopped = std::time::Instant::now();
        stop.cancel();
        release.notify_one();
        assert_eq!(request.await.unwrap().unwrap(), "ok");
        task.await.unwrap();
        assert!(
            stopped.elapsed() < ACCEPT_BACKOFF,
            "the stop waited for the pause"
        );
    }
}
