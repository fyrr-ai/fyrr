//! The conditions an S3 store must honor on PUT and DELETE. Conditional DELETE uses
//! the exact transport constructed for the store.
use object_store::client::{
    ClientOptions, HttpClient, HttpConnector, HttpRequestBody, ReqwestConnector,
};
use object_store::signer::{HeaderName, HeaderValue, Method, SignedUrlOptions, Signer};
use object_store::{
    ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload, UpdateVersion, aws::AmazonS3,
    path::Path,
};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Default)]
pub(super) struct Transport(Arc<Mutex<Option<HttpClient>>>);
impl HttpConnector for Transport {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let client = super::diagnostics::transport(ReqwestConnector::default().connect(options)?);
        // The builder's last connection is the store transport, after credential
        // transports. Reuse it with every configured CA, proxy and TLS option.
        *self.0.lock().map_err(|_| failure())? = Some(client.clone());
        Ok(client)
    }
}
impl Transport {
    pub(super) fn client(&self) -> object_store::Result<HttpClient> {
        self.0
            .lock()
            .map_err(|_| failure())?
            .clone()
            .ok_or_else(failure)
    }
}
fn failure() -> object_store::Error {
    object_store::Error::Generic {
        store: "fyrr namespace head",
        source: "conditional head deletion failed".into(),
    }
}
async fn delete_unobserved(
    store: &AmazonS3,
    client: &HttpClient,
    path: &Path,
    tag: &str,
) -> object_store::Result<u16> {
    let header = HeaderValue::from_str(tag).map_err(|_| failure())?;
    let options = SignedUrlOptions::new()
        .with_signed_header(HeaderName::from_static("if-match"), header.clone());
    let url = store
        .signed_url_opts(
            Method::DELETE,
            path,
            std::time::Duration::from_secs(30),
            &options,
        )
        .await
        .map_err(|_| failure())?;
    let request = hyper::Request::builder()
        .method(Method::DELETE)
        .uri(url.as_str())
        .header("if-match", header)
        .body(HttpRequestBody::empty())
        .map_err(|_| failure())?;
    // Never expose signed URLs, headers or transport diagnostics.
    let response =
        tokio::time::timeout(std::time::Duration::from_secs(15), client.execute(request))
            .await
            .map_err(|_| failure())?
            .map_err(|_| failure())?;
    Ok(response.status().as_u16())
}

async fn delete(
    store: &AmazonS3,
    client: &HttpClient,
    path: &Path,
    tag: &str,
) -> object_store::Result<u16> {
    super::diagnostics::observe(
        "DELETE_CONDITIONAL",
        path,
        false,
        delete_unobserved(store, client, path, tag),
    )
    .await
}

/// Proves that the server honors `If-Match` on DELETE.
pub(super) async fn probe(
    store: &AmazonS3,
    client: &HttpClient,
    root: &Path,
) -> object_store::Result<()> {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nonce = format!(
        "{}-{}-{}",
        std::process::id(),
        fyrr_core::clock::now()
            .timestamp_nanos_opt()
            .ok_or_else(failure)?,
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let probe = root
        .clone()
        .join(format!(".conditional-delete-probe-{nonce}"));
    let boundary = super::diagnostics::wrap(Arc::new(store.clone()), false, root);
    let created = boundary
        .put_opts(
            &probe,
            b"fyrr conditional DELETE capability".to_vec().into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
        .map_err(|_| failure())?;
    let wrong = if created.e_tag.as_deref() == Some("\"fyrr-wrong-tag\"") {
        "\"fyrr-other-wrong-tag\""
    } else {
        "\"fyrr-wrong-tag\""
    };
    // Never probe the head: a server ignoring If-Match may delete the probe.
    let capability = delete(store, client, &probe, wrong).await;
    boundary.delete(&probe).await.map_err(|_| failure())?;
    match capability? {
        412 => Ok(()),
        200..=299 | 400 | 501 => Err(object_store::Error::NotSupported {
            source: "S3 conditional DELETE capability probe must return HTTP 412".into(),
        }),
        _ => Err(failure()),
    }
}

/// The HTTP status of the answer that `error` reports, and its body.
fn answer(error: &object_store::Error) -> Option<(u16, &str)> {
    let first: &(dyn std::error::Error + 'static) = error;
    let last = std::iter::successors(Some(first), |error| error.source())
        .find_map(|error| error.downcast_ref::<object_store::RetryError>())?;
    Some((last.status()?.as_u16(), last.body().unwrap_or_default()))
}

/// Whether `error`, of a conditional PUT, says that the store has no such request.
pub fn conditional_put_unimplemented(error: &object_store::Error) -> bool {
    matches!(
        error,
        object_store::Error::NotImplemented { .. } | object_store::Error::NotSupported { .. }
    ) || matches!(answer(error), Some((501, _)))
}

/// Proves that the server honors `If-None-Match: *` and `If-Match` on PUT. `payload`
/// is what the object at `path` holds, put just before, and nobody else changes it
/// meanwhile: a server that ignores a condition replaces it with the same bytes.
pub async fn probe_conditional_put(
    store: &dyn ObjectStore,
    path: &Path,
    payload: PutPayload,
) -> object_store::Result<()> {
    let unsupported = || object_store::Error::NotSupported {
        source: "S3 conditional PUT capability probe must return HTTP 412".into(),
    };
    let refused = async |mode: PutMode| {
        let create = mode == PutMode::Create;
        let Err(error) = store.put_opts(path, payload.clone(), mode.into()).await else {
            return Err(unsupported());
        };
        // The status decides, not the kind of the error: `object_store` also gives the
        // kinds of a refusal to a 409 that outlasted its retries and to a 404.
        match answer(&error) {
            Some((412, _)) => Ok(()),
            Some((304, _)) if create => Ok(()),
            // The object was just put, so a 400 is about the condition, unless the server
            // says that this one request was too slow or its credentials ran out.
            Some((400, body))
                if !body.contains("RequestTimeout") && !body.contains("ExpiredToken") =>
            {
                Err(unsupported())
            }
            _ if conditional_put_unimplemented(&error) => Err(unsupported()),
            _ => Err(error),
        }
    };
    // An ETag has the form of an MD5 digest on most servers: one that parses it must
    // answer that it does not match, not that it is malformed.
    let no_etag = UpdateVersion {
        e_tag: Some(format!("\"{}\"", "0".repeat(32))),
        version: None,
    };
    let (create, update) =
        tokio::join!(refused(PutMode::Create), refused(PutMode::Update(no_etag)));
    create.and(update)
}

pub(super) async fn delete_file(
    store: &AmazonS3,
    client: &HttpClient,
    root: &Path,
    file: &str,
    tag: &str,
) -> object_store::Result<()> {
    probe(store, client, root).await?;
    let path = file.split('/').fold(root.clone(), Path::join);
    match delete(store, client, &path, tag).await? {
        200..=299 => Ok(()),
        404 => Err(object_store::Error::NotFound {
            path: path.to_string(),
            source: "object does not exist".into(),
        }),
        409 | 412 => Err(object_store::Error::Precondition {
            path: path.to_string(),
            source: "namespace head changed".into(),
        }),
        _ => Err(failure()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        extract::State,
        http::{HeaderMap, Method, StatusCode},
        response::IntoResponse,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// `app` as the server of an S3 store that tries each request once.
    async fn served(app: Router) -> (AmazonS3, Transport, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let transport = Transport::default();
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-store-transport", HeaderValue::from_static("shared"));
        let store = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name("fixture")
            .with_region("us-east-1")
            .with_access_key_id("fixture")
            .with_secret_access_key("fixture")
            .with_endpoint(format!("http://{address}"))
            .with_allow_http(true)
            .with_config(
                object_store::aws::AmazonS3ConfigKey::DisableBulkDelete,
                "true",
            )
            .with_retry(object_store::RetryConfig {
                max_retries: 0,
                ..Default::default()
            })
            .with_client_options(
                ClientOptions::new()
                    .with_allow_http(true)
                    .with_default_headers(headers),
            )
            .with_http_connector(transport.clone())
            .build()
            .unwrap();
        (store, transport, server)
    }

    /// Each of the two conditions of a PUT is ignored, refused as unknown, answered
    /// by a busy server and honored.
    #[tokio::test]
    async fn put_probe_tells_an_unsuitable_store_from_a_busy_one() {
        let honored = (412, "");
        let cases = [
            (honored, honored, "ok"),
            ((200, ""), honored, "not-supported"),
            (honored, (200, ""), "not-supported"),
            ((501, ""), honored, "not-supported"),
            (honored, (501, ""), "not-supported"),
            ((400, "InvalidArgument"), honored, "not-supported"),
            (honored, (400, "InvalidArgument"), "not-supported"),
            (honored, (400, "RequestTimeout"), "again"),
            (honored, (400, "ExpiredToken"), "again"),
            ((304, ""), honored, "ok"),
            ((409, ""), honored, "again"),
            (honored, (404, ""), "again"),
            ((503, ""), honored, "again"),
            (honored, (503, ""), "again"),
            (honored, (409, ""), "again"),
            (honored, (403, ""), "again"),
        ];
        for (create, update, expected) in cases {
            let app = Router::new().fallback(move |headers: HeaderMap, body: String| async move {
                assert_eq!(body, "identity");
                let (status, body) = match (headers.get("if-none-match"), headers.get("if-match")) {
                    (Some(any), None) if any == "*" => create,
                    (None, Some(_)) => update,
                    other => panic!("{other:?}"),
                };
                let status = StatusCode::from_u16(status).unwrap();
                (status, [("etag", "\"fixture\"")], body).into_response()
            });
            let (store, _, server) = served(app).await;
            let path = Path::from("identity/1.json");
            let result = probe_conditional_put(&store, &path, "identity".into()).await;
            let found = match &result {
                Ok(()) => "ok",
                Err(object_store::Error::NotSupported { .. }) => "not-supported",
                Err(_) => "again",
            };
            assert_eq!(found, expected, "{create:?} {update:?}: {result:?}");
            server.abort();
        }
    }

    #[tokio::test]
    async fn capability_probe_rejects_ignored_conditions_and_reuses_store_transport() {
        let cases = [
            (StatusCode::OK, StatusCode::OK, "not-supported"),
            (StatusCode::NOT_IMPLEMENTED, StatusCode::OK, "not-supported"),
            (StatusCode::SERVICE_UNAVAILABLE, StatusCode::OK, "generic"),
            (StatusCode::TOO_MANY_REQUESTS, StatusCode::OK, "generic"),
            (StatusCode::FORBIDDEN, StatusCode::OK, "generic"),
            (StatusCode::PRECONDITION_FAILED, StatusCode::OK, "ok"),
            (
                StatusCode::PRECONDITION_FAILED,
                StatusCode::NOT_FOUND,
                "not-found",
            ),
        ];
        for (probe_status, target_status, expected) in cases {
            let heads = Arc::new(AtomicUsize::new(0));
            let observed = heads.clone();
            let app = Router::new()
                .fallback(
                    move |State(heads): State<Arc<AtomicUsize>>,
                          method: Method,
                          uri: axum::http::Uri,
                          headers: HeaderMap| async move {
                        assert_eq!(headers.get("x-store-transport").unwrap(), "shared");
                        let is_head = method == Method::DELETE && uri.path().ends_with("head.json");
                        if is_head {
                            heads.fetch_add(1, Ordering::SeqCst);
                        }
                        let wrong = headers
                            .get("if-match")
                            .is_some_and(|tag| tag == "\"fyrr-wrong-tag\"");
                        let status = if wrong {
                            probe_status
                        } else if is_head {
                            target_status
                        } else {
                            StatusCode::OK
                        };
                        (status, [("etag", "\"fixture\"")], "").into_response()
                    },
                )
                .with_state(observed);
            let (store, transport, server) = served(app).await;
            let result = delete_file(
                &store,
                &transport.client().unwrap(),
                &Path::from("namespace"),
                "head.json",
                "\"head-version\"",
            )
            .await;
            let reached_head = probe_status == StatusCode::PRECONDITION_FAILED;
            assert_eq!(
                heads.load(Ordering::SeqCst),
                usize::from(reached_head),
                "probe={probe_status} target={target_status}"
            );
            match expected {
                "ok" => assert!(result.is_ok(), "{result:?}"),
                "not-supported" => assert!(
                    matches!(result, Err(object_store::Error::NotSupported { .. })),
                    "probe={probe_status}: {result:?}"
                ),
                "generic" => assert!(
                    matches!(result, Err(object_store::Error::Generic { .. })),
                    "probe={probe_status}: {result:?}"
                ),
                "not-found" => assert!(
                    matches!(result, Err(object_store::Error::NotFound { .. })),
                    "target={target_status}: {result:?}"
                ),
                _ => unreachable!(),
            }
            server.abort();
        }
    }
}
