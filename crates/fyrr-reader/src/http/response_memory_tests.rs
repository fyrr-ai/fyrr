use super::*;
#[tokio::test]
async fn response_frame_keeps_claim_after_body_drop() {
    use hyper::body::Body;
    let claims = Arc::new(crate::serve::ResponseClaims::default());
    let slots = Arc::new(tokio::sync::Semaphore::new(2));
    claims.admit(&slots).unwrap();
    assert!(matches!(claims.admit(&slots), Err(Busy)));
    let mut body = AccountedBody {
        body: axum::body::Body::from("bounded response"),
        _claims: claims,
    };
    let frame = futures::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx))
        .await
        .unwrap()
        .unwrap();
    let bytes = frame.into_data().unwrap();
    drop(body);
    assert_eq!(slots.available_permits(), 1);
    assert_eq!(bytes.as_ref(), b"bounded response");
    drop(bytes);
    assert_eq!(slots.available_permits(), 2);
}
