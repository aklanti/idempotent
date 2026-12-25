//! Integration with axum. The rejection is a response and the key is an extractor.

use axum_core::body::Body;
use axum_core::extract::FromRequestParts;
use axum_core::extract::OptionalFromRequestParts;
use axum_core::response::IntoResponse;
use axum_core::response::Response;
use http::request::Parts;

use super::layer;
use super::layer::DEFAULT_HEADER;
use super::rejection::IdempotencyRejection;
use crate::IdempotencyKey;

/// The same status, headers, and message the layer sends.
impl IntoResponse for IdempotencyRejection {
    fn into_response(self) -> Response {
        self.render::<Body>()
    }
}

/// Returns the key the layer resolved, or the one in the idempotency-key header.
fn request_key(parts: &Parts) -> Result<Option<IdempotencyKey>, IdempotencyRejection> {
    let resolved: Option<&IdempotencyKey> = parts.extensions.get();
    if let Some(key) = resolved {
        return Ok(Some(key.clone()));
    }
    layer::sent_key(&parts.headers, DEFAULT_HEADER)
}

/// Extracts the key the layer resolved, scope included.
///
/// Without the layer, the key is read from the idempotency-key header. The layer resolves no
/// key for a safe method, and the extractor then returns the key as the client sent it. A
/// handler that takes the key makes it required. A request without one is rejected with 400,
/// even when the layer forwards requests without a key.
impl<S: Send + Sync> FromRequestParts<S> for IdempotencyKey {
    type Rejection = IdempotencyRejection;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        request_key(parts)?.ok_or(IdempotencyRejection::MissingKey)
    }
}

/// Extracts the key of a request that has one, and nothing otherwise.
impl<S: Send + Sync> OptionalFromRequestParts<S> for IdempotencyKey {
    type Rejection = IdempotencyRejection;

    async fn from_request_parts(
        parts: &mut Parts,
        _state: &S,
    ) -> Result<Option<Self>, Self::Rejection> {
        request_key(parts)
    }
}

#[cfg(all(test, feature = "memory"))]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use axum::Router;
    use axum::routing::post;
    use bytes::Bytes;
    use http::HeaderValue;
    use http::Request;
    use http::StatusCode;
    use http_body_util::BodyExt;
    use http_body_util::Limited;
    use tower::ServiceExt;

    use super::*;
    use crate::middleware::IdempotencyLayer;
    use crate::store::memory::MemoryStore;

    fn store() -> MemoryStore {
        MemoryStore::builder().try_build().expect("memory store")
    }

    fn request(key: Option<&str>) -> Request<Body> {
        let mut request = Request::post("/credentials");
        if let Some(key) = key {
            request = request.header("idempotency-key", key);
        }
        request.body(Body::from("{}")).expect("valid request")
    }

    async fn body(response: Response) -> Bytes {
        response
            .into_body()
            .collect()
            .await
            .expect("response body")
            .to_bytes()
    }

    #[tokio::test]
    async fn layer_composes_with_router() {
        let runs = Arc::new(AtomicUsize::new(0));
        let handler = {
            let runs = Arc::clone(&runs);
            move |body: String| async move {
                runs.fetch_add(1, Ordering::SeqCst);
                (StatusCode::CREATED, format!("issued for {body}"))
            }
        };
        let router = Router::new()
            .route("/credentials", post(handler))
            .layer(IdempotencyLayer::new(store()).without_principal());

        let Ok(first) = router
            .clone()
            .oneshot(request(Some("cred-offer-123")))
            .await;
        let Ok(second) = router.oneshot(request(Some("cred-offer-123"))).await;

        assert_eq!(first.status(), StatusCode::CREATED);
        assert!(!first.headers().contains_key("idempotent-replayed"));
        assert_eq!(second.status(), StatusCode::CREATED);
        assert!(second.headers().contains_key("idempotent-replayed"));
        assert_eq!(&body(second).await[..], b"issued for {}");
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    /// The identity an outer authentication layer verified.
    #[cfg(feature = "aws-lc-rs")]
    #[derive(Clone)]
    struct ActingUser(&'static str);

    #[cfg(feature = "aws-lc-rs")]
    #[tokio::test]
    async fn handler_extracts_key_resolved_by_layer() {
        let router = Router::new()
            .route(
                "/credentials",
                post(|key: IdempotencyKey| async move { key.to_string() }),
            )
            .layer(IdempotencyLayer::new(store()).principal(|parts| {
                let acting_user: Option<&ActingUser> = parts.extensions.get();
                acting_user.map(|ActingUser(id)| (*id).to_owned())
            }));
        let request = Request::post("/credentials")
            .header("idempotency-key", "cred-offer-123")
            .extension(ActingUser("did:web:alice.example"))
            .body(Body::from("{}"))
            .expect("valid request");

        let Ok(response) = router.oneshot(request).await;

        let key = IdempotencyKey::try_new("cred-offer-123").expect("valid key");
        let expected = IdempotencyKey::with_principal("did:web:alice.example", key.as_str())
            .expect("a DID is a principal");
        assert_eq!(&body(response).await[..], expected.as_str().as_bytes());
    }

    #[tokio::test]
    async fn limited_upload_is_too_large() {
        let router = Router::new()
            .route("/credentials", post(|| async { StatusCode::CREATED }))
            .layer(IdempotencyLayer::new(store()).without_principal());
        let request = request(Some("cred-offer-123")).map(|body| Body::new(Limited::new(body, 1)));

        let Ok(response) = router.oneshot(request).await;

        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn optional_extractor_returns_none_when_header_is_absent() {
        let router = Router::new().route(
            "/credentials",
            post(|key: Option<IdempotencyKey>| async move { key.is_some().to_string() }),
        );

        let Ok(response) = router.oneshot(request(None)).await;

        assert_eq!(&body(response).await[..], b"false");
    }

    #[tokio::test]
    async fn extractor_reads_the_header_when_no_layer_ran() {
        let router = Router::new().route(
            "/credentials",
            post(|key: IdempotencyKey| async move { key.to_string() }),
        );

        let Ok(present) = router
            .clone()
            .oneshot(request(Some("cred-offer-123")))
            .await;
        let Ok(missing) = router.oneshot(request(None)).await;

        assert_eq!(&body(present).await[..], b"cred-offer-123");
        assert_eq!(missing.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            missing
                .headers()
                .get("idempotent-rejection")
                .map(HeaderValue::as_bytes),
            Some(&b"missing-key"[..])
        );
    }
}
