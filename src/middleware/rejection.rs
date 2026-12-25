//! The responses the layer sends on its own.

use bytes::Bytes;
use http::HeaderValue;
use http::Response;
use http::StatusCode;
use http::header;

use crate::Error;

/// A response the layer sends on its own, in place of the handler or after it ran.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum IdempotencyRejection {
    /// The request body exceeds the buffer cap, or a limit set outside the layer.
    #[error("the request body is too large")]
    BodyTooLarge,
    /// The request has more than one idempotency-key header.
    #[error("this request has more than one idempotency key")]
    DuplicateKey,
    /// The key came with a request that differs from its first one.
    #[error("this idempotency key was already used with a different request")]
    FingerprintMismatch,
    /// Another request with the same key is still running.
    #[error("a request with this idempotency key is already being processed")]
    InFlight,
    /// The idempotency key is malformed.
    #[error(transparent)]
    InvalidKey(#[from] Error),
    /// No idempotency key was present on a request that requires one.
    #[error("this endpoint requires an idempotency key")]
    MissingKey,
    /// A principal hook is set and returned nothing for the request.
    #[error("this request has no principal to put the idempotency key under")]
    MissingPrincipal,
    /// The cap on requests in flight is reached.
    #[error("too many idempotent requests are running")]
    Overloaded,
    /// The request body failed while it was being read.
    #[error("the request body could not be read")]
    RequestBodyFailed,
    /// The handler's response body failed while it was being read for the cache.
    #[error("the response could not be read after the handler ran")]
    ResponseBodyFailed,
    /// An earlier request with the key ran, and the layer did not keep its response.
    #[error("the request already ran and its response was not kept")]
    ResponseNotCached,
    /// The runtime shut down before the handler finished.
    #[error("the server is shutting down")]
    Shutdown,
    /// The store could not be reached, or did not respond in time.
    #[error("the idempotency store is unavailable")]
    StoreError,
}

impl IdempotencyRejection {
    /// Returns the status code the rejection is sent with.
    pub const fn status(&self) -> StatusCode {
        match self {
            Self::BodyTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::DuplicateKey
            | Self::InvalidKey(_)
            | Self::MissingKey
            | Self::MissingPrincipal
            | Self::RequestBodyFailed => StatusCode::BAD_REQUEST,
            Self::FingerprintMismatch => StatusCode::UNPROCESSABLE_ENTITY,
            Self::InFlight | Self::ResponseNotCached => StatusCode::CONFLICT,
            Self::Overloaded | Self::Shutdown | Self::StoreError => StatusCode::SERVICE_UNAVAILABLE,
            Self::ResponseBodyFailed => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    /// Returns the value of the `idempotent-rejection` header, the variant in kebab case.
    pub const fn code(&self) -> &'static str {
        match self {
            Self::BodyTooLarge => "body-too-large",
            Self::DuplicateKey => "duplicate-key",
            Self::FingerprintMismatch => "fingerprint-mismatch",
            Self::InFlight => "in-flight",
            Self::InvalidKey(_) => "invalid-key",
            Self::MissingKey => "missing-key",
            Self::MissingPrincipal => "missing-principal",
            Self::Overloaded => "overloaded",
            Self::RequestBodyFailed => "request-body-failed",
            Self::ResponseBodyFailed => "response-body-failed",
            Self::ResponseNotCached => "response-not-cached",
            Self::Shutdown => "shutdown",
            Self::StoreError => "store-error",
        }
    }

    /// Returns the `retry-after` value in seconds, for the rejections a client should retry.
    pub const fn retry_after(&self) -> Option<u32> {
        match self {
            Self::InFlight | Self::Overloaded => Some(1),
            Self::Shutdown | Self::StoreError => Some(5),
            _ => None,
        }
    }

    /// Renders the rejection as a plain-text response.
    pub(crate) fn render<B: From<Bytes>>(self) -> Response<B> {
        let mut response = Response::new(B::from(Bytes::from(self.to_string())));
        *response.status_mut() = self.status();
        let headers = response.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        );
        headers.insert(
            "idempotent-rejection",
            HeaderValue::from_static(self.code()),
        );
        if let Some(seconds) = self.retry_after() {
            headers.insert(header::RETRY_AFTER, HeaderValue::from(seconds));
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use http_body_util::Full;

    use super::*;

    #[test]
    fn shutdown_renders_as_unavailable_with_a_retry_after() {
        let response: Response<Full<Bytes>> = IdempotencyRejection::Shutdown.render();
        let headers = response.headers();

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            headers
                .get("idempotent-rejection")
                .and_then(|v| v.to_str().ok()),
            Some("shutdown")
        );
        assert_eq!(
            headers
                .get(header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("5")
        );
    }
}
