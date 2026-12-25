//! The body of the requests and responses that pass through the layer.

use std::fmt;
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;

use bytes::Bytes;
use http_body::Body;
use http_body::Frame;
use http_body::SizeHint;
use http_body_util::Either;
use http_body_util::Full;

use super::layer::BoxError;

pin_project_lite::pin_project! {
    /// A body the layer passed on as it came, or one it buffered.
    ///
    /// The wrapped service receives its requests with this body, and the layer returns its
    /// responses with it.
    pub struct IdempotencyBody<B> {
        #[pin]
        inner: Either<B, Full<Bytes>>,
    }
}

impl<B> IdempotencyBody<B> {
    /// Wraps a body the layer does not buffer.
    pub(super) const fn forwarded(body: B) -> Self {
        Self {
            inner: Either::Left(body),
        }
    }
}

impl<B> From<Bytes> for IdempotencyBody<B> {
    fn from(bytes: Bytes) -> Self {
        Self {
            inner: Either::Right(Full::new(bytes)),
        }
    }
}

impl<B> fmt::Debug for IdempotencyBody<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IdempotencyBody").finish_non_exhaustive()
    }
}

impl<B> Body for IdempotencyBody<B>
where
    B: Body<Data = Bytes>,
    B::Error: Into<BoxError>,
{
    type Data = Bytes;
    type Error = BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, BoxError>>> {
        self.project().inner.poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}
