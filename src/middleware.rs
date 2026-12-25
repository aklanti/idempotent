//! Tower middleware for HTTP services.
//!
//! [`IdempotencyLayer`] wraps a service. A request with an idempotency key is handled
//! once and replays after. The key comes from one header, idempotency-key unless the layer is
//! told otherwise. A request without one is forwarded untouched, and so is any request with a
//! safe method, since there is no side effect to protect.
//!
//! Any request and response body with `Bytes` data fits. The wrapped service receives its
//! requests with an [`IdempotencyBody`], and the layer returns its responses with one. Each
//! request with a key runs in a spawned task, and the service must be called inside a Tokio
//! runtime.
//!
//! # What a request with a key gets
//!
//! The body is buffered up to the size cap and fingerprinted with the method, the path, the
//! query, and the body. The key is then claimed. A retry with the same fingerprint gets the
//! cached response with idempotent-replayed set to true. A retry while the first request still
//! runs gets 409 with a retry-after of one second. A key reused with a different request gets
//! 422. Every rejection is plain text with an idempotent-rejection header that contains its code,
//! listed on [`IdempotencyRejection`].
//!
//! The key is the header's value exactly as sent, and a quoted key differs from the same key
//! without quotes. A request with the header twice gets 400. A buffered body, of a request or a
//! response, loses its trailers.
//!
//! The handler runs in its own task, and a client that disconnects cannot cancel it mid side
//! effect, and the processing lease is renewed while it runs. Everything the handler returns is
//! cached and replayed, failures included. The layer cannot tell a failure after a partial side
//! effect from a transient one, and a client that wants a fresh attempt sends a new key. A
//! set-cookie header is never stored.
//!
//! The layer frees the key, and a retry runs at once, for a 401, 425 or 429, which say the
//! request was not processed. It does the same for a response with [`Unprocessed`] in its
//! extensions, which a handler adds when it rejected the request before doing anything. A
//! streaming response, one over the cap, or one whose body fails to read is not cached. The
//! handler has run, and the key is completed with a 409 that every retry gets rather than a
//! second run.
//!
//! A handler slower than its lease can still lose the key to another request. Sending its
//! response would then give two requests with one key two different responses. The layer sends
//! the cached response of the request that took the key instead, or 409 while that request is
//! still running. If the key is free, the response is cached with a new claim and returned as
//! usual. The handler's side effect has run either way, which the layer logs at warn.
//!
//! # Keys and principals
//!
//! The cached response goes to whoever presents the key with the same fingerprint, so keys must
//! be unguessable, UUID v4 or better. A service with more than one client binds each key to its
//! principal with [`IdempotencyLayer::principal`]. Without that, one client can collect
//! another's response by observing a key, and the layer makes you choose before it wraps a
//! service. The principal is stored as an unkeyed hash, so pass a keyed hash of one that can be
//! guessed.
//! [`IdempotencyKey::with_principal`](crate::IdempotencyKey::with_principal) computes the key
//! the store uses. That is the key to [`purge`](crate::IdempotencyStore::purge) when a cached
//! failure must go before its lease ends.
//!
//! Authentication runs outside this layer, and the principal is the identity it verified, never
//! a header the client chose. A replay is sent from the store and never reaches the wrapped
//! service, and nothing inside the layer authenticates it.
//!
//! # Operating it
//!
//! At steady state the cache size is the request rate times the completed lease times the average
//! cached response size, and eviction is off by requirement. At one request per second, a day's
//! lease, and 10 KiB responses that is about 860 MiB. The completed lease and the body cap are
//! the levers.
//!
//! A concurrency limit or a timeout outside this layer releases its permit when the response
//! future is dropped. The handler keeps running in its task, so such limits bound real work only
//! between this layer and the handler. [`IdempotencyLayer::max_in_flight`] is the one bound that
//! sees the tasks. The task also reads the upload, and abandons it when the response future is
//! dropped before the key is claimed. Task-locals set outside the layer are not visible in the
//! handler. The memory store deduplicates within one process only.
//!
//! Make the side effect idempotent downstream where you can. Derive the credential identifier,
//! the database row, or the signer's request id from the key. A crash between the side effect
//! and the completion forces a re-run that this layer cannot prevent. Deriving from the key
//! turns that re-run into an upsert rather than a duplicate.
//!
//! # Shutdown
//!
//! Stop accepting connections, then await [`drain`](IdempotencyLayer::drain) with a deadline,
//! logging [`in_flight`](IdempotencyLayer::in_flight) while it waits.
//! A deploy that skips this cuts every running handler off and turns every retry into a second
//! run.

#[cfg(feature = "axum")]
mod axum;
mod body;
mod layer;
pub mod rejection;

#[doc(inline)]
pub use self::body::IdempotencyBody;
#[doc(inline)]
pub use self::layer::IdempotencyLayer;
#[doc(inline)]
pub use self::layer::IdempotencyService;
#[doc(inline)]
pub use self::layer::PrincipalSet;
#[doc(inline)]
pub use self::layer::PrincipalUnset;
#[doc(inline)]
pub use self::layer::ResponseFuture;
#[doc(inline)]
pub use self::layer::Unprocessed;
#[doc(inline)]
pub use self::rejection::IdempotencyRejection;
